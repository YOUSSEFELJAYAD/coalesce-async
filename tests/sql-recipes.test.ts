import { DatabaseSync } from "node:sqlite";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { Batcher, Coalescer, compositeKey } from "../src/index.js";

// The application supplies the SQL and binds parameters. Coalescer only
// receives an opaque key and an operation, as in docs/RECIPES.md.
describe("database read and batch recipes with bound SQLite parameters", () => {
  let db: DatabaseSync;
  let reads: Coalescer;
  const name = "O'Neil";
  const label = "Été, 春";
  const key = (tenant: string, item: string) => compositeKey("items.byName", tenant, item);
  const select = "SELECT value FROM items WHERE tenant = $1 AND name = $2";

  beforeEach(() => {
    reads = new Coalescer({ ttl: 60_000 });
    db = new DatabaseSync(":memory:");
    db.exec("CREATE TABLE items (tenant TEXT, name TEXT, value INTEGER, PRIMARY KEY (tenant, name))");
    const insert = db.prepare("INSERT INTO items VALUES (?, ?, ?)");
    insert.run("north", name, 10);
    insert.run("south", name, 20);
    insert.run("north", label, 30);
  });

  afterEach(() => {
    reads.invalidate();
    db.close();
  });

  for (const scoped of [false, true]) {
    it(`keeps bound tenants apart across a redacting toJSON with ${scoped ? "explicit" : "default"} batch keys`, async () => {
      const statement = db.prepare(select);
      const toJSON = () => ({ name });
      const keys = ["north", "south", "north"].map(tenant => ({ tenant, name, toJSON }));
      type Lookup = typeof keys[number];
      const read = vi.fn(({ tenant, name }: Lookup) => Number(statement.get({ $1: tenant, $2: name })?.value));
      const batchFn = vi.fn(async (items: Lookup[]) => items.map(read));
      const batcher = new Batcher<Lookup, number>({
        batchFn,
        keySerializer: scoped ? item => key(item.tenant, item.name) : undefined,
      });
      expect(await batcher.loadMany(keys)).toEqual([10, 20, 10]);
      expect(batchFn).toHaveBeenCalledTimes(1);
      expect(read).toHaveBeenCalledTimes(2);
      expect(statement.sourceSQL).toBe(select);
    });
  }

  it("shares 50 identical reads while separating bound tenant and record values", async () => {
    const statement = db.prepare(select);
    const execute = vi.fn((tenant: string, item: string) =>
      statement.get({ $1: tenant, $2: item })?.value);
    const read = (tenant: string, item: string) =>
      reads.dedupe(key(tenant, item), () => execute(tenant, item), {
        tags: [tenant], shouldCache: value => value !== undefined,
      });

    const burst = Array.from({ length: 50 }, () => read("north", name));
    const result = await Promise.all([...burst, read("south", name), read("north", label)]);
    expect(result).toEqual([...Array(50).fill(10), 20, 30]);
    expect(execute.mock.calls).toEqual([["north", name], ["south", name], ["north", label]]);
    expect(reads.getMetrics()).toMatchObject({ coalescedHits: 49, originExecutions: 3 });
    expect(statement.sourceSQL).toBe(select);
    expect(await read("south", label)).toBeUndefined();
    expect(reads.hasCached(key("south", label))).toBe(false);

    db.prepare("UPDATE items SET value = ? WHERE tenant = ? AND name = ?").run(11, "north", name);
    expect(await read("north", name)).toBe(10);
    reads.invalidateTag("north");
    expect(await read("north", name)).toBe(11);
    expect(await read("south", name)).toBe(20);
    expect(execute).toHaveBeenCalledTimes(5);
  });

  it("shares a SQLite failure, keeps fallback local and reuses the key after recovery", async () => {
    const id = key("north", name);
    const query = vi.fn(() => db.prepare(select).get({ $1: "north", $2: name })!.value);
    // Make only this in-memory fixture's table temporarily unavailable.
    db.exec("ALTER TABLE items RENAME TO archived_items");
    const strict = reads.dedupe(id, query);
    const tolerant = reads.dedupe(id, query, { fallback: () => -1 });
    await expect(strict).rejects.toMatchObject({ code: "ERR_SQLITE_ERROR" });
    expect(await tolerant).toBe(-1);
    expect(query).toHaveBeenCalledOnce();
    expect(reads.hasCached(id)).toBe(false);

    db.exec("ALTER TABLE archived_items RENAME TO items");
    const read = () => reads.dedupe(id, query);
    expect(await Promise.all([read(), read()])).toEqual([10, 10]);
    expect(await read()).toBe(10);
    expect(query).toHaveBeenCalledTimes(2);
  });

  it("uses only placeholders for a batch and restores input order, duplicates and missing rows", async () => {
    const statements: string[] = [];
    const batch = reads.createBatcher<string, number | null>({
      async batchFn(names) {
        const marks = names.map(() => "?").join(", ");
        const statement = db.prepare(
          `SELECT name, value FROM items WHERE tenant = ? AND name IN (${marks}) ORDER BY value`
        );
        statements.push(statement.sourceSQL);
        const rows = statement.all("north", ...names);
        const values = new Map(rows.map(row => [String(row.name), Number(row.value)]));
        return names.map(item => values.get(item) ?? null);
      },
    });
    expect(await batch.loadMany([])).toEqual([]);
    expect(await batch.loadMany([label, name, label, "Missing"])).toEqual([30, 10, 30, null]);
    expect(statements).toEqual([
      "SELECT name, value FROM items WHERE tenant = ? AND name IN (?, ?, ?) ORDER BY value",
    ]);
  });

  it.each(["commit", "rollback"])("holds later reads until the application's %s", async outcome => {
    const id = key("north", name);
    const statement = db.prepare(select);
    const query = vi.fn(() => statement.get({ $1: "north", $2: name })!.value);
    const read = () => reads.dedupe(id, query);
    expect(await read()).toBe(10);
    const entered = Promise.withResolvers<void>();
    const finish = Promise.withResolvers<void>();
    const writer = reads.mutate(id, async () => {
      db.exec("BEGIN");
      try {
        db.prepare("UPDATE items SET value = ? WHERE tenant = ? AND name = ?").run(11, "north", name);
        entered.resolve();
        await finish.promise;
        if (outcome === "rollback") throw new Error("cancelled edit");
        db.exec("COMMIT");
      } catch (error) {
        db.exec("ROLLBACK");
        throw error;
      }
    });
    await entered.promise;
    const waiting = Promise.all([read(), read()]);
    await Promise.resolve();
    expect(query).toHaveBeenCalledOnce();
    finish.resolve();
    if (outcome === "rollback") await expect(writer).rejects.toThrow("cancelled edit");
    else await writer;
    const expected = outcome === "commit" ? 11 : 10;
    expect(await waiting).toEqual([expected, expected]);
    expect(await read()).toBe(expected);
    expect(query).toHaveBeenCalledTimes(2);
  });
});
