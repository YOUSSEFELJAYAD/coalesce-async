/**
 * Key generation utilities.
 *
 * Used by protocol wrappers to derive deterministic dedup keys from requests.
 *
 * A dedup key IS the identity of a request: two requests with the same key
 * receive the same response. Keys are therefore derived with a
 * collision-resistant hash (SHA-256) over a stable serialisation, never with
 * a short non-cryptographic hash that a caller could collide on purpose.
 */
/**
 * Build a key from an HTTP-style request.
 *
 * Default: `METHOD:url` (ignores body for GET/HEAD, hashes body otherwise).
 */
export function httpKey(method, url, body) {
    const m = method.toUpperCase();
    if (m === "GET" || m === "HEAD") {
        return `${m}:${url}`;
    }
    // The last segment is always present for body-carrying methods ("-" = no
    // body), so a URL that merely ends in something hash-like cannot produce
    // the key of a different request. Empty string "" is hashed distinctly from absent body.
    return `${m}:${url}:${body !== undefined && body !== null ? strongHash(body) : "-"}`;
}
/**
 * Build a key from a gRPC-style call.
 *
 * Default: `grpc:serviceName/methodName:payloadHash`
 */
export function grpcKey(service, method, payload) {
    return grpcKeyForCall(service, method, payload);
}
/** A wrapper can recheck the same invocation before dispatch and retry. */
export function grpcKeyForCall(service, method, payload, call) {
    // A name containing a delimiter is escaped, so ("a/b", "c") is not ("a", "b/c")
    // and a method name containing ":" or whitespace cannot imitate a payload/metadata suffix.
    const part = (name) => (/[/:%\s]/.test(name) ? encodeURIComponent(name) : name);
    const base = `grpc:${part(service)}/${part(method)}`;
    if (payload === undefined) {
        return base;
    }
    return `${base}:${hashRequest(payload, call)}`;
}
/**
 * Build a portable key from explicit value parts. Opaque identities are module-local.
 * Typed arrays above 65,536 elements produce a fresh key on every invocation.
 */
export function compositeKey(...parts) {
    return hashRequest(parts);
}
function createSymbolIdStore() {
    try {
        const wm = new WeakMap();
        wm.set(Symbol(), 0);
        return wm;
    }
    catch {
        return new Map();
    }
}
const identityIds = new WeakMap();
const symbolIds = createSymbolIdStore();
let fallbackSymbolIds;
let nextIdentityId = 1;
const typedArrayLength = Object.getOwnPropertyDescriptor(Object.getPrototypeOf(Uint8Array.prototype), "length")?.get;
const regExpSource = Object.getOwnPropertyDescriptor(RegExp.prototype, "source")?.get;
const arrayBufferByteLength = Object.getOwnPropertyDescriptor(ArrayBuffer.prototype, "byteLength")?.get;
const mapSize = Object.getOwnPropertyDescriptor(Map.prototype, "size").get;
const setSize = Object.getOwnPropertyDescriptor(Set.prototype, "size").get;
/** Cross-realm built-ins fail instanceof. Only probe a matching tag, then
 * verify the internal slot so a custom Symbol.toStringTag cannot spoof it. */
function isBuiltin(obj, tag, ctor, probe) {
    if (obj instanceof ctor)
        return true;
    if (tag !== `[object ${ctor.name}]` || !probe)
        return false;
    try {
        probe.call(obj);
        return true;
    }
    catch {
        return false;
    }
}
function hasExtraOwnKeys(obj, hidden) {
    const names = hidden ? Object.getOwnPropertyNames(obj) : Object.keys(obj);
    if (names.length)
        return true;
    for (const sym of Object.getOwnPropertySymbols(obj)) {
        if (hidden || Object.prototype.propertyIsEnumerable.call(obj, sym))
            return true;
    }
    return false;
}
/**
 * A stable id for THIS object/function instance. Used for values whose
 * content cannot be inspected (closures, class instances with only private
 * state): two different instances never serialise alike, so requests carrying
 * them are only coalesced when they carry the very same instance.
 */
export function identityOf(value) {
    let id = identityIds.get(value);
    if (id === undefined) {
        id = nextIdentityId++;
        identityIds.set(value, id);
    }
    return `#${id}`;
}
function symbolIdentity(sym, scoped) {
    const registered = Symbol.keyFor(sym);
    if (registered !== undefined)
        return `Symbol.for(${JSON.stringify(registered)})`;
    let id = symbolIds.get(sym) ?? fallbackSymbolIds?.get(sym);
    if (id === undefined) {
        id = nextIdentityId++;
        try {
            symbolIds.set(sym, id);
        }
        catch {
            (fallbackSymbolIds ??= new Map()).set(sym, id);
        }
    }
    return `Symbol#${id}${scoped ? keyScope() : ""}`;
}
/**
 * Deterministic serialisation for key derivation.
 *
 * Unlike JSON.stringify it is independent of object key order, distinguishes
 * Map / Set / Date / BigInt / binary / Error / Headers-like payloads instead
 * of collapsing them to `{}`, and never throws on BigInt or circular
 * references.
 *
 * This legacy formatter honors toJSON and uses local identities. For scoped
 * lookups, pass explicit values to compositeKey instead. Anything opaque (a function, a class instance exposing no own
 * properties, or an instance of a class declaring `#private` members) is
 * serialised by instance identity.
 */
export function stableStringify(value, maxNodes = Infinity) {
    return serialize(value, maxNodes, "stable");
}
/** Internal keying for request metadata, which may have hidden fields or redact its JSON output. */
export function stringifyRequest(value, maxNodes = Infinity, call) {
    return serialize(value, maxNodes, "request", call);
}
// A local counter can have the same value in every worker. Only add a
// namespace when a public key actually uses such an identity. Ordinary
// data and registered symbols must still agree across workers.
let scope;
function keyScope() {
    if (scope === undefined) {
        if (!globalThis.crypto?.getRandomValues) {
            throw new TypeError("Opaque key parts require Web Crypto. Use explicit value parts instead.");
        }
        scope = "@" + hex(globalThis.crypto.getRandomValues(new Uint8Array(16)));
    }
    return scope;
}
/** Internal hash used by public key builders that may feed a shared store. */
export function hashRequest(value, call) {
    return strongHash(serialize(value, Infinity, "key", call));
}
function serialize(value, maxNodes, mode, call) {
    const request = mode !== "stable";
    const scoped = mode === "key";
    const identify = scoped ? (obj) => identityOf(obj) + keyScope() : identityOf;
    /** The class name of a subclass instance of a built-in container ("" for the built-in itself). */
    function subclassName(obj, base) {
        const proto = Object.getPrototypeOf(obj);
        const ctor = proto?.constructor;
        if (ctor === base || !proto)
            return "";
        return ctor?.name || `Anonymous${identify(proto)}`;
    }
    const stack = [];
    /** Position on the stack of each object being serialised. */
    const onPath = new Map();
    /** Finished objects, so one reached along many paths is serialised once. */
    const finished = new Map();
    /**
     * Objects whose text depends on where they sit (they point back at an
     * ancestor), with the number of times each has been walked again. Shared
     * widely, such objects would be re-walked along every path, which grows
     * exponentially; past a limit they are represented by instance instead.
     */
    const positional = new Set();
    const rewalks = new Map();
    // Reserve children when scheduled, including all unvisited siblings on
    // the stack. Counting only visited values lets nested sparse arrays each
    // allocate the entire remaining budget before the first sibling is read.
    let nodes = 1;
    const checkBudget = (additional) => {
        if (nodes + additional > maxNodes) {
            throw new RangeError(`coalesce-async: value has more than ${maxNodes} parts; too large to derive a key from.`);
        }
    };
    checkBudget(0);
    /** Children and assembly of an object's own properties. */
    const record = (rec, hidden = request, names = hidden ? Object.getOwnPropertyNames(rec) : Object.keys(rec)) => {
        const bag = rec;
        // `hidden`: a class instance may keep what distinguishes it in
        // non-enumerable own properties, so those count too.
        names.sort();
        const labels = [];
        const children = [];
        for (const k of names) {
            const v = bag[k];
            if (v === undefined && !request)
                continue;
            labels.push((request && !Object.prototype.propertyIsEnumerable.call(rec, k) ? "hidden:" : "") + JSON.stringify(k));
            children.push(v);
        }
        const named = labels.length;
        // Symbol-keyed properties are state too (check enumerability before invoking getters)
        for (const sym of Object.getOwnPropertySymbols(rec)) {
            if (!hidden && !Object.prototype.propertyIsEnumerable.call(rec, sym))
                continue;
            const v = bag[sym];
            if (v === undefined && !request)
                continue;
            labels.push((request && !Object.prototype.propertyIsEnumerable.call(rec, sym) ? "hidden:" : "") + symbolIdentity(sym, scoped));
            children.push(v);
        }
        return {
            children,
            build: (parts) => {
                const out = parts.slice(0, named).map((part, i) => `${labels[i]}:${part}`);
                out.push(...parts.slice(named).map((part, i) => `${labels[named + i]}:${part}`).sort());
                return `{${out.join(",")}}`;
            },
        };
    };
    /** Extra own properties on an object whose first `skip` string keys are its elements. */
    const indexedExtras = (obj, skip) => {
        const keys = (request ? Object.getOwnPropertyNames(obj) : Object.keys(obj)).slice(skip);
        const extra = record(obj, request, keys);
        return extra.children.length ? extra : undefined;
    };
    const formatPrimitive = (x) => {
        switch (typeof x) {
            case "string":
                return JSON.stringify(x);
            case "number":
                return request && Object.is(x, -0) ? "-0" : String(x);
            case "boolean":
                return String(x);
            case "bigint":
                return `${x}n`;
            case "symbol":
                return symbolIdentity(x, scoped);
        }
    };
    /** The text of `x` if it needs no further work; otherwise schedules it and returns undefined. */
    const open = (x) => {
        if (x === null)
            return "null";
        switch (typeof x) {
            case "string":
            case "number":
            case "boolean":
            case "bigint":
            case "symbol":
                return formatPrimitive(x);
            case "undefined":
                return "undefined";
            case "function":
                return `Function${identify(x)}`;
        }
        const obj = x;
        const at = onPath.get(obj);
        if (at !== undefined) {
            // How far up the cycle points is part of the shape. Everything between
            // here and that object now depends on its position.
            for (let i = at + 1; i < stack.length; i++)
                stack[i].escapes = true;
            return `Circular(${stack.length - at})`;
        }
        const known = finished.get(obj);
        if (known !== undefined)
            return known;
        if (positional.has(obj)) {
            const again = (rewalks.get(obj) ?? 0) + 1;
            rewalks.set(obj, again);
            if (again > MAX_REWALKS)
                return `Shared${identify(obj)}`;
        }
        const proto = Object.getPrototypeOf(obj);
        const isPlain = proto === Object.prototype || proto === null;
        if (!isPlain && keepsPrivateState(proto)) {
            const ctorName = obj.constructor?.name || `Anonymous${identify(proto)}`;
            const id = `${ctorName}${identify(obj)}`;
            if (!request)
                return id;
            // Private state requires instance identity. Visible fields can still
            // change between requests made with that same instance.
            const fields = record(obj);
            checkBudget(fields.children.length);
            nodes += fields.children.length;
            onPath.set(obj, stack.length);
            stack.push({ obj, children: fields.children, parts: [], next: 0, escapes: false,
                build: parts => id + fields.build(parts) });
            return undefined;
        }
        const binaryText = (bytes) => {
            if (maxNodes < Infinity && bytes.byteLength > 0) {
                nodes += Math.floor(bytes.byteLength / 64);
                checkBudget(0);
            }
            return bytes.byteLength > 256 ? `h:${sha256Bytes(bytes)}:${bytes.byteLength}` : hex(bytes);
        };
        let children;
        let build;
        /** Own fields a built-in container carries besides its contents (a subclass field, `match.index`, ...). */
        const withExtras = (extra) => {
            if (!extra || extra.children.length === 0)
                return;
            const inner = build;
            const count = children.length;
            children = [...children, ...extra.children];
            build = (parts) => `${inner(parts.slice(0, count))}+${extra.build(parts.slice(count))}`;
        };
        const tag = isPlain || Array.isArray(obj) || Object.hasOwn(obj, Symbol.toStringTag)
            ? ""
            : Object.prototype.toString.call(obj);
        if (isBuiltin(obj, tag, RegExp, regExpSource)) {
            const reStr = RegExp.prototype.toString.call(obj);
            const lastIndex = obj.lastIndex;
            const sub = subclassName(obj, RegExp);
            children = lastIndex === 0 ? [] : [lastIndex];
            build = (parts) => `${sub}RegExp(${JSON.stringify(reStr)}${parts.length ? `@${parts[0]}` : ""})`;
            if (hasExtraOwnKeys(obj, request))
                withExtras(record(obj));
        }
        else if (isBuiltin(obj, tag, ArrayBuffer, arrayBufferByteLength)) {
            const sub = subclassName(obj, ArrayBuffer);
            const text = `${sub}ArrayBuffer(${binaryText(new Uint8Array(obj))})`;
            if (!hasExtraOwnKeys(obj, request))
                return text;
            const extra = record(obj);
            children = extra.children;
            build = (parts) => (parts.length > 0 ? `${text}+${extra.build(parts)}` : text);
        }
        else if (ArrayBuffer.isView(obj)) {
            // The view type is part of the value: Uint8Array[1,0] is not Uint16Array[1]
            const name = obj.constructor?.name || `Anonymous${identify(proto)}`;
            const text = `${name}(${binaryText(new Uint8Array(obj.buffer, obj.byteOffset, obj.byteLength))})`;
            // Named properties added to the view. For TypedArrays, finding them means
            // listing every index as well, so it is only done for views of moderate size.
            // DataView (including cross-realm) has no indexed properties, so its own keys are always cheap to scan.
            let isDataView = obj instanceof DataView;
            let length = 0;
            if (!isDataView) {
                if (typedArrayLength) {
                    try {
                        length = typedArrayLength.call(obj);
                    }
                    catch {
                        // Cross-realm DataView (lacks [[TypedArrayName]] internal slot)
                        isDataView = true;
                    }
                }
                else {
                    length = obj.length ?? 0;
                }
            }
            if (!isDataView && length > MAX_VIEW_KEYS_SCAN) {
                // Listing the indices can exhaust memory. Even the same view
                // can carry different named fields on its next use. Only recheck
                // it within one call, never reuse its key across calls.
                return request ? text + identify(obj) + ":call" + identify(call ?? {}) : text;
            }
            const extras = indexedExtras(obj, length);
            if (!extras)
                return text;
            children = extras.children;
            build = (parts) => `${text}+${extras.build(parts)}`;
        }
        else if (obj instanceof Number ||
            obj instanceof String ||
            obj instanceof Boolean ||
            obj instanceof BigInt ||
            obj instanceof Symbol) {
            // The primitive inside, whatever a subclass's valueOf() says
            const inner = obj instanceof Number
                ? Number.prototype.valueOf.call(obj)
                : obj instanceof String
                    ? String.prototype.valueOf.call(obj)
                    : obj instanceof Boolean
                        ? Boolean.prototype.valueOf.call(obj)
                        : obj instanceof BigInt
                            ? BigInt.prototype.valueOf.call(obj)
                            : Symbol.prototype.valueOf.call(obj);
            const text = `Box(${formatPrimitive(inner)})`;
            const extras = indexedExtras(obj, obj instanceof String ? inner.length : 0);
            if (!extras)
                return text;
            children = extras.children;
            build = (parts) => `${text}+${extras.build(parts)}`;
        }
        else {
            // An iterator can only be read once: looking inside would use it up for
            // the caller. Two iterators are the same only if they are the same object.
            if (typeof obj.next === "function" && typeof obj[Symbol.iterator] === "function") {
                try {
                    if (obj[Symbol.iterator]() === obj)
                        return `Iterator${identify(obj)}`;
                }
                catch {
                    return `Iterator${identify(obj)}`;
                }
            }
            if (isBuiltin(obj, tag, Date, Date.prototype.getTime)) {
                children = [];
                const sub = subclassName(obj, Date);
                build = () => `${sub}Date(${Date.prototype.getTime.call(obj)})`;
                if (!hasExtraOwnKeys(obj, request))
                    return build([]);
                withExtras(record(obj));
            }
            else if (Array.isArray(obj)) {
                const length = obj.length;
                checkBudget(length);
                // Visit holes too. A subclass can supply an unbounded iterator
                // even when its actual indexed contents fit in the budget.
                children = [];
                for (let i = 0; i < length; i++)
                    children.push(obj[i]);
                const sub = subclassName(obj, Array);
                const holes = [], hidden = [];
                if (request) {
                    for (let i = 0; i < length; i++) {
                        if (!Object.hasOwn(obj, i))
                            holes.push(i);
                        else if (!Object.prototype.propertyIsEnumerable.call(obj, i))
                            hidden.push(i);
                    }
                }
                // Close each list so a numeric sibling in an outer array cannot
                // be mistaken for another missing or non-enumerable index.
                build = (parts) => `${sub}[${parts.join(",")}]` +
                    (holes.length ? `holes:[${holes.join(",")}]` : "") +
                    (hidden.length ? `hidden:[${hidden.join(",")}]` : "");
                // Keep descriptors on the original array. A property spread can
                // observe whether a named field (including a Symbol) is enumerable.
                const keys = request ? Object.getOwnPropertyNames(obj) : Object.keys(obj);
                let start = keys.length;
                while (start && keys[start - 1] !== "length" && !isArrayIndex(keys[start - 1]))
                    start--;
                if (start < keys.length || Object.getOwnPropertySymbols(obj).length) {
                    withExtras(record(obj, request, keys.slice(start)));
                }
            }
            else if (isBuiltin(obj, tag, Map, mapSize)) {
                checkBudget(mapSize.call(obj) * 2);
                children = [];
                for (const [k, v] of Map.prototype.entries.call(obj))
                    children.push(k, v);
                build = (parts) => {
                    const entries = [];
                    for (let i = 0; i < parts.length; i += 2)
                        entries.push(`${parts[i]}=>${parts[i + 1]}`);
                    return `${subclassName(obj, Map)}Map{${entries.sort().join(",")}}`;
                };
                if (hasExtraOwnKeys(obj, request))
                    withExtras(record(obj));
            }
            else if (isBuiltin(obj, tag, Set, setSize)) {
                checkBudget(setSize.call(obj));
                children = Array.from(Set.prototype.values.call(obj));
                build = (parts) => `${subclassName(obj, Set)}Set{${parts.sort().join(",")}}`;
                if (hasExtraOwnKeys(obj, request))
                    withExtras(record(obj));
            }
            else if (obj instanceof Error) {
                const own = record(obj);
                // `cause` and `errors` (AggregateError) are own, non-enumerable properties
                const cause = Object.prototype.hasOwnProperty.call(obj, "cause") ? [obj.cause] : [];
                const errors = Object.prototype.hasOwnProperty.call(obj, "errors") ? [obj.errors] : [];
                children = [obj.name, obj.message, ...cause, ...errors, ...own.children];
                build = (parts) => {
                    let idx = 2;
                    const causePart = cause.length ? `cause:${parts[idx++]},` : "";
                    const errorsPart = errors.length ? `errors:${parts[idx++]},` : "";
                    return `Error(${parts[0]},${parts[1]},${causePart}${errorsPart}${own.build(parts.slice(idx))})`;
                };
            }
            else {
                const rawCtorName = obj.constructor?.name;
                const typeName = isPlain
                    ? ""
                    : rawCtorName
                        ? rawCtorName
                        : proto
                            ? `Anonymous${identify(proto)}`
                            : "Object";
                const withToJson = obj;
                if (typeof withToJson.toJSON === "function") {
                    children = [withToJson.toJSON()];
                    build = (parts) => `${typeName}J(${parts[0]})`;
                    if (request)
                        withExtras(record(obj, true));
                }
                else if (!isPlain && typeof obj[Symbol.iterator] === "function") {
                    // Headers, URLSearchParams, FormData and other iterables keep their
                    // state behind an iterator rather than in enumerable properties...
                    const items = [];
                    for (const item of obj) {
                        items.push(item);
                        checkBudget(items.length);
                    }
                    // ...and may carry ordinary fields (string or Symbol) next to what they iterate over
                    const own = hasExtraOwnKeys(obj, true) ? record(obj, true) : undefined;
                    children = own ? [...items, ...own.children] : items;
                    build = (parts) => `${typeName}<${parts.slice(0, items.length).join(",")}>${own ? own.build(parts.slice(items.length)) : ""}`;
                }
                else if (!isPlain &&
                    Object.getOwnPropertyNames(obj).length === 0 &&
                    Object.getOwnPropertySymbols(obj).length === 0) {
                    // Nothing observable: fall back to instance identity.
                    return `${typeName}${identify(obj)}`;
                }
                else {
                    const own = record(obj, request || !isPlain);
                    children = own.children;
                    build = (parts) => `${typeName}${own.build(parts)}`;
                }
            }
        }
        checkBudget(children.length);
        nodes += children.length;
        onPath.set(obj, stack.length);
        stack.push({ obj, children, build, parts: [], next: 0, escapes: false });
        return undefined;
    };
    const first = open(value);
    if (first !== undefined)
        return first;
    let result = "";
    while (stack.length > 0) {
        const task = stack[stack.length - 1];
        if (task.next < task.children.length) {
            const text = open(task.children[task.next++]);
            if (text !== undefined)
                task.parts.push(text);
            continue;
        }
        stack.pop();
        onPath.delete(task.obj);
        let text = task.build(task.parts);
        if (!task.escapes) {
            // Self-contained: its text is the same wherever it appears. Long texts
            // are replaced by their hash, so a value shared along many paths (or
            // simply large) never makes the result grow without bound.
            // (`#(` cannot be produced by any value: type names are identifiers.)
            if (text.length > COMPACT_ABOVE)
                text = `#(${strongHash(text)})`;
            finished.set(task.obj, text);
        }
        else {
            // Depends on its position, so it cannot be reused as it is.
            positional.add(task.obj);
        }
        if (stack.length > 0)
            stack[stack.length - 1].parts.push(text);
        else
            result = text;
    }
    return result;
}
/** A real array index: a canonical integer below 2^32 - 1. Other numeric-looking keys are ordinary properties. */
function isArrayIndex(key) {
    return /^(?:0|[1-9]\d{0,9})$/.test(key) && Number(key) < 4294967295;
}
/** Typed arrays up to this many elements are checked for extra named properties. */
const MAX_VIEW_KEYS_SCAN = 65_536;
/** How often one position-dependent object is walked again before it is keyed by instance. */
const MAX_REWALKS = 16;
/** Serialised objects longer than this are represented by their SHA-256. */
const COMPACT_ABOVE = 2048;
const privateStateByProto = new WeakMap();
/** Source patterns of `#private` members, native or as compiled by TypeScript / Babel / SWC. */
const PRIVATE_MEMBER = /(?:[.{};\r\n]|\*\/|\b(?:static|get|set))\s*#[\p{ID_Start}$_\\]|#[\p{ID_Start}$_\\][\p{ID_Continue}$\\]*\s+in\s|__classPrivateField|_classPrivateField|_class_private_field|__private(?:Add|Get|Set|Method|In|Wrapper)\b/u;
/**
 * Web platform containers whose complete state is observable through
 * iteration (they may use `#private` fields internally, e.g. undici).
 * They are compared structurally; a subclass adding its own private
 * members is still detected at its own level of the prototype chain.
 */
const ITERATION_COMPLETE_PROTOS = new Set(["Headers", "URLSearchParams", "FormData"]
    .map((name) => globalThis[name])
    .filter((ctor) => typeof ctor === "function")
    .map((ctor) => ctor.prototype));
/**
 * True when the class of an instance (or one it extends) declares private
 * members. Their values cannot be read from outside, so such an instance
 * cannot be compared by its visible fields.
 */
export function keepsPrivateState(proto) {
    if (proto === null || proto === Object.prototype)
        return false;
    if (ITERATION_COMPLETE_PROTOS.has(proto))
        return false;
    const cached = privateStateByProto.get(proto);
    if (cached !== undefined)
        return cached;
    let found = false;
    try {
        const ctor = proto.constructor;
        if (typeof ctor === "function" && PRIVATE_MEMBER.test(Function.prototype.toString.call(ctor)))
            found = true;
    }
    catch {
        found = true; // cannot look: assume the worst
    }
    if (!found)
        found = keepsPrivateState(Object.getPrototypeOf(proto));
    privateStateByProto.set(proto, found);
    return found;
}
function hex(bytes) {
    let out = "";
    for (let i = 0; i < bytes.length; i++) {
        out += (bytes[i] < 16 ? "0" : "") + bytes[i].toString(16);
    }
    return out;
}
// ─── Hashing ──────────────────────────────────────────────────────────
const SHA256_K = new Uint32Array([
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
]);
const LONE_SURROGATE = /[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/;
/**
 * UTF-8 bytes of a string. TextEncoder turns every unpaired surrogate into
 * the same replacement character, which would make different strings hash
 * alike; those are encoded as their own three bytes instead (never produced
 * by any well-formed string, so nothing else can collide with them).
 */
function utf8(str) {
    if (!LONE_SURROGATE.test(str))
        return new TextEncoder().encode(str);
    const out = [];
    for (let i = 0; i < str.length; i++) {
        let cp = str.charCodeAt(i);
        if (cp >= 0xd800 && cp <= 0xdbff && i + 1 < str.length) {
            const low = str.charCodeAt(i + 1);
            if (low >= 0xdc00 && low <= 0xdfff) {
                cp = 0x10000 + ((cp - 0xd800) << 10) + (low - 0xdc00);
                i++;
            }
        }
        if (cp < 0x80)
            out.push(cp);
        else if (cp < 0x800)
            out.push(0xc0 | (cp >> 6), 0x80 | (cp & 0x3f));
        else if (cp < 0x10000)
            out.push(0xe0 | (cp >> 12), 0x80 | ((cp >> 6) & 0x3f), 0x80 | (cp & 0x3f));
        else
            out.push(0xf0 | (cp >> 18), 0x80 | ((cp >> 12) & 0x3f), 0x80 | ((cp >> 6) & 0x3f), 0x80 | (cp & 0x3f));
    }
    return Uint8Array.from(out);
}
/**
 * SHA-256 of a string (UTF-8), as lowercase hex.
 *
 * Synchronous, dependency-free and runtime-agnostic (Node, browsers, edge),
 * so key derivation never needs `node:crypto` or async WebCrypto.
 */
export function strongHash(str) {
    return sha256Bytes(utf8(str));
}
function sha256Bytes(data) {
    const bitLen = data.length * 8;
    // Read complete blocks in place. Only the final one or two blocks need
    // a copy for padding, regardless of the size of the original view.
    const complete = data.length - data.length % 64;
    const view = new DataView(data.buffer, data.byteOffset, complete);
    const remaining = data.subarray(complete);
    const tail = new Uint8Array(remaining.length < 56 ? 64 : 128);
    tail.set(remaining);
    tail[remaining.length] = 0x80;
    const final = new DataView(tail.buffer);
    final.setUint32(tail.length - 8, Math.floor(bitLen / 0x100000000), false);
    final.setUint32(tail.length - 4, bitLen >>> 0, false);
    const h = new Uint32Array([
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
    ]);
    const w = new Uint32Array(64);
    for (let off = 0; off < complete + tail.length; off += 64) {
        const block = off < complete ? view : final;
        const start = off < complete ? off : off - complete;
        for (let i = 0; i < 16; i++)
            w[i] = block.getUint32(start + i * 4, false);
        for (let i = 16; i < 64; i++) {
            const a = w[i - 15];
            const b = w[i - 2];
            const s0 = ((a >>> 7) | (a << 25)) ^ ((a >>> 18) | (a << 14)) ^ (a >>> 3);
            const s1 = ((b >>> 17) | (b << 15)) ^ ((b >>> 19) | (b << 13)) ^ (b >>> 10);
            w[i] = (w[i - 16] + s0 + w[i - 7] + s1) | 0;
        }
        let a = h[0], b = h[1], c = h[2], d = h[3], e = h[4], f = h[5], g = h[6], hh = h[7];
        for (let i = 0; i < 64; i++) {
            const S1 = ((e >>> 6) | (e << 26)) ^ ((e >>> 11) | (e << 21)) ^ ((e >>> 25) | (e << 7));
            const ch = (e & f) ^ (~e & g);
            const t1 = (hh + S1 + ch + SHA256_K[i] + w[i]) | 0;
            const S0 = ((a >>> 2) | (a << 30)) ^ ((a >>> 13) | (a << 19)) ^ ((a >>> 22) | (a << 10));
            const maj = (a & b) ^ (a & c) ^ (b & c);
            const t2 = (S0 + maj) | 0;
            hh = g;
            g = f;
            f = e;
            e = (d + t1) | 0;
            d = c;
            c = b;
            b = a;
            a = (t1 + t2) | 0;
        }
        h[0] += a;
        h[1] += b;
        h[2] += c;
        h[3] += d;
        h[4] += e;
        h[5] += f;
        h[6] += g;
        h[7] += hh;
    }
    let out = "";
    for (let i = 0; i < 8; i++)
        out += h[i].toString(16).padStart(8, "0");
    return out;
}
/**
 * Fast, non-cryptographic 32-bit string hash (djb2).
 *
 * @deprecated Collisions are trivial to construct ("ab" and "bA" collide), so
 * this must never be used as a dedup/cache key. Kept only for backwards
 * compatibility; the library itself uses {@link strongHash}.
 */
export function simpleHash(str) {
    let hash = 5381;
    for (let i = 0; i < str.length; i++) {
        // hash * 33 + char
        hash = ((hash << 5) + hash + str.charCodeAt(i)) | 0;
    }
    // Convert to unsigned hex
    return (hash >>> 0).toString(16);
}
