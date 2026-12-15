# How coalesce-async works, in diagrams

The diagrams below are [Mermaid](https://mermaid.js.org/). They render on
GitHub and GitLab, and in VS Code with a Mermaid preview extension.

- [1. What happens to one `dedupe()` call](#1-what-happens-to-one-dedupe-call)
- [2. Many callers, one execution](#2-many-callers-one-execution)
- [3. Stale-while-revalidate](#3-stale-while-revalidate)
- [4. Mutation barrier](#4-mutation-barrier)
- [5. Circuit breaker](#5-circuit-breaker)
- [6. Express middleware](#6-express-middleware)
- [7. How an HTTP key is built](#7-how-an-http-key-is-built)
- [8. Ten pods, one Redis](#8-ten-pods-one-redis)
- [9. Wait cycles](#9-wait-cycles)
- [10. Stress test results](#10-stress-test-results)

For the problem this solves and the prior work it builds on, see
[RESEARCH.md](RESEARCH.md).

---

## 1. What happens to one `dedupe()` call

```mermaid
flowchart TD
    call["dedupe(key, fn)"] --> reentrant{"Called from inside a read<br/>or mutation of this key?"}
    reentrant -- yes --> direct["Run fn directly<br/>(not shared, not cached)"]
    reentrant -- no --> barrier{"A mutation holds the key?"}
    barrier -- yes --> waitm["Wait for the mutation"] --> barrier
    barrier -- no --> fresh{"Fresh value in cache?"}
    fresh -- yes --> hit["Return cached value"]
    fresh -- no --> stale{"Stale value inside<br/>the SWR window?"}
    stale -- yes --> swr["Return stale value now,<br/>refresh if capacity and breaker allow"]
    stale -- no --> flying{"Joinable flight for the same key?"}
    flying -- yes --> join["Join it: share its result"]
    flying -- no --> room{"Below maxInflight?"}
    room -- no --> over{"overflow"}
    over -- queue --> queue["Wait in the queue<br/>(queueTimeoutMs)"] --> room
    over -- reject --> rej["Reject"]
    room -- yes --> cb{"Circuit breaker<br/>allows it?"}
    cb -- no --> fb["Fallback, or<br/>CircuitBreakerOpenError"]
    cb -- yes --> run["Run fn (with retries)"]
    run --> ok{"Succeeded?"}
    ok -- yes --> store["Cache it if ttl/swr is set<br/>and shouldCache allows"] --> out["Every caller gets the value"]
    ok -- no --> err["Every caller gets the error<br/>(or its own fallback)"]
```

## 2. Many callers, one execution

Without coalescing, a burst of identical requests becomes a burst of identical
upstream calls. With it, the first caller does the work and the rest share it.

```mermaid
sequenceDiagram
    participant A as Caller 1
    participant B as Caller 2
    participant N as Caller 200
    participant C as Coalescer
    participant DB as Database

    A->>C: dedupe("user:42")
    C->>DB: SELECT ... (the only query)
    B->>C: dedupe("user:42")
    Note over C: already in flight: join
    N->>C: dedupe("user:42")
    Note over C: already in flight: join
    DB-->>C: row
    C-->>A: row
    C-->>B: row
    C-->>N: row
```

Each caller can leave on its own via `signal`. When the last waiter leaves,
the coalescer aborts the group signal and detaches the flight. A function
that ignores the signal continues to occupy its `maxInflight` slot until it
settles. New work at capacity is rejected unless `overflow: "queue"` is set.

## 3. Stale-while-revalidate

```mermaid
sequenceDiagram
    participant U as Caller
    participant C as Coalescer
    participant O as Origin

    Note over C: t = 0, value cached (ttl 1 s, swr 5 s)
    U->>C: dedupe(key) at t = 0.5 s
    C-->>U: cached value (fresh)
    U->>C: dedupe(key) at t = 2 s
    C-->>U: cached value (stale, returned at once)
    C->>O: one background refresh
    O-->>C: new value
    Note over C: cache updated
    U->>C: dedupe(key) at t = 2.1 s
    C-->>U: new value
    Note over C: the refresh restarts both windows.<br/>Without a refresh the original entry expires at t = 6 s.
```

A successful refresh starts a new TTL. Each finite cache expiry timer holds
weak references to its owner and entry. The timer alone cannot keep a discarded
coalescer alive.

## 4. Mutation barrier

`mutate(key, fn)` makes a write and the reads around it line up: reads already
running finish first, the write runs alone, and reads that arrive meanwhile see
the result of the write.

```mermaid
sequenceDiagram
    participant R1 as Read (running)
    participant W as mutate("user:42")
    participant R2 as Read (arrives during the write)
    participant C as Coalescer

    R1->>C: dedupe("user:42") is executing
    W->>C: mutate("user:42")
    Note over C: barrier raised:<br/>no new read may start
    R2->>C: dedupe("user:42")
    Note over C: held back by the barrier
    R1-->>C: finished
    Note over C: running reads drained
    C->>W: run the write
    W-->>C: done
    Note over C: cache entry dropped,<br/>barrier lowered
    C->>R2: now runs, sees the new data
```

Mutations of one key run one after another. A read still in flight when a key
is invalidated answers its own callers but is not cached, and later callers do
not join it. A same-key read or stream started inside the mutation can run
during the write. Await the mutation first for a read of the final state.

## 5. Circuit breaker

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> OPEN: failureThreshold failures in a row
    OPEN --> HALF_OPEN: resetTimeoutMs elapsed
    HALF_OPEN --> CLOSED: halfOpenSuccessThreshold trial successes
    HALF_OPEN --> OPEN: a trial fails
    note right of OPEN
        Calls fail at once
        (or get their fallback)
    end note
    note right of HALF_OPEN
        One trial call at a time,
        everything else is rejected
    end note
```

## 6. Express middleware

```mermaid
flowchart TD
    req["Incoming request"] --> method{"Method in `methods`?<br/>(GET, HEAD by default)"}
    method -- no --> pass["next(): not touched"]
    method -- yes --> body{"Has a body nobody has read?"}
    body -- yes --> pass
    body -- no --> key["Build the key<br/>(see next diagram)"]
    key --> known{"Route known to answer<br/>per request (Vary: *,<br/>Set-Cookie, private)?"}
    known -- yes --> pass
    known -- no --> state{"Cached response,<br/>or one in flight,<br/>for this key?"}
    state -- no --> leader["LEADER: run the handler,<br/>answer normally,<br/>record status + headers + body,<br/>note which headers it read"]
    state -- yes --> wait["FOLLOWER: wait for the leader<br/>(or take the cached copy)"]
    leader --> share{"Shareable?<br/>not personal, not streamed,<br/>not over maxBodyBytes"}
    share -- no --> own["Followers run their own handler"]
    share -- yes --> vary{"Follower's values for the<br/>headers the response depends on<br/>match the leader's?"}
    wait --> share
    vary -- yes --> replay["Replay the recorded response"]
    vary -- no --> retry["Try once more under the<br/>variant key, else own handler"]
```

In Express, the request that triggers a refresh runs the live handler.
Followers can still receive stale copies during the refresh. The Web
adapter can return stale data to the triggering caller as well. If its body
capture times out, followers run independently and the foreground leader
continues reading its stream.

## 7. How an HTTP key is built

The diagram shows default server middleware keys. A custom `keyGenerator`
takes responsibility for caller separation. The standalone `canonicalHttpKey`
helper hashes only headers explicitly listed in `includeHeaders`.

```mermaid
flowchart LR
    subgraph defaults["Middleware defaults"]
        m["Method"]
        u["URL: path as received,<br/>query sorted by name,<br/>_t / _ / nocache dropped"]
        id["Identity headers:<br/>Authorization, Cookie,<br/>Proxy-Authorization, X-Api-Key"]
        rt["Routing headers:<br/>Host, :authority, Forwarded,<br/>selected proxy headers"]
        vr["Variant headers:<br/>Range, If-None-Match, ..."]
    end
    subgraph express["Express middleware adds"]
        tls["TLS client certificate"]
        st["State left by earlier middleware:<br/>req.user, req.session,<br/>res.locals, req.body, ..."]
        rd["Headers the handler read<br/>(tracked automatically)"]
    end
    subgraph learned["Learned per route"]
        va["Headers named in the<br/>response's Vary"]
    end
    defaults --> k["Method and URL with hashed identity and variant fields"]
    express --> k
    learned --> k
    cu["Optional identity(req)"] --> k
    web["Web adds all non-ignored headers by default"] --> k
```

The routing list includes `X-Forwarded-Host`, `X-Forwarded-Proto`,
`X-Forwarded-Port`, `X-Forwarded-Prefix`, `X-Original-URL` and `X-Rewrite-URL`
alongside `Host`, `:authority` and `Forwarded`. The `"all"` mode skips
connection and tracing noise and the client-IP headers `X-Forwarded-For`,
`X-Real-IP`, `X-Client-IP`, `True-Client-IP` and `CF-Connecting-IP`.
Use `includeHeaders` or `identity` for dependencies on these fields.
Express auto tracking records explicit tracing and client-IP header reads.
The response’s `Vary` fields must match before replay.

## 8. Ten pods, one Redis

`RedisDistributedCoalescer` first shares work inside each process, then across
processes: one pod takes a lock and runs the function, the others wait for its
result.

```mermaid
sequenceDiagram
    participant CA as 200 callers on pod A
    participant PA as Pod A
    participant R as Redis
    participant PB as Pod B
    participant CB as 200 callers on pod B

    CA->>PA: dedupe("report")
    Note over PA: 200 callers, 1 local flight
    CB->>PB: dedupe("report")
    Note over PB: 200 callers, 1 local flight
    PA->>R: INCR arrival counter
    PB->>R: INCR arrival counter
    PA->>R: SET lock NX PX (wins)
    PB->>R: SET lock NX PX (refused)
    PB->>R: SUBSCRIBE result channel
    PA->>R: verify current token
    opt first renewal already due
      PA->>R: compare and extend atomically or re-enter election
    end
    Note over PA: runs fn under a renewable lease
    PA-->>CA: local result
    PA->>R: store result, release lock, PUBLISH
    R-->>PB: result message
    Note over PB: check Redis arrival order first,<br/>fall back to time when unavailable
    PB-->>CB: result
```

For a missing arrival counter, the first caller uses `SET NX` with a
random starting value and a TTL before incrementing it. This reduces the
risk of repeating a recently lost counter range. With reliable arrival
counters, the waiter compares its Redis sequence number with the count at
completion. Otherwise completion must be later
than the call time plus `clockSkewMs`. By default a late caller competes for
a new lease. Set `resultReuseMs` to opt into reuse of completed successes.

Renewal timing includes the elapsed grant and verification round trips.
Workers discard stale cleanup observations. Without Lua, ownership can
change between a read and a separate write. Expiry or loss of Redis state
can also permit a second origin while the first still runs.

The elected pod retries the origin under the lease. Remote callers receive
JSON values or errors reconstructed from name and message. At shutdown,
`await coalescer.close()` stops renewals, clears the local cache and releases
subscriptions. Applications remain responsible for connections they supplied.

## 9. Wait cycles

Code on two keys can end up waiting on itself in a circle. The coalescer
follows who waits for whom and lets the call that would close the circle run
directly instead.

```mermaid
flowchart LR
    M["mutate('A')<br/>holds key A"] -- "awaits" --> B["read of 'B'<br/>(started by someone else)"]
    B -- "its function calls" --> RA["dedupe('A')"]
    RA -. "would have to wait for" .-> M
    RA == "runs directly instead" ==> done["all three settle"]
```

The same is done for calls that are only awaited later, for callers leaving
the overflow queue, and for mutations queued behind one another. What cannot
be followed is listed in [API.md](API.md#known-limits-and-how-to-handle-them).

## 10. Stress test results

The [historical measurements](../README.md#historical-measurements-on-node-26-and-linux-x64)
use one million `dedupe()` calls per workload in a single Node process.
The harness simulates upstream work with timers and coordinates the last
two scenarios through Redis. It generates no HTTP traffic. The uncoalesced
baseline assumes one origin execution per caller.

```mermaid
xychart-beta
    title "Coalescer calls per second, 1,000,000 calls each"
    x-axis ["Local", "10 instances (Redis)", "1 instance (Redis)"]
    y-axis "calls / s" 0 --> 450000
    bar [400000, 130000, 28000]
```

```mermaid
xychart-beta
    title "Function executions per 1,000,000 calls"
    x-axis ["Assumed baseline", "Local", "10 instances (Redis)", "1 instance (Redis)"]
    y-axis "executions" 0 --> 1000000
    bar [1000000, 5000, 500, 5000]
```

| Scenario | Caller invocations | Function executions | Executions saved |
|---|---|---|---|
| Assumed baseline without coalescing | 1,000,000 | 1,000,000 | 0% |
| Local, bursts of 200 | 1,000,000 | 5,000 | 99.5% |
| 10 instances x 200 on Redis | 1,000,000 | 500 to 504 | 99.95% |
| 1 instance x 200 on Redis | 1,000,000 | 5,000 | 99.5% |
