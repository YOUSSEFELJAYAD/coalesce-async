# The problem, the research behind it, and what else exists

This document explains what coalesce-async is for, which published ideas it is
built on, and which other tools address the same problems.

- [1. The problem](#1-the-problem)
- [2. Why it is harder than it looks](#2-why-it-is-harder-than-it-looks)
- [3. Research and prior art used](#3-research-and-prior-art-used)
- [4. What exists on the market](#4-what-exists-on-the-market)
- [5. Where this library sits](#5-where-this-library-sits)
- [6. Open problems](#6-open-problems)
- [7. References](#7-references)

How the library itself works is drawn in [ARCHITECTURE.md](ARCHITECTURE.md).

---

## 1. The problem

A service is asked the same question many times at once. Each request does the
same expensive work (a database query, an upstream HTTP call, an LLM
completion), and all of them get the same answer.

```mermaid
sequenceDiagram
    participant U as 200 identical requests
    participant S as Service
    participant DB as Database

    U->>S: GET /products/42 (x200, same instant)
    S->>DB: SELECT ... (x200)
    Note over DB: 200 identical queries,<br/>199 of them wasted
    DB-->>S: the same row (x200)
    S-->>U: the same response (x200)
```

This has several names, depending on where it shows up:

| Name | Situation |
|---|---|
| **Thundering herd** | Many waiters are released at once and all do the same work. |
| **Cache stampede / dog-piling** | A popular cache entry expires, every request misses at the same moment, and all of them recompute it. |
| **Duplicate in-flight requests** | A UI or a fan-out service issues the same call from several places before the first one returns. |
| **Retry storm** | A slow dependency causes timeouts, clients retry, and the retries add load to the dependency that was already slow. |

The cost is not only wasted work. A stampede usually arrives when the system
is least able to absorb it: just after a cache flush, a deploy, or a
dependency slowing down. The duplicated load then makes the slowdown worse,
which causes more timeouts and retries. Small incidents become outages this
way.

The fix sounds simple: **when the same work is already in progress, wait for
it instead of starting it again.**

```mermaid
sequenceDiagram
    participant U as 200 identical requests
    participant S as Service + coalescer
    participant DB as Database

    U->>S: GET /products/42 (x200, same instant)
    S->>DB: SELECT ... (once)
    DB-->>S: the row
    S-->>U: the same response (x200)
```

In the local stress workload, one million calls to `dedupe()` in bursts of 200
produce 5,000 executions of a timer-based function (see
[ARCHITECTURE.md](ARCHITECTURE.md#10-stress-test-results)).

## 2. Why it is harder than it looks

Sharing one result between callers is only correct if the callers are
entitled to the same result. Most of the work in this library is about the
cases where they are not.

```mermaid
flowchart TD
    q["Two requests look the same.<br/>May they share one response?"]
    q --> who["Same caller?<br/>credentials, tenant, session"]
    q --> what["Same request?<br/>URL, body, headers that<br/>change the answer"]
    q --> when["Asked at a time when the<br/>answer is still valid?<br/>after a write, after invalidation"]
    q --> where["Same process, or<br/>another pod with another clock?"]
    who --> leak["Wrong: one user sees<br/>another user's data"]
    what --> poison["Wrong: cache poisoning,<br/>wrong language or format"]
    when --> stale["Wrong: a read that predates<br/>a write is served after it"]
    where --> twice["Wrong: the work runs twice,<br/>or an old result is reused"]
```

- **Identity.** Two requests for `/me` are identical byte for byte except for
  the `Authorization` header. Sharing them leaks one user's data to another.
- **Variants.** The same URL can legitimately produce different responses:
  by `Accept-Language`, by `Range`, by a conditional header, by `Host` behind
  a proxy. HTTP describes this with `Vary`, but handlers often forget to set it.
- **Writes.** A read that started before a write must not be handed to a
  caller that asked after the write.
- **Cancellation.** If the first caller gives up, the others must not lose
  their result. If all give up, the work should stop.
- **Failure.** If the shared work fails, every caller fails at once. Retries,
  fallbacks and circuit breaking have to be decided per caller or per key.
- **Several processes.** Coordinating through a shared store introduces
  locks, lock expiry, clock differences and the question of what "the same
  moment" means.
- **Re-entrancy.** Code that is already inside the shared work may ask for the
  same key again, and would then wait for itself.

## 3. Research and prior art used

Each row names an idea, where it comes from, and where it appears in this
library.

| Idea | Source | Used here as |
|---|---|---|
| **Single flight**: one execution per key, later callers wait for it | Go's `groupcache`, later `golang.org/x/sync/singleflight` [1] | `Coalescer.dedupe()` |
| **Leases** against stampedes and stale writes: the first to miss gets a token, others wait; an invalidation voids the token | Nishtala et al., *Scaling Memcache at Facebook*, NSDI 2013 [2] | A read in flight when its key is invalidated is not cached, and later callers do not join it; `mutate()` |
| **Stale-while-revalidate**: serve the old value while one refresh runs | RFC 5861 [3] | `swr` option |
| **Probabilistic early expiration** (XFetch): recompute slightly before expiry, at random, so entries do not all expire together | Vattani, Chierichetti, Lowenstein, *Optimal Probabilistic Cache Stampede Prevention*, VLDB 2015 [4] | Not implemented. Single flight plus SWR is used instead; see [open problems](#6-open-problems) |
| **HTTP caching rules**: what may be stored, `Vary`, `private`, `no-store`, conditional and range requests | RFC 9111 [5], RFC 9110 [6] | Middleware and `coalescedFetch` cacheability and variant rules |
| **Distributed locking with expiry** on Redis (`SET NX PX`, release by owner) | Redis documentation on distributed locks [7] | `RedisDistributedCoalescer` lock, lease renewal |
| **Why lock expiry alone is not safe**: a paused holder can outlive its lease; use fencing tokens | Kleppmann, *How to do distributed locking*, 2016 [8] | Results are accepted by a monotonic arrival counter in Redis plus time, not by the lock alone; the limits are documented |
| **Circuit breaker**: stop calling a failing dependency, probe, then resume | Nygard, *Release It!* [9] | `circuitBreaker` option, single trial slot in half-open |
| **Exponential backoff with jitter** | AWS Architecture Blog, *Exponential Backoff And Jitter* [10] | `retry` option |
| **Batching within a tick** (many `load(id)` calls become one query) | Facebook's DataLoader [11] | `Batcher` |
| **Wait-for graphs** for deadlock detection | Coffman, Elphick, Shoshani, *System Deadlocks*, 1971 [12]; standard in database lock managers | Wait-cycle detection between keys, mutations and nested calls |
| **Async context propagation** | Node.js `AsyncLocalStorage` [13]; TC39 AsyncContext proposal [14] | Recognising re-entrant calls |
| **Forwarded-header and cache-key poisoning** | RFC 7239 [15]; web cache poisoning research by PortSwigger [16] | Routing headers (`Host`, `Forwarded`, `X-Forwarded-*`) are part of every server-side key |

Two findings from building this library that are not in the sources above:

- **Tracking what a handler reads.** HTTP's answer to variants is `Vary`, which
  depends on the handler declaring it. The Express middleware instead observes
  which request headers the handler actually reads and treats those as the
  response's `Vary`. This removes a whole class of "forgot to set Vary" leaks
  at the cost of a Proxy around `req.headers`.
- **State is part of identity.** Earlier middleware often resolves the caller
  into `req.user`, `req.session` or `res.locals`. Keying on headers alone
  misses that. The middleware hashes that state into the key.

## 4. What exists on the market

Tools that address the same problem, grouped by where they sit. The
descriptions are general; check each project's documentation for specifics.

### In-process libraries

| Tool | Ecosystem | What it does |
|---|---|---|
| `singleflight` [1] | Go | The reference implementation of single flight: one execution per key, callers share the result. No cache, no HTTP awareness. |
| DataLoader [11] | JavaScript | Batches and caches loads within one request. Aimed at GraphQL resolvers. |
| TanStack Query [17], SWR [18] | JavaScript (UI) | Deduplicate identical queries from UI components and revalidate stale data. Client-side. |
| Apollo Client [19] | JavaScript (GraphQL) | Deduplicates identical in-flight GraphQL queries. |
| `async-cache-dedupe` [20] | Node.js | Caches async lookups with deduplication, a stale window and optional Redis storage. |
| Caffeine [21] | Java | Loading cache where concurrent loads of one key are performed once. |
| Moka [22] | Rust | Concurrent cache whose loading API runs the initialiser once per key. |
| FusionCache [23] | .NET | Cache with stampede protection, fail-safe and an optional distributed level. |

### Proxies and CDNs

| Tool | What it does |
|---|---|
| NGINX `proxy_cache_lock` [24] | Lets one request populate a cache entry while others for the same entry wait. |
| Varnish [25] | Collapses concurrent requests for the same object onto one backend fetch; `grace` serves stale content meanwhile. |
| Fastly request collapsing [26] | The same idea at the CDN edge. |
| Cloudflare [27] | Has written about lock-free probabilistic caching for the same problem. |

### What these have in common, and where they differ

```mermaid
flowchart LR
    subgraph edge["Edge / proxy"]
        ng["NGINX, Varnish, CDNs"]
    end
    subgraph app["Inside the application"]
        sf["singleflight, Caffeine,<br/>Moka, async-cache-dedupe"]
        co["coalesce-async"]
    end
    subgraph ui["Client / UI"]
        tq["TanStack Query, SWR,<br/>Apollo, DataLoader"]
    end
    ui --> edge --> app --> db["Database / upstream"]
```

- **Proxies** see whole HTTP responses and know nothing about your code. They
  are the right place for public, cacheable content, and they rely on correct
  `Cache-Control` and `Vary` headers.
- **In-process libraries** see function calls. They can coalesce anything,
  but leave it to you to decide what makes two calls "the same" and who may
  share a result.
- **Client libraries** remove duplicate requests before they are sent, per
  user. They do not help when the duplicates come from different users.

These layers are complementary. A CDN in front does not remove the need for
coalescing behind it: cache misses, authenticated traffic and internal calls
still reach the application.

## 5. Where this library sits

coalesce-async is an in-process library for Node.js and other JavaScript
runtimes, with an optional Redis layer. Compared with a plain single-flight
function it adds, in one place:

| Concern | What the library does |
|---|---|
| Who may share | Identity, routing and variant headers in every HTTP key; request state and TLS identity in the Express middleware; personal responses never shared |
| What is the same request | Stable hashing of arguments; URL normalisation that never merges distinguishable URLs; unread request bodies never shared |
| Freshness | TTL + stale-while-revalidate; invalidation by key, tag and pattern; `mutate()` write barrier |
| Failure | Per-caller abort and fallback, retries with jitter, circuit breaker, overflow queue |
| Streams | One upstream stream shared by several subscribers, each from the first chunk |
| Several pods | Redis lock with lease renewal, results accepted only if they finished after the caller asked |
| Re-entrancy | Nested calls on the same key, and wait cycles across keys, are recognised instead of deadlocking |

It is not a replacement for a CDN or reverse proxy, and it does not implement
a full HTTP cache (no revalidation with the origin, no `Age` handling).

## 6. Open problems

Stated plainly, because they follow from the research above rather than from
missing effort.

- **Distributed freshness is bounded by Redis round-trips and clocks.** By
  default, a pod checks arrival order with a Redis counter and falls back
  to timestamps when sequence information is unavailable. A caller arriving
  near completion can cause a second execution. The [historical stress runs](../README.md#historical-measurements-on-node-26-and-linux-x64)
  recorded 0 to 4 extra executions per 500 rounds with ten coalescers in
  one Node process. Fencing in the sense of [8] would
  need the protected resource itself to check a token, which a generic
  coalescer cannot require.
- **Probabilistic early expiration [4] is not implemented.** SWR covers the
  common case (serve stale, refresh once). XFetch would additionally spread
  refreshes of many keys that expire together. It needs the recompute time per
  key, which the library does not track today.
- **Identity cannot be inferred completely.** State kept outside the request
  (a side table, a closure) or hidden inside a class is invisible. The
  `identity` option exists for that; nothing can make it automatic.
- **Deeply nested calls across several keys.** Wait cycles are detected and
  broken, but when many calls on two keys nest inside one another without
  being awaited, the order in which the library lets them proceed is not
  always the order a strict serial execution would give. A randomized test
  still flags about 6% of such generated scenarios; none of them hang, and
  top-level mutations of one key never overlap in it.
- **Runtimes without async context.** Without `AsyncLocalStorage` or
  `AsyncContext`, re-entrant calls made after an `await` are only recognised
  through the handle passed to the function.

The practical consequences and workarounds are in
[API.md](API.md#known-limits-and-how-to-handle-them).

## 7. References

References 1, 2, 4, 8, 20 and 26 were looked up while writing this document
(November 2026). The others are cited from general knowledge of the field:
verify titles and links before quoting them elsewhere.

1. Go Authors. `golang.org/x/sync/singleflight`, package documentation. https://pkg.go.dev/golang.org/x/sync/singleflight
2. R. Nishtala et al. *Scaling Memcache at Facebook.* NSDI 2013, pp. 385-398. https://www.usenix.org/conference/nsdi13/technical-sessions/presentation/nishtala
3. M. Nottingham. *RFC 5861: HTTP Cache-Control Extensions for Stale Content.* 2010. https://www.rfc-editor.org/rfc/rfc5861
4. A. Vattani, F. Chierichetti, K. Lowenstein. *Optimal Probabilistic Cache Stampede Prevention.* Proc. VLDB Endowment 8(8), pp. 886-897, 2015. DOI 10.14778/2757807.2757813
5. R. Fielding, M. Nottingham, J. Reschke. *RFC 9111: HTTP Caching.* 2022. https://www.rfc-editor.org/rfc/rfc9111
6. R. Fielding, M. Nottingham, J. Reschke. *RFC 9110: HTTP Semantics.* 2022. https://www.rfc-editor.org/rfc/rfc9110
7. Redis. *Distributed Locks with Redis.* https://redis.io/docs/latest/develop/clients/patterns/distributed-locks/
8. M. Kleppmann. *How to do distributed locking.* 2016. https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html
9. M. Nygard. *Release It! Design and Deploy Production-Ready Software.* Pragmatic Bookshelf, 2nd ed. 2018.
10. M. Brooker. *Exponential Backoff And Jitter.* AWS Architecture Blog, 2015.
11. GraphQL Foundation. *DataLoader.* https://github.com/graphql/dataloader
12. E. G. Coffman, M. Elphick, A. Shoshani. *System Deadlocks.* ACM Computing Surveys 3(2), 1971.
13. Node.js. *Asynchronous context tracking (`AsyncLocalStorage`).* https://nodejs.org/api/async_context.html
14. TC39. *AsyncContext proposal.* https://github.com/tc39/proposal-async-context
15. A. Petersson, M. Nilsson. *RFC 7239: Forwarded HTTP Extension.* 2014. https://www.rfc-editor.org/rfc/rfc7239
16. J. Kettle. *Practical Web Cache Poisoning.* PortSwigger Research, 2018.
17. TanStack Query. https://tanstack.com/query
18. Vercel. *SWR.* https://swr.vercel.app
19. Apollo Client. https://www.apollographql.com/docs/react
20. M. Collina. *async-cache-dedupe.* https://www.npmjs.com/package/async-cache-dedupe
21. B. Manes. *Caffeine.* https://github.com/ben-manes/caffeine
22. *Moka.* https://github.com/moka-rs/moka
23. *FusionCache.* https://github.com/ZiggyCreatures/FusionCache
24. NGINX. *`proxy_cache_lock`*, ngx_http_proxy_module. https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_cache_lock
25. Varnish Software. *Varnish Cache documentation* (request coalescing, grace mode). https://varnish-cache.org/docs/
26. Fastly. *Request collapsing.* https://www.fastly.com/documentation/guides/concepts/edge-state/cache/request-collapsing/
27. Cloudflare. *Sometimes I cache: implementing lock-free probabilistic caching.* https://blog.cloudflare.com/sometimes-i-cache/
