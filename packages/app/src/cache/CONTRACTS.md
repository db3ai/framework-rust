# Reviewed TypeScript contract

Reviewed `Cache.ts`, `contracts/{CacheRepository,CacheOptions,CacheDriver}.ts`, `drivers/{CacheManagerDriver,createCacheDriver}.ts`, the README and service tests in the TypeScript package.

`Cache` exposes `get`, `set`, `get_or_set`, `forget`, `clear` and `close` over an explicitly supplied `CacheDriver`. A missing entry differs from stored JSON null, false, zero or empty text. Values are detached JSON data. Durations use Rust `Duration`. An explicit zero TTL disables expiry. Use `get_or_set_with_policy` and `ValueCacheOptions` to derive TTL from the factory result and the refresh threshold from the current hit.

Keys trim ECMAScript whitespace, including U+FEFF. U+0085 stays significant.
Keys must be nonempty and have no framework length limit. To inspect or retire
an earlier Redis entry with a literal U+FEFF edge, pass its exact stored logical
spelling from trusted metadata to `get_stored` or `forget_stored`.
[Portable key cases](../../../../contracts/README.md#use-portable-cache-keys)

One process-local factory is shared per key and cache instance. Its failure is shared with existing waiters, then subsequent lookups can retry. A caller cancelling its wait does not cancel the owned factory. Near-expiry hits return their existing value while one bounded background refresh runs. This mechanism is not a distributed lock.

The default publication policy fences older local factories after invalidation, replacement or clearing. Independent keys retain concurrent driver writes. Select `with_in_flight_writes()` at construction to match the TypeScript policy. Already accepted factories may refill a key, and a miss can start while a refresh is still pending. `forget` returns `true` for an accepted invalidation, including an absent key or a bypassed Redis failure.

Admission is limited to 1,024 flights and 64 running factories. Shutdown is shared and bounded, excludes publication, and survives cancellation of its first waiter. Dropping the last public cache handle cancels owned factories.
[Portable invalidation cases](../../../../contracts/README.md#invalidate-a-cache-key)

`MemoryDriver` implements bounded LRU storage with monotonic expiry. `RedisDriver` uses Redis/Valkey JSON values and atomic value/TTL reads. Its namespace is mandatory; application keys are hex encoded. `clear` scans bounded batches and only unlinks exact owned encoded keys, preserving nested or overlapping namespaces. It never calls `FLUSHDB`.

`Cache::configured` resolves one name in `CacheConfig` and opens only that
store. Store names, Redis URLs and namespaces trim ECMAScript whitespace.
Omitted configuration selects bounded memory. Explicit memory
definitions accept capacity and default TTL. Redis definitions use the
`redis-cache` feature and accept connection timeout and clear batch size.
Give the opened cache to `App::provide` during bootstrap to share its lifetime.
Memory and disposable Redis tests verify larger JSON writes and factory results.

Select a named memory store with `Cache::configured_with_shared_values` to
retain `SharedValue` handles through `get_shared`, `set_shared` and
`get_or_set_shared`. Snapshot operations return detached values. Eviction and
replacement remove the key's relationship to earlier handles.
[Portable ownership cases](../../../../contracts/README.md#share-memory-cache-values)

Use `Cache::configured_with_redis_policy(config, policy)` to connect on demand
and select which unavailable writes or key deletions return errors. Reads
miss during Redis failures and scope clears are best effort. Validation and
factory failures still surface. The default `RedisFailurePolicy` bypasses
both connection and command failures.
[Portable policies](../../../../contracts/README.md#redis-cache-failure-policies)
