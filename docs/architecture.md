# Hookforge architecture

```mermaid
flowchart TD
  Client --> API[HTTP API + RBAC + tenant rate limit]
  API --> Store[PostgreSQL or memory]
  Store --> Outbox[Transactional outbox]
  Outbox --> Pool[Bounded worker pool]
  Pool --> Breaker[Per-destination circuit breaker]
  Breaker --> Webhook[Signed HTTPS webhook]
  Webhook --> Result{Result}
  Result -->|2xx| Delivered
  Result -->|Failed| Retry[Scheduled retry]
  Retry --> Outbox
  Result -->|Attempts exhausted| Dead[Dead-letter queue]
  Dead -->|Admin replay| Outbox
```

The event, idempotency record and matching outbox entries share a PostgreSQL transaction. Workers claim jobs with row locks and a one-minute lease; completion checks the lease and attempt to reject stale workers. Retrying or replaying retains the delivery ID so receivers can deduplicate.

Tenant identity and role come from configured credentials. Subscription matching is exact; existing destinations receive all event types. The signing key is derived per destination. Outbound requests require public HTTPS on port 443 with validated DNS addresses, no redirects and no proxies.

The process-local limiter and circuit breaker are lightweight controls; their state is independent per replica. PostgreSQL persists delivery state across restarts. In-memory mode loses state on process exit. Delivery uses at-least-once semantics and does not guarantee event ordering.

## Benchmark

The in-memory outbox benchmark measures event creation with one matching destination and bounded memory. A local Go 1.27.5 Windows/amd64 run on an Intel Core i7-12700KF measured 363.5 ns/op, 240 B/op and 3 allocs/op. This is an isolated microbenchmark, not HTTP or PostgreSQL throughput.
