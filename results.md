# REST vs gRPC vs Event-Driven — final benchmark results (median of 3 passes)

Localhost, structured order payload. Methodology + guardrails in `bench.js`.

## Environment
- CPU: Intel Core Ultra 9 275HX (24 cores) · RAM: 31.4 GB · Node: v26.12.1
- @grpc/grpc-js 1.14.7 · protobufjs 7.6.6 · ioredis 6.1.0
- Redis: v7.4.11, appendonly=no (in-memory; RDB snapshot async, no per-message fsync)
- Concurrency: 100 clients · Warmup: 1000/pass · Iterations: 5000/pass · 3 passes, median reported
- REST: native node:http, HTTP/1.1 keep-alive pool (maxSockets=100) + TCP_NODELAY, gzip OFF
- gRPC: grpc-js, HTTP/2, 1 connection with 100 multiplexed streams
- Sanity check passed: REST server serves exactly the computed wire size for each payload shape.

## Sync request/response

| Payload | Wire (JSON → protobuf) | REST p50/p95/p99 | gRPC p50/p95/p99 | REST throughput | gRPC throughput |
|---|---|---|---|---|---|
| small (structured, 552 B JSON) | 552 → 213 B (−61.4%) | 11.93 / 15.44 / 17.67 ms | 16.10 / 23.62 / 32.71 ms | 9,605 req/s | 6,375 req/s |
| text-8kb (one 7.5 KB notes field) | 8,044 → 7,706 B (−4.2%) | 16.09 / 18.32 / 19.18 ms | 26.12 / 33.04 / 38.67 ms | 6,683 req/s | 3,891 req/s |
| structured-8kb (60 items) | 4,476 → 1,686 B (−62.3%) | 15.34 / 18.79 / 21.46 ms | 27.04 / 33.21 / 42.72 ms | 7,246 req/s | 3,871 req/s |

## Event-driven (Redis Streams, JSON payload, concurrent producer)

| Payload | publish-to-ack p50/p95/p99 | end-to-end consumer p50/p95/p99 | throughput |
|---|---|---|---|
| small | 1.35 / 9.87 / 148.32 ms | 3.0 / 18.0 / 150.0 ms | 18,943 msg/s |
| text-8kb | 7.49 / 50.05 / 133.21 ms | 17.0 / 65.0 / 161.0 ms | 6,200 msg/s |

## Robust findings
1. **Wire size:** protobuf is ~61–62% smaller on structured multi-field payloads, but only ~4% on a payload dominated by one large string. Protobuf's size advantage depends on payload shape.
2. **Latency:** REST (native node:http + V8-native JSON.stringify) is consistently ~25–40% faster than gRPC (grpc-js, pure-JS protobuf) for unary calls in Node, at every payload size. "gRPC is 5–10× faster" does not hold in Node/localhost unary calls.
3. **Event-driven:** publish-to-ack is the fastest (1.35 ms small) because the broker acks from memory, but end-to-end consumer latency is higher (3–17 ms) — the trade-off is decoupling, not raw speed.

## Caveats (stated in the article)
- grpc-js is pure JavaScript; V8's JSON.stringify is native. A native gRPC (Go/C++) would be faster — this is Node-specific, not a universal "REST > gRPC" law.
- Localhost + one HTTP/2 connection vs a 100-socket keep-alive pool; HTTP/2 multiplexing's real edge shows under many connections or WAN latency.
- p99 outliers are GC/event-loop jitter; p50/p95 are the stable signals.
