# edge-sse-ai-gateway

A lightweight, production-minded Edge AI API Gateway built on **Cloudflare Workers**, **Hono**, and **TypeScript**. Designed for low-latency Server-Sent Events (SSE) token streaming, abuse protection, cryptographic webhook verification, and resilient multi-provider failover using 100% Web Standard APIs.

## Architecture

```mermaid
flowchart LR
    Client["Client / Webhook Sender"] -->|"HTTPS"| Edge["Cloudflare Workers + Hono"]

    subgraph Gateway["Edge SSE AI Gateway"]
        ReqID["Request ID & Structured Logs"]
        RL["Token-Bucket Rate Limiter<br/>(In-Memory / Cloudflare KV)"]
        HMAC["Web Crypto HMAC-SHA256<br/>(±5m Replay Protection)"]
        Router["Failover Router +<br/>Circuit Breakers (CLOSED / OPEN / HALF_OPEN)"]
        SSE["Web Streams SSE Encoder<br/>(Heartbeats + Error Framing)"]
    end

    Edge --> ReqID
    ReqID -->|"GET /health"| Health["Circuit Health Snapshot"]
    ReqID -->|"POST /v1/chat/stream"| RL --> Router --> SSE -->|"text/event-stream"| Client
    ReqID -->|"POST /v1/webhooks/ingest"| HMAC --> Ingest["202 Accepted Event Handler"]

    Router -->|"Primary"| Primary["Primary LLM Provider"]
    Router -.->|"Automatic Failover"| Secondary["Secondary LLM Provider"]
```

## Key Capabilities

- **Real-Time Web Streams SSE (`src/streaming/sse.ts`)**: Zero-dependency `ReadableStream<Uint8Array>` encoder and incremental chunk-boundary-safe parser with structured `meta`, `delta`, `usage`, `error`, and `done` frames, configurable `: keep-alive` heartbeats, and graceful mid-stream error framing.
- **Token-Bucket Rate Limiting (`src/middleware/rateLimit.ts`)**: Continuous-refill token-bucket algorithm with an injectable `RateLimitStore` interface, shipping with both an `InMemoryTokenBucketStore` (local/isolate burst control) and a `KVRateLimitStore` adapter for Cloudflare KV (enforcing KV's 60-second minimum `expirationTtl`).
- **Constant-Time HMAC-SHA256 Webhooks (`src/middleware/hmac.ts`)**: Pure Web Crypto (`crypto.subtle`) signature generation and constant-time digest verification over `${unixTimestamp}.${rawBody}` with a strict ±5-minute replay window.
- **Provider Circuit Breaker & Failover (`src/providers/circuitBreaker.ts`)**: Independent three-state (`CLOSED` / `OPEN` / `HALF_OPEN`) circuit breakers per upstream provider with automatic primary-to-secondary failover, short-circuit protection when open, and latency/token-cost telemetry headers. Includes both a deterministic mock adapter for local/CI verification and an OpenAI-compatible SSE upstream adapter.

## Local Development & Testing

Requires **Node.js 22+** and **npm**.

```bash
# Install dependencies
npm install

# Run strict TypeScript typechecking
npm run typecheck

# Run the Vitest unit & integration suite
npm test

# Start local Cloudflare Worker dev server (defaults to deterministic mock mode)
npm run dev
```

### Quick Local Smoke Tests

```bash
# 1. Health check & live circuit breaker snapshots
curl -s http://localhost:8787/health | jq

# 2. Stream SSE chat completion (normal primary route)
curl -N -i -X POST http://localhost:8787/v1/chat/stream \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-client" \
  -d '{"messages":[{"role":"user","content":"Summarize edge streaming reliability."}]}'

# 3. Simulate primary failure in mock mode to observe automatic secondary failover
curl -N -i -X POST http://localhost:8787/v1/chat/stream \
  -H "Content-Type: application/json" \
  -H "X-Simulate-Primary-Failure: true" \
  -d '{"messages":[{"role":"user","content":"Test circuit-breaker failover."}]}'
```

## Security & Telemetry Headers

| Header | Direction | Description |
| --- | --- | --- |
| `X-Gateway-Timestamp` | Request (`webhooks`) | Unix epoch timestamp (seconds) used in canonical HMAC payload `${timestamp}.${rawBody}`. Rejected if outside ±300s of gateway time. |
| `X-Gateway-Signature` | Request (`webhooks`) | Versioned HMAC-SHA256 hex digest formatted as `v1=<64-hex-chars>`, verified in constant time. |
| `X-API-Key` | Request (`chat/stream`) | Optional client identifier used for rate-limit bucketing (falls back to `CF-Connecting-IP` / `X-Forwarded-For`). |
| `X-Request-Id` | Request / Response | End-to-end correlation ID (propagated from client header or generated via `crypto.randomUUID()`). |
| `X-RateLimit-Limit` | Response | Maximum burst capacity configured for the client's token bucket. |
| `X-RateLimit-Remaining` | Response | Whole tokens remaining in the client's bucket after the current request. |
| `X-RateLimit-Reset` | Response | Unix epoch timestamp (seconds) when the bucket will fully replenish. |
| `Retry-After` | Response (`429`) | Minimum seconds to wait before the next token becomes available. |
| `X-Gateway-Provider` | Response (`chat/stream`) | Upstream provider that served the stream (`primary` or `secondary`). |
| `X-Gateway-Model` | Response (`chat/stream`) | Resolved model identifier served for the request. |
| `X-Gateway-Fallback` | Response (`chat/stream`) | `"true"` when served by a backup provider after failover, otherwise `"false"`. |
| `X-Gateway-Circuit-State` | Response (`chat/stream`) | Comma-separated snapshot of breaker states (e.g., `primary:OPEN,secondary:CLOSED`). |
| `X-Gateway-Latency-Ms` | Response (`chat/stream`) | Upstream stream setup latency in milliseconds. |
| `X-Gateway-Est-Cost-Usd` | Response (`chat/stream`) | Baseline estimated USD request cost (exact final cost is emitted in the SSE `usage` frame). |

## SSE Frame Contract

Each `POST /v1/chat/stream` response emits structured JSON events:

- `event: meta` — routing metadata (`requestId`, `provider`, `model`, `fallback`, `circuitState`)
- `event: delta` — incremental token chunk (`index`, `content`, `finishReason`) with event `id`
- `event: usage` — token & cost telemetry (`promptTokens`, `completionTokens`, `totalTokens`, `estimatedCostUsd`, `latencyMs`)
- `event: error` — structured error frame emitted if an upstream stream fails mid-flight (`code`, `message`, `retryable`)
- `event: done` — terminal stream frame (`status`: `"completed"` or `"failed"`)
- `: keep-alive` — periodic SSE comment heartbeats to keep proxies and edge connections alive

## Cloudflare Workers Deployment

1. **Authenticate Wrangler**

   ```bash
   npx wrangler login
   ```

2. **Configure secrets** (never commit secrets into `wrangler.toml`)

   ```bash
   npx wrangler secret put WEBHOOK_SIGNING_SECRET
   npx wrangler secret put PRIMARY_API_KEY
   npx wrangler secret put PRIMARY_PROVIDER_URL
   npx wrangler secret put SECONDARY_API_KEY
   npx wrangler secret put SECONDARY_PROVIDER_URL
   ```

3. **Switch to live upstream mode & optional Cloudflare KV rate limiting**

   In [`wrangler.toml`](./wrangler.toml):
   - Set `GATEWAY_MODE = "live"` under `[vars]`.
   - Create a KV namespace (`npx wrangler kv namespace create RATE_LIMIT_KV`) and uncomment the `[[kv_namespaces]]` block with the returned namespace ID.

4. **Deploy to Cloudflare's global edge**

   ```bash
   npm run deploy
   ```

Workers Logs and Traces are pre-enabled under `[observability]` in [`wrangler.toml`](./wrangler.toml) for production visibility.

## Project Structure

```text
edge-sse-ai-gateway/
├── .github/workflows/ci.yml        # GitHub Actions CI (Node 22 typecheck + tests)
├── src/
│   ├── app.ts                      # Hono application factory & route handlers
│   ├── index.ts                    # Cloudflare Worker entrypoint
│   ├── types.ts                    # Bindings & request/response contracts
│   ├── middleware/
│   │   ├── hmac.ts                 # Constant-time Web Crypto HMAC-SHA256 verifier
│   │   └── rateLimit.ts            # Token-bucket limiter (In-Memory + KV adapter)
│   ├── providers/
│   │   └── circuitBreaker.ts       # Circuit breaker, failover router & adapters
│   └── streaming/
│       └── sse.ts                  # Web Streams SSE encoder, heartbeats & parser
├── tests/
│   ├── circuitBreaker.test.ts
│   ├── gateway.integration.test.ts
│   ├── hmac.test.ts
│   ├── rateLimit.test.ts
│   └── sse.test.ts
├── wrangler.toml
├── package.json
├── tsconfig.json
└── vitest.config.ts
```

## License

[MIT](./LICENSE) © 2026 Yong Niu
