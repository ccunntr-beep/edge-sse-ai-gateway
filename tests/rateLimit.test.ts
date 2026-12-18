import { Hono } from "hono";
import { describe, expect, it } from "vitest";
import {
  createRateLimitMiddleware,
  InMemoryTokenBucketStore,
  KVRateLimitStore,
} from "../src/middleware/rateLimit.js";
import type {
  GatewayBindings,
  GatewayVariables,
  KVNamespaceLike,
} from "../src/types.js";

describe("Token-bucket rate limiter", () => {
  it("enforces burst capacity, returns standard headers, and refills over time", async () => {
    let currentTime = 1_700_000_000_000;
    const store = new InMemoryTokenBucketStore({ now: () => currentTime });

    const app = new Hono<{
      Bindings: GatewayBindings;
      Variables: GatewayVariables;
    }>();
    app.use(
      "/limited",
      createRateLimitMiddleware({
        store,
        resolveConfig: () => ({ limit: 2, windowMs: 10_000 }),
      }),
    );
    app.get("/limited", (c) => c.json({ ok: true }));

    const req = () =>
      app.request("/limited", {
        headers: { "CF-Connecting-IP": "203.0.113.10" },
      });

    // Request 1: allowed, 1 remaining
    const r1 = await req();
    expect(r1.status).toBe(200);
    expect(r1.headers.get("X-RateLimit-Limit")).toBe("2");
    expect(r1.headers.get("X-RateLimit-Remaining")).toBe("1");
    expect(r1.headers.get("Retry-After")).toBeNull();

    // Request 2: allowed, 0 remaining
    const r2 = await req();
    expect(r2.status).toBe(200);
    expect(r2.headers.get("X-RateLimit-Remaining")).toBe("0");

    // Request 3 immediately: rejected with 429 + Retry-After
    const r3 = await req();
    expect(r3.status).toBe(429);
    expect(r3.headers.get("X-RateLimit-Limit")).toBe("2");
    expect(r3.headers.get("X-RateLimit-Remaining")).toBe("0");
    expect(Number(r3.headers.get("Retry-After"))).toBeGreaterThanOrEqual(5);
    const body3 = (await r3.json()) as { error: { code: string } };
    expect(body3.error.code).toBe("rate_limit_exceeded");

    // Advance 5 seconds -> 1 token refilled (rate = 2 tokens / 10s = 1 token / 5s)
    currentTime += 5_000;
    const r4 = await req();
    expect(r4.status).toBe(200);
    expect(r4.headers.get("X-RateLimit-Remaining")).toBe("0");
  });

  it("isolates buckets per client key", async () => {
    const store = new InMemoryTokenBucketStore({ now: () => 1_000_000 });
    const firstClient = await store.consume("key:alpha", {
      limit: 1,
      windowMs: 60_000,
    });
    const firstClientBlocked = await store.consume("key:alpha", {
      limit: 1,
      windowMs: 60_000,
    });
    const secondClient = await store.consume("key:beta", {
      limit: 1,
      windowMs: 60_000,
    });

    expect(firstClient.allowed).toBe(true);
    expect(firstClientBlocked.allowed).toBe(false);
    expect(secondClient.allowed).toBe(true);
  });

  it("supports Cloudflare KV-compatible adapter with minimum 60s expirationTtl", async () => {
    const backing = new Map<string, string>();
    const ttls: number[] = [];

    const mockKv: KVNamespaceLike = {
      async get(key) {
        return backing.get(key) ?? null;
      },
      async put(key, value, options) {
        backing.set(key, value);
        if (options?.expirationTtl !== undefined) {
          ttls.push(options.expirationTtl);
        }
      },
    };

    let currentTime = 5_000_000;
    const kvStore = new KVRateLimitStore({
      kv: mockKv,
      now: () => currentTime,
    });

    const first = await kvStore.consume("ip:198.51.100.7", {
      limit: 1,
      windowMs: 10_000,
    });
    const second = await kvStore.consume("ip:198.51.100.7", {
      limit: 1,
      windowMs: 10_000,
    });

    expect(first.allowed).toBe(true);
    expect(second.allowed).toBe(false);
    expect(second.retryAfterSeconds).toBe(10);
    expect(ttls).toEqual([60, 60]);

    currentTime += 10_000;
    const third = await kvStore.consume("ip:198.51.100.7", {
      limit: 1,
      windowMs: 10_000,
    });
    expect(third.allowed).toBe(true);
  });
});
