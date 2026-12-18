import { describe, expect, it } from "vitest";
import { createGatewayApp } from "../src/app.js";
import {
  SIGNATURE_HEADER,
  signWebhookPayload,
  TIMESTAMP_HEADER,
} from "../src/middleware/hmac.js";
import {
  createMockProvider,
  FailoverRouter,
} from "../src/providers/circuitBreaker.js";
import { parseSseStream, type ParsedSseEvent } from "../src/streaming/sse.js";

async function readEvents(response: Response): Promise<ParsedSseEvent[]> {
  expect(response.body).not.toBeNull();
  const events: ParsedSseEvent[] = [];
  for await (const msg of parseSseStream(response.body!)) {
    if (msg.type === "event") {
      events.push(msg);
    }
  }
  return events;
}

describe("Edge SSE AI Gateway integration", () => {
  it("exposes GET /health with live circuit states", async () => {
    const app = createGatewayApp();
    const res = await app.request("/health");
    expect(res.status).toBe(200);
    expect(res.headers.get("X-Request-Id")).toBeTruthy();

    const body = (await res.json()) as {
      status: string;
      service: string;
      circuits: Record<string, { state: string }>;
    };
    expect(body.status).toBe("ok");
    expect(body.service).toBe("edge-sse-ai-gateway");
    expect(body.circuits.primary?.state).toBe("CLOSED");
    expect(body.circuits.secondary?.state).toBe("CLOSED");
  });

  it("streams SSE chat deltas with telemetry and rate-limit headers", async () => {
    const app = createGatewayApp({
      heartbeatIntervalMs: 0,
      rateLimitConfig: { limit: 10, windowMs: 60_000 },
    });

    const res = await app.request("/v1/chat/stream", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-API-Key": "client-1",
      },
      body: JSON.stringify({
        messages: [{ role: "user", content: "Hello edge gateway" }],
      }),
    });

    expect(res.status).toBe(200);
    expect(res.headers.get("Content-Type")).toContain("text/event-stream");
    expect(res.headers.get("X-Gateway-Provider")).toBe("primary");
    expect(res.headers.get("X-Gateway-Fallback")).toBe("false");
    expect(res.headers.get("X-Gateway-Latency-Ms")).toBeTruthy();
    expect(res.headers.get("X-Gateway-Est-Cost-Usd")).toMatch(/^\d+\.\d{6}$/);
    expect(res.headers.get("X-RateLimit-Limit")).toBe("10");
    expect(res.headers.get("X-RateLimit-Remaining")).toBe("9");

    const events = await readEvents(res);
    const eventNames = events.map((e) => e.event);
    expect(eventNames[0]).toBe("meta");
    expect(eventNames.filter((n) => n === "delta").length).toBeGreaterThan(0);
    expect(eventNames[eventNames.length - 2]).toBe("usage");
    expect(eventNames[eventNames.length - 1]).toBe("done");

    const assembledText = events
      .filter((e) => e.event === "delta")
      .map((e) => (e.data as { content: string }).content)
      .join("");
    expect(assembledText).toContain("[primary]");
    expect(assembledText).toContain("Hello edge gateway");
  });

  it("automatically fails over to secondary provider and updates circuit telemetry", async () => {
    const router = new FailoverRouter({
      providers: [
        createMockProvider({
          name: "primary",
          model: "gpt-4o-mini",
          shouldFail: () => true,
        }),
        createMockProvider({
          name: "secondary",
          model: "claude-3-5-haiku-latest",
          responseTokens: () => ["Recovered ", "via secondary"],
        }),
      ],
      circuitConfig: { failureThreshold: 1, recoveryTimeoutMs: 30_000 },
    });

    const app = createGatewayApp({ router, heartbeatIntervalMs: 0 });
    const res = await app.request("/v1/chat/stream", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        messages: [{ role: "user", content: "Trigger failover" }],
      }),
    });

    expect(res.status).toBe(200);
    expect(res.headers.get("X-Gateway-Provider")).toBe("secondary");
    expect(res.headers.get("X-Gateway-Model")).toBe("claude-3-5-haiku-latest");
    expect(res.headers.get("X-Gateway-Fallback")).toBe("true");
    expect(res.headers.get("X-Gateway-Circuit-State")).toBe(
      "primary:OPEN,secondary:CLOSED",
    );

    const events = await readEvents(res);
    const meta = events.find((e) => e.event === "meta")?.data as {
      provider: string;
      fallback: boolean;
    };
    expect(meta.provider).toBe("secondary");
    expect(meta.fallback).toBe(true);

    const text = events
      .filter((e) => e.event === "delta")
      .map((e) => (e.data as { content: string }).content)
      .join("");
    expect(text).toBe("Recovered via secondary");
  });

  it("returns 429 with Retry-After when stream endpoint exceeds rate limit", async () => {
    const app = createGatewayApp({
      heartbeatIntervalMs: 0,
      rateLimitConfig: { limit: 1, windowMs: 30_000 },
    });

    const makeCall = () =>
      app.request("/v1/chat/stream", {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "CF-Connecting-IP": "192.0.2.44",
        },
        body: JSON.stringify({
          messages: [{ role: "user", content: "Burst test" }],
        }),
      });

    const first = await makeCall();
    expect(first.status).toBe(200);
    await readEvents(first);

    const second = await makeCall();
    expect(second.status).toBe(429);
    expect(second.headers.get("X-RateLimit-Remaining")).toBe("0");
    expect(Number(second.headers.get("Retry-After"))).toBeGreaterThanOrEqual(1);
  });

  it("validates request bodies and rejects malformed chat/webhook requests", async () => {
    const nowSec = 1_750_000_500;
    const secret = "whsec_integration_key";
    const app = createGatewayApp({
      now: () => nowSec * 1000,
      hmacOptions: { secret },
    });

    const badChat = await app.request("/v1/chat/stream", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ messages: [] }),
    });
    expect(badChat.status).toBe(400);

    const badWebhookPayload = JSON.stringify({ missingFields: true });
    const signed = await signWebhookPayload(secret, badWebhookPayload, nowSec);
    const badWebhook = await app.request("/v1/webhooks/ingest", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        [TIMESTAMP_HEADER]: signed.timestamp,
        [SIGNATURE_HEADER]: signed.signature,
      },
      body: badWebhookPayload,
    });
    expect(badWebhook.status).toBe(400);
  });
});
