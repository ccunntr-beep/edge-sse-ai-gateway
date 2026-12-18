import { describe, expect, it } from "vitest";
import {
  constantTimeEqual,
  SIGNATURE_HEADER,
  signWebhookPayload,
  TIMESTAMP_HEADER,
  verifyWebhookSignature,
} from "../src/middleware/hmac.js";
import { createGatewayApp } from "../src/app.js";

describe("HMAC-SHA256 webhook authentication", () => {
  const secret = "whsec_test_super_secret_signing_key_2026";
  const nowSeconds = 1_750_000_000;
  const payload = JSON.stringify({
    eventId: "evt_01JTEST",
    type: "usage.reported",
    data: { tokens: 512 },
  });

  it("signs and verifies a valid payload within the replay window", async () => {
    const signed = await signWebhookPayload(secret, payload, nowSeconds);
    const result = await verifyWebhookSignature({
      secret,
      payload,
      timestampHeader: signed.timestamp,
      signatureHeader: signed.signature,
      nowSeconds: nowSeconds + 120, // +2 minutes (within ±5m)
    });

    expect(result).toEqual({ valid: true, timestamp: nowSeconds });
  });

  it("rejects tampered payloads and wrong secrets", async () => {
    const signed = await signWebhookPayload(secret, payload, nowSeconds);

    const tampered = await verifyWebhookSignature({
      secret,
      payload: payload.replace("512", "999"),
      timestampHeader: signed.timestamp,
      signatureHeader: signed.signature,
      nowSeconds,
    });
    expect(tampered).toMatchObject({
      valid: false,
      reason: "signature_mismatch",
    });

    const wrongSecret = await verifyWebhookSignature({
      secret: "whsec_wrong_secret",
      payload,
      timestampHeader: signed.timestamp,
      signatureHeader: signed.signature,
      nowSeconds,
    });
    expect(wrongSecret).toMatchObject({
      valid: false,
      reason: "signature_mismatch",
    });
  });

  it("rejects expired replays (> 5 minutes old) and far-future timestamps", async () => {
    const expiredTs = nowSeconds - 301;
    const expiredSigned = await signWebhookPayload(secret, payload, expiredTs);
    const expiredResult = await verifyWebhookSignature({
      secret,
      payload,
      timestampHeader: expiredSigned.timestamp,
      signatureHeader: expiredSigned.signature,
      nowSeconds,
    });
    expect(expiredResult).toMatchObject({
      valid: false,
      reason: "timestamp_out_of_window",
    });

    const futureTs = nowSeconds + 301;
    const futureSigned = await signWebhookPayload(secret, payload, futureTs);
    const futureResult = await verifyWebhookSignature({
      secret,
      payload,
      timestampHeader: futureSigned.timestamp,
      signatureHeader: futureSigned.signature,
      nowSeconds,
    });
    expect(futureResult).toMatchObject({
      valid: false,
      reason: "timestamp_out_of_window",
    });
  });

  it("rejects missing headers, malformed timestamps, and malformed signature formats", async () => {
    expect(
      await verifyWebhookSignature({
        secret,
        payload,
        timestampHeader: undefined,
        signatureHeader: undefined,
        nowSeconds,
      }),
    ).toMatchObject({ valid: false, reason: "missing_headers" });

    expect(
      await verifyWebhookSignature({
        secret,
        payload,
        timestampHeader: "not-a-timestamp",
        signatureHeader: "v1=abcd",
        nowSeconds,
      }),
    ).toMatchObject({ valid: false, reason: "invalid_timestamp" });

    expect(
      await verifyWebhookSignature({
        secret,
        payload,
        timestampHeader: String(nowSeconds),
        signatureHeader: "sha256=deadbeef",
        nowSeconds,
      }),
    ).toMatchObject({ valid: false, reason: "invalid_signature_format" });
  });

  it("performs constant-time equality checks accurately", () => {
    const a = new Uint8Array([1, 2, 3, 4]);
    const b = new Uint8Array([1, 2, 3, 4]);
    const c = new Uint8Array([1, 2, 3, 5]);
    const d = new Uint8Array([1, 2, 3]);

    expect(constantTimeEqual(a, b)).toBe(true);
    expect(constantTimeEqual(a, c)).toBe(false);
    expect(constantTimeEqual(a, d)).toBe(false);
  });

  it("enforces HMAC verification on POST /v1/webhooks/ingest", async () => {
    const app = createGatewayApp({
      now: () => nowSeconds * 1000,
      hmacOptions: { secret },
    });

    const signed = await signWebhookPayload(secret, payload, nowSeconds);
    const okRes = await app.request("/v1/webhooks/ingest", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        [TIMESTAMP_HEADER]: signed.timestamp,
        [SIGNATURE_HEADER]: signed.signature,
      },
      body: payload,
    });

    expect(okRes.status).toBe(202);
    const okJson = (await okRes.json()) as {
      accepted: boolean;
      eventId: string;
      type: string;
    };
    expect(okJson.accepted).toBe(true);
    expect(okJson.eventId).toBe("evt_01JTEST");
    expect(okJson.type).toBe("usage.reported");

    const badRes = await app.request("/v1/webhooks/ingest", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        [TIMESTAMP_HEADER]: signed.timestamp,
        [SIGNATURE_HEADER]: "v1=" + "0".repeat(64),
      },
      body: payload,
    });
    expect(badRes.status).toBe(401);
  });
});
