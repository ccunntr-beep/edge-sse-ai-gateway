import type { Context, MiddlewareHandler } from "hono";
import type { GatewayBindings, GatewayVariables } from "../types.js";

export const TIMESTAMP_HEADER = "X-Gateway-Timestamp";
export const SIGNATURE_HEADER = "X-Gateway-Signature";
export const SIGNATURE_VERSION = "v1";
export const DEFAULT_REPLAY_WINDOW_SECONDS = 300; // ±5 minutes

const encoder = new TextEncoder();

export type HmacFailureReason =
  | "missing_secret"
  | "missing_headers"
  | "invalid_timestamp"
  | "timestamp_out_of_window"
  | "invalid_signature_format"
  | "signature_mismatch";

export interface HmacVerificationResult {
  valid: boolean;
  reason?: HmacFailureReason;
  timestamp?: number;
}

export interface SignedWebhookHeaders {
  timestamp: string;
  signature: string;
}

function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (let i = 0; i < bytes.length; i++) {
    out += bytes[i]!.toString(16).padStart(2, "0");
  }
  return out;
}

function hexToBytes(hex: string): Uint8Array | null {
  if (hex.length === 0 || hex.length % 2 !== 0 || !/^[0-9a-fA-F]+$/.test(hex)) {
    return null;
  }
  const bytes = new Uint8Array(hex.length / 2);
  for (let i = 0; i < bytes.length; i++) {
    bytes[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return bytes;
}

/**
 * Constant-time byte array equality check.
 * Always iterates over the full length of the expected digest to avoid timing side channels.
 */
export function constantTimeEqual(a: Uint8Array, b: Uint8Array): boolean {
  let diff = a.length ^ b.length;
  const len = Math.max(a.length, b.length);
  for (let i = 0; i < len; i++) {
    const byteA = i < a.length ? a[i]! : 0;
    const byteB = i < b.length ? b[i]! : 0;
    diff |= byteA ^ byteB;
  }
  return diff === 0;
}

async function importHmacKey(secret: string): Promise<CryptoKey> {
  return crypto.subtle.importKey(
    "raw",
    encoder.encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
}

async function computeHmacSha256(
  secret: string,
  timestamp: number,
  payload: string | Uint8Array,
): Promise<Uint8Array> {
  const key = await importHmacKey(secret);
  const prefixBytes = encoder.encode(`${timestamp}.`);
  const payloadBytes =
    typeof payload === "string" ? encoder.encode(payload) : payload;

  const message = new Uint8Array(prefixBytes.length + payloadBytes.length);
  message.set(prefixBytes, 0);
  message.set(payloadBytes, prefixBytes.length);

  const signatureBuffer = await crypto.subtle.sign("HMAC", key, message);
  return new Uint8Array(signatureBuffer);
}

/**
 * Generates `X-Gateway-Timestamp` and `X-Gateway-Signature` headers using Web Crypto HMAC-SHA256.
 * Canonical signed payload: `${unixTimestampSeconds}.${rawBody}`.
 */
export async function signWebhookPayload(
  secret: string,
  payload: string | Uint8Array,
  timestampSeconds: number = Math.floor(Date.now() / 1000),
): Promise<SignedWebhookHeaders> {
  if (!secret) {
    throw new Error("HMAC signing secret must be non-empty.");
  }
  const digest = await computeHmacSha256(secret, timestampSeconds, payload);
  return {
    timestamp: String(timestampSeconds),
    signature: `${SIGNATURE_VERSION}=${bytesToHex(digest)}`,
  };
}

export interface VerifyWebhookInput {
  secret: string | undefined;
  payload: string | Uint8Array;
  timestampHeader: string | undefined;
  signatureHeader: string | undefined;
  nowSeconds?: number;
  toleranceSeconds?: number;
}

/**
 * Verifies a webhook HMAC-SHA256 signature in constant time and enforces a ±5-minute replay window.
 */
export async function verifyWebhookSignature(
  input: VerifyWebhookInput,
): Promise<HmacVerificationResult> {
  if (!input.secret) {
    return { valid: false, reason: "missing_secret" };
  }

  const rawTs = input.timestampHeader?.trim();
  const rawSig = input.signatureHeader?.trim();
  if (!rawTs || !rawSig) {
    return { valid: false, reason: "missing_headers" };
  }

  if (!/^\d+$/.test(rawTs)) {
    return { valid: false, reason: "invalid_timestamp" };
  }

  const timestamp = Number.parseInt(rawTs, 10);
  if (!Number.isSafeInteger(timestamp)) {
    return { valid: false, reason: "invalid_timestamp" };
  }

  const nowSeconds = input.nowSeconds ?? Math.floor(Date.now() / 1000);
  const toleranceSeconds =
    input.toleranceSeconds ?? DEFAULT_REPLAY_WINDOW_SECONDS;

  if (Math.abs(nowSeconds - timestamp) > toleranceSeconds) {
    return { valid: false, reason: "timestamp_out_of_window", timestamp };
  }

  const prefix = `${SIGNATURE_VERSION}=`;
  if (!rawSig.startsWith(prefix)) {
    return { valid: false, reason: "invalid_signature_format", timestamp };
  }

  const providedBytes = hexToBytes(rawSig.slice(prefix.length));
  if (!providedBytes || providedBytes.length !== 32) {
    return { valid: false, reason: "invalid_signature_format", timestamp };
  }

  const expectedBytes = await computeHmacSha256(
    input.secret,
    timestamp,
    input.payload,
  );

  if (!constantTimeEqual(providedBytes, expectedBytes)) {
    return { valid: false, reason: "signature_mismatch", timestamp };
  }

  return { valid: true, timestamp };
}

export interface HmacMiddlewareOptions {
  secret?: string;
  resolveSecret?: (
    c: Context<{ Bindings: GatewayBindings; Variables: GatewayVariables }>,
  ) => string | undefined;
  toleranceSeconds?: number;
  nowSeconds?: () => number;
}

export function createHmacMiddleware(
  options: HmacMiddlewareOptions = {},
): MiddlewareHandler<{ Bindings: GatewayBindings; Variables: GatewayVariables }> {
  const resolveSecret =
    options.resolveSecret ??
    ((c) => options.secret ?? c.env?.WEBHOOK_SIGNING_SECRET);
  const toleranceSeconds =
    options.toleranceSeconds ?? DEFAULT_REPLAY_WINDOW_SECONDS;
  const nowSeconds = options.nowSeconds ?? (() => Math.floor(Date.now() / 1000));

  return async (c, next) => {
    const secret = resolveSecret(c);
    if (!secret) {
      return c.json(
        {
          error: {
            code: "webhook_secret_not_configured",
            message: "Webhook signing secret is not configured on this gateway.",
          },
        },
        503,
      );
    }

    const rawBody = await c.req.text();
    const verification = await verifyWebhookSignature({
      secret,
      payload: rawBody,
      timestampHeader: c.req.header(TIMESTAMP_HEADER),
      signatureHeader: c.req.header(SIGNATURE_HEADER),
      nowSeconds: nowSeconds(),
      toleranceSeconds,
    });

    if (!verification.valid) {
      return c.json(
        {
          error: {
            code: verification.reason ?? "invalid_signature",
            message: "Webhook HMAC signature verification failed.",
          },
        },
        401,
      );
    }

    c.set("verifiedRawBody", rawBody);
    c.set("verifiedWebhookTimestamp", verification.timestamp);
    await next();
  };
}
