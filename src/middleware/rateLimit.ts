import type { Context, MiddlewareHandler } from "hono";
import type { GatewayBindings, GatewayVariables, KVNamespaceLike } from "../types.js";

export interface RateLimitConfig {
  /** Maximum burst capacity (tokens) in a single window. */
  limit: number;
  /** Time window in milliseconds to refill `limit` tokens. */
  windowMs: number;
}

export interface RateLimitResult {
  allowed: boolean;
  limit: number;
  remaining: number;
  resetAtMs: number;
  retryAfterSeconds: number;
}

export interface RateLimitStore {
  consume(key: string, config: RateLimitConfig, cost?: number): Promise<RateLimitResult>;
}

interface BucketState {
  tokens: number;
  lastRefillMs: number;
}

function evaluateTokenBucket(
  existing: BucketState | undefined,
  config: RateLimitConfig,
  nowMs: number,
  cost: number,
): { nextState: BucketState; result: RateLimitResult } {
  const limit = Math.max(1, Math.floor(config.limit));
  const windowMs = Math.max(1, Math.floor(config.windowMs));
  const refillRatePerMs = limit / windowMs;

  const previous = existing ?? { tokens: limit, lastRefillMs: nowMs };
  const elapsedMs = Math.max(0, nowMs - previous.lastRefillMs);
  const refilledTokens = Math.min(limit, previous.tokens + elapsedMs * refillRatePerMs);

  if (refilledTokens >= cost) {
    const remainingExact = refilledTokens - cost;
    const msUntilFull = Math.ceil((limit - remainingExact) / refillRatePerMs);
    return {
      nextState: { tokens: remainingExact, lastRefillMs: nowMs },
      result: {
        allowed: true,
        limit,
        remaining: Math.floor(remainingExact),
        resetAtMs: nowMs + msUntilFull,
        retryAfterSeconds: 0,
      },
    };
  }

  const deficit = cost - refilledTokens;
  const retryAfterMs = Math.ceil(deficit / refillRatePerMs);
  const msUntilFull = Math.ceil((limit - refilledTokens) / refillRatePerMs);
  return {
    nextState: { tokens: refilledTokens, lastRefillMs: nowMs },
    result: {
      allowed: false,
      limit,
      remaining: 0,
      resetAtMs: nowMs + msUntilFull,
      retryAfterSeconds: Math.max(1, Math.ceil(retryAfterMs / 1000)),
    },
  };
}

export interface StoreClockOptions {
  now?: () => number;
  maxEntries?: number;
}

/**
 * In-memory token-bucket store suitable for single-isolate development,
 * unit tests, and low-latency local burst protection.
 */
export class InMemoryTokenBucketStore implements RateLimitStore {
  private readonly buckets = new Map<string, BucketState>();
  private readonly now: () => number;
  private readonly maxEntries: number;

  constructor(options: StoreClockOptions = {}) {
    this.now = options.now ?? (() => Date.now());
    this.maxEntries = options.maxEntries ?? 10_000;
  }

  async consume(
    key: string,
    config: RateLimitConfig,
    cost = 1,
  ): Promise<RateLimitResult> {
    const nowMs = this.now();
    this.pruneIfNeeded(nowMs, config.windowMs);

    const { nextState, result } = evaluateTokenBucket(
      this.buckets.get(key),
      config,
      nowMs,
      cost,
    );
    this.buckets.set(key, nextState);
    return result;
  }

  clear(): void {
    this.buckets.clear();
  }

  private pruneIfNeeded(nowMs: number, windowMs: number): void {
    if (this.buckets.size < this.maxEntries) {
      return;
    }
    const staleThreshold = Math.max(windowMs * 2, 60_000);
    for (const [entryKey, state] of this.buckets) {
      if (nowMs - state.lastRefillMs > staleThreshold) {
        this.buckets.delete(entryKey);
      }
    }
  }
}

export interface KVStoreOptions {
  kv: KVNamespaceLike;
  keyPrefix?: string;
  now?: () => number;
}

/**
 * Cloudflare KV-compatible token-bucket adapter.
 * Uses Cloudflare KV's minimum 60-second expirationTtl for automatic cleanup.
 */
export class KVRateLimitStore implements RateLimitStore {
  private readonly kv: KVNamespaceLike;
  private readonly keyPrefix: string;
  private readonly now: () => number;

  constructor(options: KVStoreOptions) {
    this.kv = options.kv;
    this.keyPrefix = options.keyPrefix ?? "rl:";
    this.now = options.now ?? (() => Date.now());
  }

  async consume(
    key: string,
    config: RateLimitConfig,
    cost = 1,
  ): Promise<RateLimitResult> {
    const nowMs = this.now();
    const storageKey = `${this.keyPrefix}${key}`;
    const raw = await this.kv.get(storageKey);

    let existing: BucketState | undefined;
    if (raw) {
      try {
        const parsed = JSON.parse(raw) as Partial<BucketState>;
        if (
          typeof parsed.tokens === "number" &&
          typeof parsed.lastRefillMs === "number"
        ) {
          existing = { tokens: parsed.tokens, lastRefillMs: parsed.lastRefillMs };
        }
      } catch {
        existing = undefined;
      }
    }

    const { nextState, result } = evaluateTokenBucket(existing, config, nowMs, cost);
    const expirationTtl = Math.max(60, Math.ceil((config.windowMs * 2) / 1000));
    await this.kv.put(storageKey, JSON.stringify(nextState), { expirationTtl });
    return result;
  }
}

export interface RateLimitMiddlewareOptions {
  store?: RateLimitStore;
  now?: () => number;
  resolveConfig?: (
    c: Context<{ Bindings: GatewayBindings; Variables: GatewayVariables }>,
  ) => RateLimitConfig;
  keyGenerator?: (
    c: Context<{ Bindings: GatewayBindings; Variables: GatewayVariables }>,
  ) => string;
}

export function defaultClientKey(
  c: Context<{ Bindings: GatewayBindings; Variables: GatewayVariables }>,
): string {
  const apiKey = c.req.header("x-api-key")?.trim();
  if (apiKey) {
    return `key:${apiKey}`;
  }

  const cfIp = c.req.header("cf-connecting-ip")?.trim();
  if (cfIp) {
    return `ip:${cfIp}`;
  }

  const forwarded = c.req.header("x-forwarded-for")?.split(",")[0]?.trim();
  if (forwarded) {
    return `ip:${forwarded}`;
  }

  return "ip:anonymous";
}

function parsePositiveInt(raw: string | undefined, fallback: number): number {
  if (!raw) return fallback;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

export function createRateLimitMiddleware(
  options: RateLimitMiddlewareOptions = {},
): MiddlewareHandler<{ Bindings: GatewayBindings; Variables: GatewayVariables }> {
  const fallbackStore =
    options.store ?? new InMemoryTokenBucketStore({ now: options.now });
  const keyGenerator = options.keyGenerator ?? defaultClientKey;
  const resolveConfig =
    options.resolveConfig ??
    ((c) => ({
      limit: parsePositiveInt(c.env?.RATE_LIMIT_MAX_REQUESTS, 60),
      windowMs: parsePositiveInt(c.env?.RATE_LIMIT_WINDOW_MS, 60_000),
    }));

  return async (c, next) => {
    const store =
      options.store ??
      (c.env?.RATE_LIMIT_KV
        ? new KVRateLimitStore({ kv: c.env.RATE_LIMIT_KV, now: options.now })
        : fallbackStore);

    const config = resolveConfig(c);
    const key = keyGenerator(c);
    const result = await store.consume(key, config, 1);

    c.header("X-RateLimit-Limit", String(result.limit));
    c.header("X-RateLimit-Remaining", String(result.remaining));
    c.header("X-RateLimit-Reset", String(Math.ceil(result.resetAtMs / 1000)));

    if (!result.allowed) {
      c.header("Retry-After", String(result.retryAfterSeconds));
      return c.json(
        {
          error: {
            code: "rate_limit_exceeded",
            message: "Rate limit exceeded. Retry after the indicated delay.",
            retryAfterSeconds: result.retryAfterSeconds,
          },
        },
        429,
      );
    }

    await next();
  };
}
