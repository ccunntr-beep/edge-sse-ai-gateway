import { Hono } from "hono";
import {
  createHmacMiddleware,
  type HmacMiddlewareOptions,
} from "./middleware/hmac.js";
import {
  createRateLimitMiddleware,
  type RateLimitConfig,
  type RateLimitStore,
} from "./middleware/rateLimit.js";
import {
  AllProvidersUnavailableError,
  calculateCostUsd,
  createMockProvider,
  createOpenAICompatibleProvider,
  estimateTokenCount,
  FailoverRouter,
  type ProviderAdapter,
  type RoutedStreamResult,
} from "./providers/circuitBreaker.js";
import {
  createSseStream,
  SSE_RESPONSE_HEADERS,
  type SseFrame,
} from "./streaming/sse.js";
import type {
  ChatMessage,
  ChatStreamRequest,
  GatewayBindings,
  GatewayVariables,
  WebhookEventPayload,
} from "./types.js";

const SERVICE_NAME = "edge-sse-ai-gateway";
const SERVICE_VERSION = "1.0.0";

export interface GatewayAppOptions {
  router?: FailoverRouter;
  rateLimitStore?: RateLimitStore;
  rateLimitConfig?: RateLimitConfig;
  hmacOptions?: HmacMiddlewareOptions;
  heartbeatIntervalMs?: number;
  now?: () => number;
  enableStructuredLogs?: boolean;
}

function parsePositiveInt(raw: string | undefined, fallback: number): number {
  if (!raw) return fallback;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

function isValidChatMessage(value: unknown): value is ChatMessage {
  if (!value || typeof value !== "object") return false;
  const record = value as Record<string, unknown>;
  const validRole =
    record.role === "system" ||
    record.role === "user" ||
    record.role === "assistant";
  return (
    validRole &&
    typeof record.content === "string" &&
    record.content.trim().length > 0
  );
}

function validateChatStreamRequest(
  body: unknown,
): { ok: true; value: ChatStreamRequest } | { ok: false; message: string } {
  if (!body || typeof body !== "object") {
    return { ok: false, message: "Request body must be a JSON object." };
  }
  const record = body as Record<string, unknown>;
  if (!Array.isArray(record.messages) || record.messages.length === 0) {
    return {
      ok: false,
      message: "Field `messages` must be a non-empty array of chat messages.",
    };
  }
  if (!record.messages.every(isValidChatMessage)) {
    return {
      ok: false,
      message:
        "Each message must include `role` (system|user|assistant) and non-empty string `content`.",
    };
  }
  if (record.model !== undefined && typeof record.model !== "string") {
    return { ok: false, message: "Field `model` must be a string." };
  }
  if (
    record.maxTokens !== undefined &&
    (typeof record.maxTokens !== "number" ||
      !Number.isInteger(record.maxTokens) ||
      record.maxTokens <= 0)
  ) {
    return {
      ok: false,
      message: "Field `maxTokens` must be a positive integer.",
    };
  }
  if (
    record.temperature !== undefined &&
    (typeof record.temperature !== "number" ||
      record.temperature < 0 ||
      record.temperature > 2)
  ) {
    return {
      ok: false,
      message: "Field `temperature` must be a number between 0 and 2.",
    };
  }

  return {
    ok: true,
    value: {
      messages: record.messages,
      ...(record.model !== undefined ? { model: record.model } : {}),
      ...(record.maxTokens !== undefined ? { maxTokens: record.maxTokens } : {}),
      ...(record.temperature !== undefined
        ? { temperature: record.temperature }
        : {}),
    },
  };
}

function validateWebhookPayload(
  body: unknown,
): { ok: true; value: WebhookEventPayload } | { ok: false; message: string } {
  if (!body || typeof body !== "object") {
    return { ok: false, message: "Webhook body must be a JSON object." };
  }
  const record = body as Record<string, unknown>;
  if (typeof record.eventId !== "string" || record.eventId.trim().length === 0) {
    return { ok: false, message: "Webhook payload requires non-empty `eventId`." };
  }
  if (typeof record.type !== "string" || record.type.trim().length === 0) {
    return { ok: false, message: "Webhook payload requires non-empty `type`." };
  }
  if (
    record.data !== undefined &&
    (typeof record.data !== "object" ||
      record.data === null ||
      Array.isArray(record.data))
  ) {
    return { ok: false, message: "Optional `data` field must be a JSON object." };
  }

  return {
    ok: true,
    value: {
      eventId: record.eventId,
      type: record.type,
      ...(record.data !== undefined
        ? { data: record.data as Record<string, unknown> }
        : {}),
    },
  };
}

export function buildDefaultRouter(
  env?: GatewayBindings,
  now?: () => number,
): FailoverRouter {
  const mode = (env?.GATEWAY_MODE ?? "mock").toLowerCase();
  const primaryModel = env?.PRIMARY_MODEL ?? "gpt-4o-mini";
  const secondaryModel = env?.SECONDARY_MODEL ?? "claude-3-5-haiku-latest";

  const providers: ProviderAdapter[] = [];

  if (
    mode === "live" &&
    env?.PRIMARY_PROVIDER_URL &&
    env?.PRIMARY_API_KEY
  ) {
    providers.push(
      createOpenAICompatibleProvider({
        name: "primary",
        endpointUrl: env.PRIMARY_PROVIDER_URL,
        apiKey: env.PRIMARY_API_KEY,
        model: primaryModel,
        costPer1kInputTokensUsd: 0.00015,
        costPer1kOutputTokensUsd: 0.0006,
      }),
    );

    if (env.SECONDARY_PROVIDER_URL && env.SECONDARY_API_KEY) {
      providers.push(
        createOpenAICompatibleProvider({
          name: "secondary",
          endpointUrl: env.SECONDARY_PROVIDER_URL,
          apiKey: env.SECONDARY_API_KEY,
          model: secondaryModel,
          costPer1kInputTokensUsd: 0.0008,
          costPer1kOutputTokensUsd: 0.004,
        }),
      );
    }
  }

  if (providers.length === 0) {
    providers.push(
      createMockProvider({
        name: "primary",
        model: primaryModel,
        costPer1kInputTokensUsd: 0.00015,
        costPer1kOutputTokensUsd: 0.0006,
        shouldFail: (_req, ctx) => Boolean(ctx.simulatePrimaryFailure),
      }),
      createMockProvider({
        name: "secondary",
        model: secondaryModel,
        costPer1kInputTokensUsd: 0.0008,
        costPer1kOutputTokensUsd: 0.004,
      }),
    );
  }

  return new FailoverRouter({
    providers,
    now,
    circuitConfig: {
      failureThreshold: parsePositiveInt(env?.CIRCUIT_FAILURE_THRESHOLD, 3),
      recoveryTimeoutMs: parsePositiveInt(
        env?.CIRCUIT_RECOVERY_TIMEOUT_MS,
        30_000,
      ),
      now,
    },
  });
}

export function createGatewayApp(
  options: GatewayAppOptions = {},
): Hono<{ Bindings: GatewayBindings; Variables: GatewayVariables }> {
  const app = new Hono<{
    Bindings: GatewayBindings;
    Variables: GatewayVariables;
  }>();

  const now = options.now ?? (() => Date.now());
  const enableLogs = options.enableStructuredLogs ?? false;

  let cachedRouter: FailoverRouter | undefined = options.router;
  const getRouter = (env?: GatewayBindings): FailoverRouter => {
    if (!cachedRouter) {
      cachedRouter = buildDefaultRouter(env, now);
    }
    return cachedRouter;
  };

  // Global request ID + structured JSON logging
  app.use("*", async (c, next) => {
    const requestId = c.req.header("x-request-id")?.trim() || crypto.randomUUID();
    c.set("requestId", requestId);
    c.header("X-Request-Id", requestId);

    const startedAt = now();
    await next();

    if (enableLogs) {
      console.log(
        JSON.stringify({
          level: "info",
          service: SERVICE_NAME,
          requestId,
          method: c.req.method,
          path: c.req.path,
          status: c.res.status,
          durationMs: Math.max(0, now() - startedAt),
        }),
      );
    }
  });

  // Health & live circuit-breaker telemetry endpoint
  app.get("/health", (c) => {
    const router = getRouter(c.env);
    return c.json({
      status: "ok",
      service: SERVICE_NAME,
      version: SERVICE_VERSION,
      mode: (c.env?.GATEWAY_MODE ?? "mock").toLowerCase(),
      timestamp: new Date(now()).toISOString(),
      circuits: router.getCircuitSnapshots(),
    });
  });

  // Rate-limited SSE streaming endpoint with circuit-breaker failover
  const rateLimiter = createRateLimitMiddleware({
    now,
    ...(options.rateLimitStore ? { store: options.rateLimitStore } : {}),
    ...(options.rateLimitConfig
      ? { resolveConfig: () => options.rateLimitConfig! }
      : {}),
  });

  app.post("/v1/chat/stream", rateLimiter, async (c) => {
    let rawJson: unknown;
    try {
      rawJson = await c.req.json();
    } catch {
      return c.json(
        {
          error: {
            code: "invalid_json",
            message: "Request body is not valid JSON.",
          },
        },
        400,
      );
    }

    const validated = validateChatStreamRequest(rawJson);
    if (!validated.ok) {
      return c.json(
        {
          error: {
            code: "invalid_request",
            message: validated.message,
          },
        },
        400,
      );
    }

    const requestId = c.get("requestId");
    const router = getRouter(c.env);
    const isMockMode = (c.env?.GATEWAY_MODE ?? "mock").toLowerCase() === "mock";
    const simulatePrimaryFailure =
      isMockMode && c.req.header("x-simulate-primary-failure") === "true";

    let routed: RoutedStreamResult;
    try {
      routed = await router.routeStream(validated.value, {
        requestId,
        signal: c.req.raw.signal,
        simulatePrimaryFailure,
      });
    } catch (error) {
      if (error instanceof AllProvidersUnavailableError) {
        return c.json(
          {
            error: {
              code: "upstream_unavailable",
              message: error.message,
              attempts: error.attempts,
            },
          },
          503,
        );
      }
      throw error;
    }

    const heartbeatIntervalMs =
      options.heartbeatIntervalMs ??
      parsePositiveInt(c.env?.SSE_HEARTBEAT_INTERVAL_MS, 15_000);

    const streamStartedAt = now();
    const resolvedModel = validated.value.model ?? routed.provider.model;

    async function* buildFrames(): AsyncGenerator<SseFrame> {
      yield {
        event: "meta",
        data: {
          requestId,
          provider: routed.provider.name,
          model: resolvedModel,
          fallback: routed.fallback,
          circuitState: routed.circuitStateHeader,
        },
      };

      let chunkIndex = 0;
      let accumulatedText = "";

      for await (const delta of routed.stream) {
        accumulatedText += delta.content;
        yield {
          event: "delta",
          id: `${requestId}:${chunkIndex}`,
          data: {
            index: chunkIndex,
            content: delta.content,
            finishReason: delta.finishReason ?? null,
          },
        };
        chunkIndex += 1;
      }

      const completionTokens = estimateTokenCount(accumulatedText);
      const totalTokens = routed.promptTokens + completionTokens;
      const estimatedCostUsd = calculateCostUsd(
        routed.promptTokens,
        completionTokens,
        routed.provider,
      );

      yield {
        event: "usage",
        data: {
          promptTokens: routed.promptTokens,
          completionTokens,
          totalTokens,
          estimatedCostUsd,
          latencyMs: Math.max(0, now() - streamStartedAt),
        },
      };

      yield {
        event: "done",
        data: { status: "completed" },
      };
    }

    const sseBody = createSseStream(buildFrames(), { heartbeatIntervalMs });

    return c.body(sseBody, 200, {
      ...SSE_RESPONSE_HEADERS,
      ...routed.telemetryHeaders,
    });
  });

  // HMAC-SHA256 verified webhook ingestion endpoint
  const hmacVerifier = createHmacMiddleware({
    nowSeconds: () => Math.floor(now() / 1000),
    ...options.hmacOptions,
  });

  app.post("/v1/webhooks/ingest", hmacVerifier, (c) => {
    const rawBody = c.get("verifiedRawBody") ?? "";
    let parsed: unknown;
    try {
      parsed = JSON.parse(rawBody);
    } catch {
      return c.json(
        {
          error: {
            code: "invalid_json",
            message: "Verified webhook body is not valid JSON.",
          },
        },
        400,
      );
    }

    const validated = validateWebhookPayload(parsed);
    if (!validated.ok) {
      return c.json(
        {
          error: {
            code: "invalid_webhook_payload",
            message: validated.message,
          },
        },
        400,
      );
    }

    return c.json(
      {
        accepted: true,
        requestId: c.get("requestId"),
        eventId: validated.value.eventId,
        type: validated.value.type,
        verifiedTimestamp: c.get("verifiedWebhookTimestamp"),
        receivedAt: new Date(now()).toISOString(),
      },
      202,
    );
  });

  app.notFound((c) =>
    c.json(
      {
        error: {
          code: "not_found",
          message: `Route ${c.req.method} ${c.req.path} not found.`,
        },
      },
      404,
    ),
  );

  app.onError((error, c) => {
    const requestId = c.get("requestId") ?? "unknown";
    if (enableLogs) {
      console.error(
        JSON.stringify({
          level: "error",
          service: SERVICE_NAME,
          requestId,
          message: error.message,
        }),
      );
    }
    return c.json(
      {
        error: {
          code: "internal_error",
          message: "An unexpected gateway error occurred.",
          requestId,
        },
      },
      500,
    );
  });

  return app;
}
