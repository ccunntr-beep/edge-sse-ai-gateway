import { parseSseStream } from "../streaming/sse.js";
import type { ChatStreamRequest } from "../types.js";

export type CircuitState = "CLOSED" | "OPEN" | "HALF_OPEN";

export interface CircuitBreakerConfig {
  failureThreshold?: number;
  recoveryTimeoutMs?: number;
  halfOpenSuccessThreshold?: number;
  now?: () => number;
}

export interface CircuitBreakerSnapshot {
  state: CircuitState;
  consecutiveFailures: number;
  halfOpenSuccesses: number;
  openedAtMs: number | null;
  lastFailureAtMs: number | null;
}

/**
 * Three-state upstream circuit breaker (`CLOSED` -> `OPEN` -> `HALF_OPEN` -> `CLOSED`).
 * Inject `now` for deterministic time-based testing.
 */
export class CircuitBreaker {
  private readonly failureThreshold: number;
  private readonly recoveryTimeoutMs: number;
  private readonly halfOpenSuccessThreshold: number;
  private readonly now: () => number;

  private state: CircuitState = "CLOSED";
  private consecutiveFailures = 0;
  private halfOpenSuccesses = 0;
  private openedAtMs: number | null = null;
  private lastFailureAtMs: number | null = null;

  constructor(config: CircuitBreakerConfig = {}) {
    this.failureThreshold = Math.max(1, config.failureThreshold ?? 3);
    this.recoveryTimeoutMs = Math.max(100, config.recoveryTimeoutMs ?? 30_000);
    this.halfOpenSuccessThreshold = Math.max(
      1,
      config.halfOpenSuccessThreshold ?? 1,
    );
    this.now = config.now ?? (() => Date.now());
  }

  getState(): CircuitState {
    this.evaluateRecovery();
    return this.state;
  }

  canExecute(): boolean {
    this.evaluateRecovery();
    return this.state !== "OPEN";
  }

  recordSuccess(): void {
    this.evaluateRecovery();
    if (this.state === "HALF_OPEN") {
      this.halfOpenSuccesses += 1;
      if (this.halfOpenSuccesses >= this.halfOpenSuccessThreshold) {
        this.state = "CLOSED";
        this.consecutiveFailures = 0;
        this.halfOpenSuccesses = 0;
        this.openedAtMs = null;
      }
      return;
    }

    this.consecutiveFailures = 0;
  }

  recordFailure(): void {
    const timestamp = this.now();
    this.lastFailureAtMs = timestamp;

    if (this.state === "HALF_OPEN") {
      this.tripOpen(timestamp);
      return;
    }

    this.consecutiveFailures += 1;
    if (this.consecutiveFailures >= this.failureThreshold) {
      this.tripOpen(timestamp);
    }
  }

  getSnapshot(): CircuitBreakerSnapshot {
    this.evaluateRecovery();
    return {
      state: this.state,
      consecutiveFailures: this.consecutiveFailures,
      halfOpenSuccesses: this.halfOpenSuccesses,
      openedAtMs: this.openedAtMs,
      lastFailureAtMs: this.lastFailureAtMs,
    };
  }

  reset(): void {
    this.state = "CLOSED";
    this.consecutiveFailures = 0;
    this.halfOpenSuccesses = 0;
    this.openedAtMs = null;
    this.lastFailureAtMs = null;
  }

  private evaluateRecovery(): void {
    if (
      this.state === "OPEN" &&
      this.openedAtMs !== null &&
      this.now() - this.openedAtMs >= this.recoveryTimeoutMs
    ) {
      this.state = "HALF_OPEN";
      this.halfOpenSuccesses = 0;
    }
  }

  private tripOpen(timestamp: number): void {
    this.state = "OPEN";
    this.openedAtMs = timestamp;
    this.halfOpenSuccesses = 0;
  }
}

export interface ProviderDelta {
  content: string;
  finishReason?: string | null;
}

export interface ProviderCallContext {
  requestId: string;
  signal?: AbortSignal;
  simulatePrimaryFailure?: boolean;
}

export interface ProviderAdapter {
  readonly name: string;
  readonly model: string;
  readonly costPer1kInputTokensUsd: number;
  readonly costPer1kOutputTokensUsd: number;
  createStream(
    request: ChatStreamRequest,
    context: ProviderCallContext,
  ): Promise<AsyncIterable<ProviderDelta>>;
}

export interface ProviderAttemptFailure {
  provider: string;
  reason: string;
  circuitState: CircuitState;
}

export class AllProvidersUnavailableError extends Error {
  readonly attempts: ProviderAttemptFailure[];

  constructor(attempts: ProviderAttemptFailure[]) {
    super(
      `All upstream AI providers unavailable: ${attempts
        .map((a) => `${a.provider} (${a.reason})`)
        .join("; ")}`,
    );
    this.name = "AllProvidersUnavailableError";
    this.attempts = attempts;
  }
}

export interface RoutedStreamResult {
  provider: ProviderAdapter;
  fallback: boolean;
  setupLatencyMs: number;
  promptTokens: number;
  estimatedBaselineCostUsd: number;
  circuitStateHeader: string;
  telemetryHeaders: Record<string, string>;
  stream: AsyncIterable<ProviderDelta>;
}

export interface FailoverRouterConfig {
  providers: ProviderAdapter[];
  circuitConfig?: CircuitBreakerConfig;
  now?: () => number;
}

export function estimateTokenCount(text: string): number {
  const trimmed = text.trim();
  if (!trimmed) return 0;
  return Math.max(1, Math.ceil(trimmed.length / 4));
}

export function estimatePromptTokens(request: ChatStreamRequest): number {
  return request.messages.reduce(
    (sum, msg) => sum + estimateTokenCount(msg.content) + 4,
    0,
  );
}

export function calculateCostUsd(
  promptTokens: number,
  completionTokens: number,
  provider: Pick<
    ProviderAdapter,
    "costPer1kInputTokensUsd" | "costPer1kOutputTokensUsd"
  >,
): number {
  const inputCost = (promptTokens / 1000) * provider.costPer1kInputTokensUsd;
  const outputCost =
    (completionTokens / 1000) * provider.costPer1kOutputTokensUsd;
  return Number((inputCost + outputCost).toFixed(6));
}

interface ProviderEntry {
  adapter: ProviderAdapter;
  breaker: CircuitBreaker;
}

/**
 * Routes chat streaming requests across prioritized upstream providers.
 * Each provider is guarded by an independent CircuitBreaker with automatic failover.
 */
export class FailoverRouter {
  private readonly entries: ProviderEntry[];
  private readonly now: () => number;

  constructor(config: FailoverRouterConfig) {
    if (config.providers.length === 0) {
      throw new Error("FailoverRouter requires at least one provider.");
    }
    this.now = config.now ?? config.circuitConfig?.now ?? (() => Date.now());
    this.entries = config.providers.map((adapter) => ({
      adapter,
      breaker: new CircuitBreaker({
        ...config.circuitConfig,
        now: this.now,
      }),
    }));
  }

  getCircuitSnapshots(): Record<string, CircuitBreakerSnapshot> {
    const snapshots: Record<string, CircuitBreakerSnapshot> = {};
    for (const entry of this.entries) {
      snapshots[entry.adapter.name] = entry.breaker.getSnapshot();
    }
    return snapshots;
  }

  getBreaker(providerName: string): CircuitBreaker | undefined {
    return this.entries.find((e) => e.adapter.name === providerName)?.breaker;
  }

  private formatCircuitHeader(): string {
    return this.entries
      .map((e) => `${e.adapter.name}:${e.breaker.getState()}`)
      .join(",");
  }

  async routeStream(
    request: ChatStreamRequest,
    context: ProviderCallContext,
  ): Promise<RoutedStreamResult> {
    const attempts: ProviderAttemptFailure[] = [];
    const promptTokens = estimatePromptTokens(request);

    for (let i = 0; i < this.entries.length; i++) {
      const entry = this.entries[i]!;
      const { adapter, breaker } = entry;

      if (!breaker.canExecute()) {
        attempts.push({
          provider: adapter.name,
          reason: "circuit_open",
          circuitState: breaker.getState(),
        });
        continue;
      }

      const startedAt = this.now();
      try {
        const upstreamIterable = await adapter.createStream(request, context);
        const setupLatencyMs = Math.max(0, this.now() - startedAt);
        const fallback = i > 0;

        // Baseline estimated cost covers prompt tokens + a conservative initial output estimate;
        // exact token usage & cost are also emitted in the final SSE `usage` frame.
        const estimatedBaselineCostUsd = calculateCostUsd(
          promptTokens,
          Math.min(request.maxTokens ?? 128, 128),
          adapter,
        );

        const circuitStateHeader = this.formatCircuitHeader();
        const telemetryHeaders: Record<string, string> = {
          "X-Gateway-Provider": adapter.name,
          "X-Gateway-Model": request.model ?? adapter.model,
          "X-Gateway-Fallback": fallback ? "true" : "false",
          "X-Gateway-Circuit-State": circuitStateHeader,
          "X-Gateway-Latency-Ms": String(setupLatencyMs),
          "X-Gateway-Est-Cost-Usd": estimatedBaselineCostUsd.toFixed(6),
        };

        const monitoredStream: AsyncIterable<ProviderDelta> = {
          async *[Symbol.asyncIterator]() {
            try {
              for await (const delta of upstreamIterable) {
                yield delta;
              }
              breaker.recordSuccess();
            } catch (streamError) {
              breaker.recordFailure();
              throw streamError;
            }
          },
        };

        return {
          provider: adapter,
          fallback,
          setupLatencyMs,
          promptTokens,
          estimatedBaselineCostUsd,
          circuitStateHeader,
          telemetryHeaders,
          stream: monitoredStream,
        };
      } catch (error) {
        breaker.recordFailure();
        attempts.push({
          provider: adapter.name,
          reason: error instanceof Error ? error.message : "upstream_error",
          circuitState: breaker.getState(),
        });
      }
    }

    throw new AllProvidersUnavailableError(attempts);
  }
}

export interface MockProviderConfig {
  name: string;
  model: string;
  costPer1kInputTokensUsd?: number;
  costPer1kOutputTokensUsd?: number;
  chunkDelayMs?: number;
  shouldFail?: (
    request: ChatStreamRequest,
    context: ProviderCallContext,
  ) => boolean;
  responseTokens?: (request: ChatStreamRequest) => string[];
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Deterministic mock provider for local development, CI, and failover verification.
 */
export function createMockProvider(config: MockProviderConfig): ProviderAdapter {
  return {
    name: config.name,
    model: config.model,
    costPer1kInputTokensUsd: config.costPer1kInputTokensUsd ?? 0.00015,
    costPer1kOutputTokensUsd: config.costPer1kOutputTokensUsd ?? 0.0006,
    async createStream(
      request: ChatStreamRequest,
      context: ProviderCallContext,
    ): Promise<AsyncIterable<ProviderDelta>> {
      if (config.shouldFail?.(request, context)) {
        throw new Error(`Simulated upstream failure on provider "${config.name}"`);
      }

      const lastUserMessage =
        [...request.messages].reverse().find((m) => m.role === "user")
          ?.content ?? "hello";

      const tokens = config.responseTokens
        ? config.responseTokens(request)
        : [
            `[${config.name}] `,
            "Edge ",
            "streaming ",
            "response ",
            "for: ",
            lastUserMessage.slice(0, 64),
          ];

      const delayMs = config.chunkDelayMs ?? 0;

      return {
        async *[Symbol.asyncIterator]() {
          for (let i = 0; i < tokens.length; i++) {
            if (context.signal?.aborted) {
              return;
            }
            if (delayMs > 0) {
              await sleep(delayMs);
            }
            const isLast = i === tokens.length - 1;
            yield {
              content: tokens[i]!,
              finishReason: isLast ? "stop" : null,
            };
          }
        },
      };
    },
  };
}

export interface OpenAICompatibleProviderConfig {
  name: string;
  endpointUrl: string;
  apiKey: string;
  model: string;
  costPer1kInputTokensUsd: number;
  costPer1kOutputTokensUsd: number;
  fetchImpl?: typeof fetch;
}

interface OpenAIChunkShape {
  choices?: Array<{
    delta?: { content?: string };
    finish_reason?: string | null;
  }>;
}

/**
 * Production OpenAI-compatible SSE upstream adapter using Web Standards Fetch & Streams.
 */
export function createOpenAICompatibleProvider(
  config: OpenAICompatibleProviderConfig,
): ProviderAdapter {
  const fetchFn = config.fetchImpl ?? fetch;

  return {
    name: config.name,
    model: config.model,
    costPer1kInputTokensUsd: config.costPer1kInputTokensUsd,
    costPer1kOutputTokensUsd: config.costPer1kOutputTokensUsd,
    async createStream(
      request: ChatStreamRequest,
      context: ProviderCallContext,
    ): Promise<AsyncIterable<ProviderDelta>> {
      const response = await fetchFn(config.endpointUrl, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Authorization: `Bearer ${config.apiKey}`,
          "X-Request-Id": context.requestId,
        },
        body: JSON.stringify({
          model: request.model ?? config.model,
          messages: request.messages,
          stream: true,
          ...(request.maxTokens !== undefined
            ? { max_tokens: request.maxTokens }
            : {}),
          ...(request.temperature !== undefined
            ? { temperature: request.temperature }
            : {}),
        }),
        signal: context.signal,
      });

      if (!response.ok || !response.body) {
        throw new Error(
          `Upstream "${config.name}" responded with HTTP ${response.status}`,
        );
      }

      const bodyStream = response.body;
      return {
        async *[Symbol.asyncIterator]() {
          for await (const msg of parseSseStream(bodyStream)) {
            if (msg.type !== "event") continue;
            if (msg.rawData === "[DONE]") {
              break;
            }
            const parsed = msg.data as OpenAIChunkShape;
            const choice = parsed?.choices?.[0];
            const content = choice?.delta?.content ?? "";
            const finishReason = choice?.finish_reason ?? null;
            if (content || finishReason) {
              yield { content, finishReason };
            }
          }
        },
      };
    },
  };
}
