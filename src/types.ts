export interface KVNamespaceLike {
  get(key: string): Promise<string | null>;
  put(
    key: string,
    value: string,
    options?: { expirationTtl?: number },
  ): Promise<void>;
}

export interface GatewayBindings {
  RATE_LIMIT_KV?: KVNamespaceLike;
  GATEWAY_MODE?: string;
  WEBHOOK_SIGNING_SECRET?: string;
  PRIMARY_PROVIDER_URL?: string;
  PRIMARY_API_KEY?: string;
  PRIMARY_MODEL?: string;
  SECONDARY_PROVIDER_URL?: string;
  SECONDARY_API_KEY?: string;
  SECONDARY_MODEL?: string;
  RATE_LIMIT_MAX_REQUESTS?: string;
  RATE_LIMIT_WINDOW_MS?: string;
  CIRCUIT_FAILURE_THRESHOLD?: string;
  CIRCUIT_RECOVERY_TIMEOUT_MS?: string;
  SSE_HEARTBEAT_INTERVAL_MS?: string;
}

export type ChatRole = "system" | "user" | "assistant";

export interface ChatMessage {
  role: ChatRole;
  content: string;
}

export interface ChatStreamRequest {
  messages: ChatMessage[];
  model?: string;
  maxTokens?: number;
  temperature?: number;
}

export interface WebhookEventPayload {
  eventId: string;
  type: string;
  data?: Record<string, unknown>;
}

export interface GatewayVariables {
  requestId: string;
  verifiedRawBody?: string;
  verifiedWebhookTimestamp?: number;
}
