export type SseFrame =
  | {
      event: "meta";
      id?: string;
      data: {
        requestId: string;
        provider: string;
        model: string;
        fallback: boolean;
        circuitState: string;
      };
    }
  | {
      event: "delta";
      id?: string;
      data: {
        index: number;
        content: string;
        finishReason?: string | null;
      };
    }
  | {
      event: "usage";
      id?: string;
      data: {
        promptTokens: number;
        completionTokens: number;
        totalTokens: number;
        estimatedCostUsd: number;
        latencyMs: number;
      };
    }
  | {
      event: "error";
      id?: string;
      data: {
        code: string;
        message: string;
        retryable: boolean;
      };
    }
  | {
      event: "done";
      id?: string;
      data: {
        status: "completed" | "failed";
      };
    };

export interface ParsedSseEvent {
  type: "event";
  event: string;
  id?: string;
  retry?: number;
  rawData: string;
  data: unknown;
}

export interface ParsedSseComment {
  type: "comment";
  comment: string;
}

export type ParsedSseMessage = ParsedSseEvent | ParsedSseComment;

export interface SseStreamOptions {
  /** Interval in ms between `: keep-alive` comments. Set <= 0 to disable. */
  heartbeatIntervalMs?: number;
  heartbeatComment?: string;
  onError?: (error: unknown) => {
    code: string;
    message: string;
    retryable: boolean;
  };
}

export const SSE_RESPONSE_HEADERS: Readonly<Record<string, string>> = {
  "Content-Type": "text/event-stream; charset=utf-8",
  "Cache-Control": "no-cache, no-transform",
  Connection: "keep-alive",
  "X-Accel-Buffering": "no",
};

const encoder = new TextEncoder();

export function formatSseEvent(frame: SseFrame): string {
  const lines: string[] = [];
  if (frame.id !== undefined) {
    lines.push(`id: ${frame.id}`);
  }
  lines.push(`event: ${frame.event}`);
  const serialized = JSON.stringify(frame.data);
  for (const dataLine of serialized.split("\n")) {
    lines.push(`data: ${dataLine}`);
  }
  return `${lines.join("\n")}\n\n`;
}

export function formatSseComment(comment: string): string {
  const sanitized = comment.replace(/[\r\n]+/g, " ");
  return `: ${sanitized}\n\n`;
}

/**
 * Converts an AsyncIterable of typed SSE frames into a Web Standards `ReadableStream<Uint8Array>`
 * with periodic heartbeat keep-alives and graceful upstream error framing.
 */
export function createSseStream(
  source: AsyncIterable<SseFrame>,
  options: SseStreamOptions = {},
): ReadableStream<Uint8Array> {
  const heartbeatIntervalMs = options.heartbeatIntervalMs ?? 15_000;
  const heartbeatComment = options.heartbeatComment ?? "keep-alive";
  const mapError =
    options.onError ??
    ((error: unknown) => ({
      code: "upstream_stream_error",
      message:
        error instanceof Error
          ? error.message
          : "Upstream stream terminated unexpectedly.",
      retryable: true,
    }));

  let iterator: AsyncIterator<SseFrame> | undefined;
  let heartbeatTimer: ReturnType<typeof setInterval> | undefined;
  let closed = false;

  const stopHeartbeat = (): void => {
    if (heartbeatTimer !== undefined) {
      clearInterval(heartbeatTimer);
      heartbeatTimer = undefined;
    }
  };

  return new ReadableStream<Uint8Array>({
    async start(controller) {
      iterator = source[Symbol.asyncIterator]();

      if (heartbeatIntervalMs > 0) {
        heartbeatTimer = setInterval(() => {
          if (closed) return;
          try {
            controller.enqueue(encoder.encode(formatSseComment(heartbeatComment)));
          } catch {
            stopHeartbeat();
          }
        }, heartbeatIntervalMs);
      }

      try {
        while (!closed) {
          const step = await iterator.next();
          if (step.done || closed) {
            break;
          }
          controller.enqueue(encoder.encode(formatSseEvent(step.value)));
        }
      } catch (error) {
        if (!closed) {
          const mapped = mapError(error);
          controller.enqueue(
            encoder.encode(
              formatSseEvent({
                event: "error",
                data: mapped,
              }),
            ),
          );
          controller.enqueue(
            encoder.encode(
              formatSseEvent({
                event: "done",
                data: { status: "failed" },
              }),
            ),
          );
        }
      } finally {
        stopHeartbeat();
        if (!closed) {
          closed = true;
          try {
            controller.close();
          } catch {
            // Stream was already cancelled by the consumer.
          }
        }
      }
    },

    async cancel() {
      closed = true;
      stopHeartbeat();
      if (iterator?.return) {
        try {
          await iterator.return();
        } catch {
          // Ignore cleanup errors on cancelled upstream iterators.
        }
      }
    },
  });
}

export interface ParseSseOptions {
  includeComments?: boolean;
}

/**
 * Incremental Web Streams SSE parser handling arbitrary chunk boundaries,
 * CRLF/LF line endings, multi-line `data:` blocks, and optional heartbeat comments.
 */
export async function* parseSseStream(
  stream: ReadableStream<Uint8Array>,
  options: ParseSseOptions = {},
): AsyncGenerator<ParsedSseMessage> {
  const includeComments = options.includeComments ?? false;
  const reader = stream.getReader();
  const decoder = new TextDecoder();

  let buffer = "";
  let eventName = "message";
  let eventId: string | undefined;
  let retryMs: number | undefined;
  let dataLines: string[] = [];

  const flushEvent = (): ParsedSseEvent | null => {
    if (dataLines.length === 0) {
      eventName = "message";
      eventId = undefined;
      retryMs = undefined;
      return null;
    }

    const rawData = dataLines.join("\n");
    let parsedData: unknown = rawData;
    try {
      parsedData = JSON.parse(rawData);
    } catch {
      parsedData = rawData;
    }

    const item: ParsedSseEvent = {
      type: "event",
      event: eventName,
      rawData,
      data: parsedData,
      ...(eventId !== undefined ? { id: eventId } : {}),
      ...(retryMs !== undefined ? { retry: retryMs } : {}),
    };

    eventName = "message";
    eventId = undefined;
    retryMs = undefined;
    dataLines = [];
    return item;
  };

  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) {
        buffer += decoder.decode();
        break;
      }

      buffer += decoder.decode(value, { stream: true });

      let newlineIndex = buffer.indexOf("\n");
      while (newlineIndex !== -1) {
        let line = buffer.slice(0, newlineIndex);
        buffer = buffer.slice(newlineIndex + 1);
        if (line.endsWith("\r")) {
          line = line.slice(0, -1);
        }

        if (line === "") {
          const flushed = flushEvent();
          if (flushed) {
            yield flushed;
          }
        } else if (line.startsWith(":")) {
          if (includeComments) {
            const comment = line.slice(1).startsWith(" ")
              ? line.slice(2)
              : line.slice(1);
            yield { type: "comment", comment };
          }
        } else {
          const colonIndex = line.indexOf(":");
          const field = colonIndex === -1 ? line : line.slice(0, colonIndex);
          let fieldValue = colonIndex === -1 ? "" : line.slice(colonIndex + 1);
          if (fieldValue.startsWith(" ")) {
            fieldValue = fieldValue.slice(1);
          }

          if (field === "event") {
            eventName = fieldValue || "message";
          } else if (field === "data") {
            dataLines.push(fieldValue);
          } else if (field === "id") {
            eventId = fieldValue;
          } else if (field === "retry") {
            const parsedRetry = Number.parseInt(fieldValue, 10);
            if (Number.isFinite(parsedRetry) && parsedRetry >= 0) {
              retryMs = parsedRetry;
            }
          }
        }

        newlineIndex = buffer.indexOf("\n");
      }
    }

    if (buffer.length > 0) {
      const line = buffer.endsWith("\r") ? buffer.slice(0, -1) : buffer;
      if (line.startsWith("data:")) {
        const val = line.slice(5);
        dataLines.push(val.startsWith(" ") ? val.slice(1) : val);
      }
    }

    const trailing = flushEvent();
    if (trailing) {
      yield trailing;
    }
  } finally {
    reader.releaseLock();
  }
}
