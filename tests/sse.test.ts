import { describe, expect, it } from "vitest";
import {
  createSseStream,
  formatSseComment,
  formatSseEvent,
  parseSseStream,
  type ParsedSseMessage,
  type SseFrame,
} from "../src/streaming/sse.js";

async function collectMessages(
  stream: ReadableStream<Uint8Array>,
  includeComments = false,
): Promise<ParsedSseMessage[]> {
  const results: ParsedSseMessage[] = [];
  for await (const msg of parseSseStream(stream, { includeComments })) {
    results.push(msg);
  }
  return results;
}

describe("SSE encoder & parser", () => {
  it("encodes and parses structured meta, delta, usage, and done frames", async () => {
    const frames: SseFrame[] = [
      {
        event: "meta",
        data: {
          requestId: "req-1",
          provider: "primary",
          model: "gpt-4o-mini",
          fallback: false,
          circuitState: "primary:CLOSED,secondary:CLOSED",
        },
      },
      {
        event: "delta",
        id: "req-1:0",
        data: { index: 0, content: "Hello ", finishReason: null },
      },
      {
        event: "delta",
        id: "req-1:1",
        data: { index: 1, content: "world!", finishReason: "stop" },
      },
      {
        event: "usage",
        data: {
          promptTokens: 10,
          completionTokens: 4,
          totalTokens: 14,
          estimatedCostUsd: 0.000004,
          latencyMs: 12,
        },
      },
      { event: "done", data: { status: "completed" } },
    ];

    async function* source() {
      for (const frame of frames) {
        yield frame;
      }
    }

    const stream = createSseStream(source(), { heartbeatIntervalMs: 0 });
    const parsed = await collectMessages(stream);

    expect(parsed).toHaveLength(5);
    expect(parsed[0]).toMatchObject({
      type: "event",
      event: "meta",
      data: { provider: "primary", fallback: false },
    });
    expect(parsed[1]).toMatchObject({
      type: "event",
      event: "delta",
      id: "req-1:0",
      data: { index: 0, content: "Hello " },
    });
    expect(parsed[2]).toMatchObject({
      type: "event",
      event: "delta",
      id: "req-1:1",
      data: { index: 1, content: "world!", finishReason: "stop" },
    });
    expect(parsed[4]).toMatchObject({
      type: "event",
      event: "done",
      data: { status: "completed" },
    });
  });

  it("handles arbitrary byte-by-byte chunk boundaries and CRLF line endings", async () => {
    const raw =
      "event: delta\r\nid: 42\r\ndata: {\"index\":0,\"content\":\"split\"}\r\n\r\n" +
      ": keep-alive\r\n\r\n" +
      "event: done\r\ndata: {\"status\":\"completed\"}\r\n\r\n";

    const bytes = new TextEncoder().encode(raw);
    const fragmented = new ReadableStream<Uint8Array>({
      start(controller) {
        for (let i = 0; i < bytes.length; i += 3) {
          controller.enqueue(bytes.slice(i, i + 3));
        }
        controller.close();
      },
    });

    const parsed = await collectMessages(fragmented, true);
    expect(parsed).toHaveLength(3);
    expect(parsed[0]).toMatchObject({
      type: "event",
      event: "delta",
      id: "42",
      data: { index: 0, content: "split" },
    });
    expect(parsed[1]).toEqual({ type: "comment", comment: "keep-alive" });
    expect(parsed[2]).toMatchObject({
      type: "event",
      event: "done",
      data: { status: "completed" },
    });
  });

  it("emits heartbeat keep-alive comments while awaiting slow upstream chunks", async () => {
    async function* slowSource(): AsyncGenerator<SseFrame> {
      yield {
        event: "delta",
        data: { index: 0, content: "start", finishReason: null },
      };
      await new Promise((resolve) => setTimeout(resolve, 65));
      yield { event: "done", data: { status: "completed" } };
    }

    const stream = createSseStream(slowSource(), {
      heartbeatIntervalMs: 20,
      heartbeatComment: "keep-alive",
    });

    const parsed = await collectMessages(stream, true);
    const comments = parsed.filter((m) => m.type === "comment");
    const events = parsed.filter((m) => m.type === "event");

    expect(comments.length).toBeGreaterThanOrEqual(1);
    expect(comments[0]).toEqual({ type: "comment", comment: "keep-alive" });
    expect(events).toHaveLength(2);
  });

  it("gracefully frames mid-stream upstream errors into structured error and done events", async () => {
    async function* failingSource(): AsyncGenerator<SseFrame> {
      yield {
        event: "delta",
        data: { index: 0, content: "partial ", finishReason: null },
      };
      throw new Error("Upstream connection reset by peer");
    }

    const stream = createSseStream(failingSource(), { heartbeatIntervalMs: 0 });
    const parsed = await collectMessages(stream);

    expect(parsed).toHaveLength(3);
    expect(parsed[0]).toMatchObject({
      type: "event",
      event: "delta",
      data: { content: "partial " },
    });
    expect(parsed[1]).toMatchObject({
      type: "event",
      event: "error",
      data: {
        code: "upstream_stream_error",
        message: "Upstream connection reset by peer",
        retryable: true,
      },
    });
    expect(parsed[2]).toMatchObject({
      type: "event",
      event: "done",
      data: { status: "failed" },
    });
  });

  it("sanitizes newlines in SSE comments and formats event strings cleanly", () => {
    expect(formatSseComment("ping\nfake: header")).toBe(": ping fake: header\n\n");
    expect(
      formatSseEvent({
        event: "done",
        id: "end-1",
        data: { status: "completed" },
      }),
    ).toBe('id: end-1\nevent: done\ndata: {"status":"completed"}\n\n');
  });
});
