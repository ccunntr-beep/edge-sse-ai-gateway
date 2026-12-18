import { describe, expect, it, vi } from "vitest";
import {
  AllProvidersUnavailableError,
  CircuitBreaker,
  createMockProvider,
  FailoverRouter,
} from "../src/providers/circuitBreaker.js";
import type { ChatStreamRequest } from "../src/types.js";

const sampleRequest: ChatStreamRequest = {
  messages: [{ role: "user", content: "Explain edge SSE reliability." }],
};

describe("CircuitBreaker state machine", () => {
  it("transitions CLOSED -> OPEN -> HALF_OPEN -> CLOSED and re-opens on probe failure", () => {
    let clock = 1_000_000;
    const breaker = new CircuitBreaker({
      failureThreshold: 2,
      recoveryTimeoutMs: 10_000,
      halfOpenSuccessThreshold: 1,
      now: () => clock,
    });

    expect(breaker.getState()).toBe("CLOSED");
    expect(breaker.canExecute()).toBe(true);

    breaker.recordFailure();
    expect(breaker.getState()).toBe("CLOSED");

    breaker.recordFailure();
    expect(breaker.getState()).toBe("OPEN");
    expect(breaker.canExecute()).toBe(false);

    // Not enough time elapsed yet
    clock += 9_999;
    expect(breaker.getState()).toBe("OPEN");
    expect(breaker.canExecute()).toBe(false);

    // Recovery window elapsed -> HALF_OPEN
    clock += 1;
    expect(breaker.getState()).toBe("HALF_OPEN");
    expect(breaker.canExecute()).toBe(true);

    // Failed probe trips back to OPEN
    breaker.recordFailure();
    expect(breaker.getState()).toBe("OPEN");
    expect(breaker.canExecute()).toBe(false);

    // After another recovery window, a successful probe closes the circuit
    clock += 10_000;
    expect(breaker.getState()).toBe("HALF_OPEN");
    breaker.recordSuccess();
    expect(breaker.getState()).toBe("CLOSED");
    expect(breaker.getSnapshot().consecutiveFailures).toBe(0);
  });
});

describe("FailoverRouter", () => {
  it("fails over to secondary provider and short-circuits primary once OPEN", async () => {
    let clock = 2_000_000;
    let primaryHealthy = false;
    const primaryCalls = vi.fn();
    const secondaryCalls = vi.fn();

    const primary = createMockProvider({
      name: "primary",
      model: "gpt-4o-mini",
      shouldFail: () => {
        primaryCalls();
        return !primaryHealthy;
      },
    });

    const secondary = createMockProvider({
      name: "secondary",
      model: "claude-3-5-haiku-latest",
      responseTokens: () => {
        secondaryCalls();
        return ["backup-ok"];
      },
    });

    const router = new FailoverRouter({
      providers: [primary, secondary],
      now: () => clock,
      circuitConfig: {
        failureThreshold: 2,
        recoveryTimeoutMs: 15_000,
      },
    });

    // Failure #1 -> failover to secondary, primary stays CLOSED (1/2 failures)
    const r1 = await router.routeStream(sampleRequest, { requestId: "req-1" });
    expect(r1.provider.name).toBe("secondary");
    expect(r1.fallback).toBe(true);
    expect(r1.telemetryHeaders["X-Gateway-Fallback"]).toBe("true");
    expect(r1.telemetryHeaders["X-Gateway-Provider"]).toBe("secondary");
    for await (const _chunk of r1.stream) {
      // drain
    }

    // Failure #2 -> primary circuit trips OPEN, fails over to secondary
    const r2 = await router.routeStream(sampleRequest, { requestId: "req-2" });
    expect(r2.provider.name).toBe("secondary");
    expect(router.getBreaker("primary")?.getState()).toBe("OPEN");
    expect(r2.telemetryHeaders["X-Gateway-Circuit-State"]).toBe(
      "primary:OPEN,secondary:CLOSED",
    );
    for await (const _chunk of r2.stream) {
      // drain
    }
    expect(primaryCalls).toHaveBeenCalledTimes(2);

    // Request #3 while primary is OPEN -> primary is skipped completely (still 2 calls)
    const r3 = await router.routeStream(sampleRequest, { requestId: "req-3" });
    expect(r3.provider.name).toBe("secondary");
    expect(r3.fallback).toBe(true);
    expect(primaryCalls).toHaveBeenCalledTimes(2);
    for await (const _chunk of r3.stream) {
      // drain
    }

    // Advance past recovery timeout & restore primary -> HALF_OPEN probe succeeds -> CLOSED
    clock += 15_000;
    primaryHealthy = true;
    const r4 = await router.routeStream(sampleRequest, { requestId: "req-4" });
    expect(r4.provider.name).toBe("primary");
    expect(r4.fallback).toBe(false);
    expect(r4.telemetryHeaders["X-Gateway-Fallback"]).toBe("false");
    expect(primaryCalls).toHaveBeenCalledTimes(3);
    for await (const _chunk of r4.stream) {
      // drain
    }
    expect(router.getBreaker("primary")?.getState()).toBe("CLOSED");
    expect(secondaryCalls).toHaveBeenCalledTimes(3);
  });

  it("throws AllProvidersUnavailableError when every provider fails", async () => {
    const router = new FailoverRouter({
      providers: [
        createMockProvider({
          name: "primary",
          model: "m1",
          shouldFail: () => true,
        }),
        createMockProvider({
          name: "secondary",
          model: "m2",
          shouldFail: () => true,
        }),
      ],
    });

    await expect(
      router.routeStream(sampleRequest, { requestId: "req-down" }),
    ).rejects.toBeInstanceOf(AllProvidersUnavailableError);
  });
});
