import { describe, expect, it, vi } from "vitest";
import { decodeFrame } from "../src/core/codec";
import { FrameKind } from "../src/core/frame";
import { createRuntime } from "../src/core/runtime";
import { connectWithRuntime } from "../src/core/session";
import { createMemoryTransportPair } from "../src/transport/memory";
import type { ReactiveTransport } from "../src/transport/types";

const dropAfterWelcome = (delegate: ReactiveTransport, onPing?: () => Promise<void>): ReactiveTransport => ({
  id: `silent:${delegate.id}`,
  async connect(signal) {
    const connection = await delegate.connect(signal);
    return {
      ...connection,
      async openLane(requirements) {
        const lane = await connection.openLane(requirements);
        return {
          ...lane,
          write: frame => onPing && decodeFrame(frame).kind === FrameKind.PING ? onPing() : lane.write(frame),
          incoming: {
            async *[Symbol.asyncIterator]() {
              let welcomeSeen = false;
              for await (const raw of lane.incoming) {
                const frame = decodeFrame(raw);
                if (!welcomeSeen) {
                  yield raw;
                  if (frame.kind === FrameKind.WELCOME) welcomeSeen = true;
                }
              }
            }
          }
        };
      }
    };
  }
});

describe("PRP liveness", () => {
  it("keeps one reliable probe outstanding until inbound traffic or the original timeout", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "performance"] });
    try {
      const [left, right] = createMemoryTransportPair();
      const sent = vi.fn(async () => {});
      const [client, server] = await Promise.all([
        connectWithRuntime(dropAfterWelcome(left, sent), createRuntime({ liveness: { intervalMs: 10, timeoutMs: 50 } }), { origin: "initiator" }),
        connectWithRuntime(right, createRuntime(), { origin: "acceptor" })
      ]);
      await vi.advanceTimersByTimeAsync(49);
      expect(sent).toHaveBeenCalledOnce();
      expect(client.state).toBe("ready");
      await vi.advanceTimersByTimeAsync(1);
      expect(client.state).toBe("detached");
      await server.close();
    } finally {
      vi.useRealTimers();
    }
  });

  it("expires a silent peer even while the first PING write is blocked", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "performance"] });
    try {
      const [left, right] = createMemoryTransportPair();
      const blocked = vi.fn(() => new Promise<void>(() => {}));
      const [client, server] = await Promise.all([
        connectWithRuntime(dropAfterWelcome(left, blocked), createRuntime({ liveness: { intervalMs: 10, timeoutMs: 50 } }), { origin: "initiator" }),
        connectWithRuntime(right, createRuntime(), { origin: "acceptor" })
      ]);
      await vi.advanceTimersByTimeAsync(49);
      expect(blocked).toHaveBeenCalledOnce();
      expect(client.state).toBe("ready");
      await vi.advanceTimersByTimeAsync(1);
      expect(client.state).toBe("detached");
      await server.close();
    } finally {
      vi.useRealTimers();
    }
  });

  it("keeps an idle healthy session alive through PING/PONG", async () => {
    const [left, right] = createMemoryTransportPair();
    const runtimeA = createRuntime({ liveness: { intervalMs: 10, timeoutMs: 60 } });
    const runtimeB = createRuntime({ liveness: { intervalMs: 10, timeoutMs: 60 } });
    const [server, client] = await Promise.all([
      connectWithRuntime(right, runtimeB, { origin: "acceptor" }),
      connectWithRuntime(left, runtimeA, { origin: "initiator" })
    ]);
    await new Promise((resolve) => setTimeout(resolve, 90));
    expect(client.state).toBe("ready");
    expect(server.state).toBe("ready");
    await Promise.all([client.close(), server.close()]);
  });

  it("keeps a healthy peer attached after a forward wall clock adjustment", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "performance"] });
    const wall = vi.spyOn(Date, "now");
    try {
      const [left, right] = createMemoryTransportPair();
      const runtime = createRuntime({ liveness: { intervalMs: 10, timeoutMs: 50 } });
      const [client, server] = await Promise.all([
        connectWithRuntime(left, runtime, { origin: "initiator" }),
        connectWithRuntime(right, runtime, { origin: "acceptor" })
      ]);
      wall.mockReturnValue(Date.now() + 9_000);
      await vi.advanceTimersByTimeAsync(100);
      expect([client.state, server.state]).toEqual(["ready", "ready"]);
      await Promise.all([client.close(), server.close()]);
    } finally {
      wall.mockRestore();
      vi.useRealTimers();
    }
  });

  it("detaches a physically-open attachment that becomes silent", async () => {
    const [left, right] = createMemoryTransportPair();
    const runtimeA = createRuntime({ liveness: { intervalMs: 10, timeoutMs: 50 } });
    const runtimeB = createRuntime({ liveness: { intervalMs: 10, timeoutMs: 50 } });
    const [server, client] = await Promise.all([
      connectWithRuntime(right, runtimeB, { origin: "acceptor" }),
      connectWithRuntime(dropAfterWelcome(left), runtimeA, { origin: "initiator" })
    ]);
    await new Promise((resolve) => setTimeout(resolve, 90));
    expect(client.state).toBe("detached");
    await server.close().catch(() => {});
  });

  it("finishes a local close when a preceding carrier write never settles", async () => {
    const [left, right] = createMemoryTransportPair();
    let block = false;
    let started!: () => void;
    const writing = new Promise<void>(resolve => { started = resolve; });
    const transport: ReactiveTransport = {
      id: left.id,
      async connect(signal) {
        const connection = await left.connect(signal);
        return {
          ...connection,
          async openLane(requirements) {
            const lane = await connection.openLane(requirements);
            return {
              ...lane,
              write(frame) {
                if (!block) return lane.write(frame);
                started();
                return new Promise<void>(() => {});
              }
            };
          }
        };
      }
    };
    const [client, server] = await Promise.all([
      connectWithRuntime(transport, createRuntime({ closeTimeoutMs: 25 }), { origin: "initiator" }),
      connectWithRuntime(right, createRuntime(), { origin: "acceptor" })
    ]);
    block = true;
    const send = expect(client.signal()).rejects.toThrow("done");
    await writing;
    const close = client.close("done");
    expect(client.close()).toBe(close);
    await Promise.all([close, send]);
    expect(client.state).toBe("closed");
    await server.close();
  });
});
