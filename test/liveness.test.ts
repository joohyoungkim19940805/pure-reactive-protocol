import { describe, expect, it, vi } from "vitest";
import { acceptRSocket, connectRSocket } from "../src/compatibility/rsocket-v1/session";
import { deferred } from "../src/core/async-queue";
import { decodeFrame } from "../src/core/codec";
import { FrameKind } from "../src/core/frame";
import type { ProtocolLimits } from "../src/core/limits";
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

  const reliablePair = async (protocol: "PRP" | "RSocket", limits: Partial<ProtocolLimits> = {}) => {
    const [left, right] = createMemoryTransportPair();
    const connection = await left.connect();
    const lane = await connection.openLane();
    const transport = { ...left, connect: async () => ({ ...connection, openLane: async () => lane }) };
    const [client, server] = protocol === "RSocket"
      ? await Promise.all([connectRSocket(transport), acceptRSocket(right)])
      : await Promise.all([
          connectWithRuntime(transport, createRuntime({ datagrams: false }), { origin: "initiator" }),
          connectWithRuntime(right, createRuntime({ datagrams: false, limits }), { origin: "acceptor" })
        ]);
    return { client, server, connection, lane };
  };

  it.each([
    ["PRP", true], ["PRP", false], ["RSocket", true], ["RSocket", false]
  ] as const)("%s preserves reliable write ordering on detach (carrier already settled: %s)", async (protocol, settled) => {
    const { client, server, connection, lane } = await reliablePair(protocol);
    const started = deferred<void>();
    const blocked = deferred<void>();
    const write = vi.spyOn(lane, "write").mockImplementationOnce(() => {
      started.resolve();
      return blocked.promise;
    });
    const send = client.signal();
    const active = settled
      ? expect(send).resolves.toBeUndefined()
      : expect(send).rejects.toMatchObject({ code: "CONNECTION_LOST" });
    await started.promise;
    const queued = expect(client.signal()).rejects.toMatchObject({ code: "CONNECTION_LOST" });
    await connection.close();
    if (settled) blocked.resolve();
    await Promise.all([active, queued]);
    if (!settled) blocked.reject(new Error("late carrier failure"));
    expect(write).toHaveBeenCalledOnce();
    expect(client.state).toBe("detached");
    await server.close();
  });

  it("aborts the whole PRP send when a continuation stalls and skips the remaining fragments", async () => {
    const { client, server, lane, connection } = await reliablePair("PRP", {
      maxFrameBytes: 96, maxAttributeBytes: 48, maxAttributeIdBytes: 32, maxAttributeValueBytes: 32
    });
    const local = await client.open();
    const remote = (await server[Symbol.asyncIterator]().next()).value!;
    await remote.request(1);
    const started = deferred<void>();
    const blocked = deferred<void>();
    const write = vi.spyOn(lane, "write").mockResolvedValueOnce(undefined).mockImplementationOnce(() => {
      started.resolve();
      return blocked.promise;
    });
    const active = expect(local.send(new Uint8Array(1024))).rejects.toMatchObject({ code: "CONNECTION_LOST" });
    await started.promise;
    const queued = expect(client.signal()).rejects.toMatchObject({ code: "CONNECTION_LOST" });
    await connection.close();
    await Promise.all([active, queued]);
    blocked.resolve();
    await server.close();
    expect(write).toHaveBeenCalledTimes(2);
  });

  it.each(["PRP", "RSocket"] as const)("%s serializes writes without per-frame abort listeners or races", async protocol => {
    const { client, server, lane } = await reliablePair(protocol);
    const started = deferred<void>();
    const first = deferred<void>();
    const write = vi.spyOn(lane, "write").mockImplementationOnce(() => {
      started.resolve();
      return first.promise;
    }).mockResolvedValue(undefined);
    const listen = vi.spyOn(AbortSignal.prototype, "addEventListener");
    const race = vi.spyOn(Promise, "race");
    try {
      const sends = Array.from({ length: 16 }, () => client.signal());
      await started.promise;
      expect(write).toHaveBeenCalledOnce();
      first.resolve();
      await Promise.all(sends);
      expect(write).toHaveBeenCalledTimes(sends.length);
      expect(listen).not.toHaveBeenCalled();
      expect(race).not.toHaveBeenCalled();
    } finally {
      first.resolve();
      listen.mockRestore();
      race.mockRestore();
      write.mockRestore();
      await Promise.all([client.close(), server.close()]);
    }
  });

  it.each(["PRP", "RSocket"] as const)("%s rejects queued sends after a synchronous carrier failure", async protocol => {
    const { client, server, lane } = await reliablePair(protocol);
    const write = vi.spyOn(lane, "write").mockImplementationOnce(() => { throw new Error("broken carrier"); });
    const sends = await Promise.allSettled([client.signal(), client.signal()]);
    expect(sends).toMatchObject([
      { status: "rejected", reason: { code: "CONNECTION_LOST", message: "broken carrier" } },
      { status: "rejected", reason: { code: "CONNECTION_LOST" } }
    ]);
    expect(write).toHaveBeenCalledOnce();
    expect(client.state).toBe("detached");
    await server.close();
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
