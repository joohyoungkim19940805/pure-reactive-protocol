import { describe, expect, it, vi } from "vitest";
import { connectWithRuntime, createRuntime, migrateSession } from "../src/core";
import { createMemoryTransportPair, ResumableTransport, ResumeRegistry, type TransportConnection } from "../src/transport";

async function fixture(windowMs = 1500, maxJournalFrames = 512, onInterruption = vi.fn(), legacy = false) {
  const registry = new ResumeRegistry({ windowMs }, 1);
  const runtime = createRuntime({ compactFrames: true, closeTimeoutMs: 30, liveness: { intervalMs: 2000, timeoutMs: 8000 } });
  let server!: ReturnType<typeof connectWithRuntime>, current!: TransportConnection;
  const link = { dropData: false, dropAck: false, probes: 0, blockProbes: false, badReply: false, offline: false, scope: "alice", delivered: 0, attempts: 0 };
  const carrier = {
    id: "test",
    async connect() {
      if (link.offline) throw new Error("offline");
      link.attempts++;
      const [left, right] = createMemoryTransportPair();
      void registry.accept(right, link.scope).then(transport => {
        if (transport) server = connectWithRuntime(transport, runtime, { origin: "acceptor" });
      }, () => {});
      const connection = current = await left.connect();
      return {
        ...connection,
        async openLane() {
          const lane = await connection.openLane();
          return { ...lane, write: async (frame: Uint8Array) => {
            if (frame[4] === 8 || frame[4] === 9) {
              link.probes++;
              if (link.blockProbes) return new Promise<void>(() => {});
              if (link.badReply) { frame[4] = 9; frame.fill(0, 5); }
            }
            if (frame[4] === 6) {
              if (link.dropData) return;
              link.delivered++;
            }
            if (link.dropAck && frame[4] === 7) return;
            return lane.write(frame);
          } };
        }
      };
    }
  };
  const resumable = new ResumableTransport(carrier, { windowMs, maxJournalFrames, onInterruption });
  const client = await connectWithRuntime(legacy ? {
    id: resumable.id,
    async connect(signal?: AbortSignal) {
      const connection = await resumable.connect(signal);
      // A pre-extension runtime offers resume v1 without the probe capability.
      delete (connection.recovery as { probes?: unknown }).probes;
      return connection;
    }
  } : resumable, runtime, { origin: "initiator" });
  return { client, server: await server, registry, link, carrier, cut: () => current.close() };
}

describe("native PRS1", () => {
  it("keeps attachment probes out of the journal even when receipts stop", async () => {
    vi.useFakeTimers();
    try {
      const { client, server, registry, link } = await fixture(1500, 2);
      expect(client.supports("prp.core.resume.probes")).toBe(true);
      link.dropAck = true;
      const delivered = link.delivered;
      await vi.advanceTimersByTimeAsync(24_000);
      expect(link.probes).toBeGreaterThan(4);
      expect(link.delivered).toBe(delivered);
      expect([client.state, server.state]).toEqual(["ready", "ready"]);
      registry.close();
    } finally { vi.useRealTimers(); }
  });

  it("still interrupts a silent attachment at eight seconds with a blocked probe write", async () => {
    vi.useFakeTimers();
    try {
      const { server, registry, link } = await fixture();
      link.blockProbes = true;
      link.offline = true;
      await vi.advanceTimersByTimeAsync(7999);
      expect(server.state).toBe("ready");
      await vi.advanceTimersByTimeAsync(1);
      expect(server.state).toBe("resuming");
      expect(link.probes).toBe(1);
      registry.close();
    } finally { vi.useRealTimers(); }
  });

  it("rejects a zero probe reply and never counts it as peer activity", async () => {
    vi.useFakeTimers();
    try {
      const { server, registry, link } = await fixture();
      link.badReply = true;
      await vi.advanceTimersByTimeAsync(4100);
      expect(server.state).toBe("detached");
      expect(registry.size).toBe(0);
    } finally { vi.useRealTimers(); }
  });

  it("keeps the journaled PRP ping path when only one endpoint supports probes", async () => {
    vi.useFakeTimers();
    try {
      const { client, registry, link } = await fixture(1500, 512, vi.fn(), true);
      const delivered = link.delivered;
      await vi.advanceTimersByTimeAsync(12_000);
      expect(client.supports("prp.core.resume.probes")).toBe(false);
      expect(client.state).toBe("ready");
      expect(link.probes).toBe(0);
      expect(link.delivered).toBeGreaterThan(delivered);
      registry.close();
    } finally { vi.useRealTimers(); }
  });

  it("reports the first interruption per attachment even when a listener throws", async () => {
    const listener = vi.fn(() => { throw new Error("observer"); });
    const { client, registry, carrier, cut } = await fixture(3000, 512, listener);
    try {
      await migrateSession(client, carrier);
      await cut();
      await vi.waitFor(() => expect(listener.mock.calls).toEqual([["migration"], ["read"]]));
      await vi.waitFor(() => expect(client.state).toBe("ready"));
    } finally {
      await client.close();
      registry.close();
    }
  });
  it("finishes an acknowledged CLOSE without waiting for the timer", async () => {
    const { client, registry } = await fixture();
    vi.useFakeTimers();
    try {
      let closed = false;
      void client.close().then(() => { closed = true; });
      await vi.advanceTimersByTimeAsync(0);
      expect(closed).toBe(true);
      expect(registry.size).toBe(0);
    } finally {
      registry.close();
      vi.useRealTimers();
    }
  });

  it("keeps the carrier open for the CLOSE receipt within the existing deadline", async () => {
    const { client, registry, link } = await fixture();
    link.dropData = true;
    vi.useFakeTimers();
    try {
      let done = false;
      const closing = client.close().then(() => { done = true; });
      await vi.advanceTimersByTimeAsync(29);
      expect(done).toBe(false);
      await vi.advanceTimersByTimeAsync(1);
      await closing;
      expect(client.state).toBe("closed");
    } finally {
      registry.close();
      vi.useRealTimers();
    }
  });

  it("does not redial a carrier that ends while waiting for the final receipt", async () => {
    const { client, registry, link, cut } = await fixture();
    link.dropData = true;
    const states: string[] = [];
    client.onStateChange(state => states.push(state));
    vi.useFakeTimers();
    try {
      const closing = client.close();
      await vi.advanceTimersByTimeAsync(0);
      await cut();
      await vi.advanceTimersByTimeAsync(0);
      expect(client.state).toBe("closed");
      expect(states).not.toContain("resuming");
      await closing;
    } finally {
      registry.close();
      vi.useRealTimers();
    }
  });

  it("moves one initiator to a new carrier and keeps it for later redials", async () => {
    const { client, server, carrier, registry, cut } = await fixture();
    const target = { id: "secondary", connect: vi.fn(carrier.connect) };
    const states: string[] = [];
    client.onStateChange(state => states.push(state));
    await expect(migrateSession(server, target)).rejects.toThrow(/initiator/);
    const moving = migrateSession(client, target);
    await expect(migrateSession(client, target)).rejects.toThrow(/ready/);
    await moving;
    expect(client.sessionId).toBe(server.sessionId);
    await cut();
    await vi.waitFor(() => expect(states).toEqual(["resuming", "ready", "resuming", "ready"]));
    expect(target.connect).toHaveBeenCalledTimes(2);
    await client.close();
    registry.close();
  });

  it("never starts a fresh session when the new endpoint rejects the token", async () => {
    const { client, carrier, registry, link } = await fixture();
    link.scope = "bob";
    await expect(migrateSession(client, carrier)).rejects.toThrow(/resume rejected/);
    await vi.waitFor(() => expect(client.state).toBe("detached"));
    expect(link.attempts).toBe(2);
    registry.close();
  });

  it("replays a missing DATA, suppresses an acknowledged delivery with a lost ACK and keeps demand on both halves", async () => {
    const { client, server, registry, link, cut } = await fixture();
    expect(client.supports("prp.core.resume")).toBe(true);
    expect(client.maxDatagramBytes).toBe(0);
    const states: string[] = [];
    client.onStateChange(state => states.push(state));
    const a = await client.open();
    const b = (await server[Symbol.asyncIterator]().next()).value!;
    const fromServer = a[Symbol.asyncIterator](), fromClient = b[Symbol.asyncIterator]();
    await Promise.all([a.request(2), b.request(1)]);
    link.dropData = link.dropAck = true;
    await a.send(Uint8Array.of(1));
    const blocked = a.send(Uint8Array.of(2));
    await b.send(Uint8Array.of(3));
    expect((await fromServer.next()).value.data).toEqual(Uint8Array.of(3));
    link.dropData = link.dropAck = false;
    await cut();
    await vi.waitFor(() => expect(states).toEqual(["resuming", "ready"]));
    expect((await fromClient.next()).value.data).toEqual(Uint8Array.of(1));
    expect(a.id).toBe(b.id);
    await b.request(1);
    await blocked;
    expect((await fromClient.next()).value.data).toEqual(Uint8Array.of(2));
    await b.send(Uint8Array.of(4));
    expect((await fromServer.next()).value.data).toEqual(Uint8Array.of(4));
    await Promise.all([a.complete(), b.complete()]);
    expect((await fromServer.next()).done).toBe(true);
    expect((await fromClient.next()).done).toBe(true);
    await client.close();
    await vi.waitFor(() => expect(registry.size).toBe(0));
    registry.close();
  });

  it("preserves the cumulative receipt across repeated transfers while ACKs are lost", async () => {
    const { client, server, registry, link, carrier } = await fixture(3000);
    const stream = await client.open();
    const peer = (await server[Symbol.asyncIterator]().next()).value!;
    const replies = stream[Symbol.asyncIterator]();
    const id = client.sessionId;
    try {
      await stream.request(40);
      link.dropAck = true;
      for (let i = 0; i < 40; i++) {
        await peer.send(Uint8Array.of(i));
        expect((await replies.next()).value.data).toEqual(Uint8Array.of(i));
        if (i % 10 === 9) {
          await migrateSession(client, carrier);
          expect(client.sessionId).toBe(id);
          expect(registry.size).toBe(1);
        }
      }
      link.dropAck = false;
      await peer.complete();
      expect((await replies.next()).done).toBe(true);
      await stream.complete();
    } finally {
      await client.close();
      registry.close();
    }
  });

  it("expires offline sessions and pending demand without creating a fresh session", async () => {
    const { client, server, registry, link, cut } = await fixture(160);
    const stream = await client.open();
    const pending = expect(stream.send(Uint8Array.of(1))).rejects.toThrow();
    link.offline = true;
    await cut();
    await vi.waitFor(() => expect([client.state, server.state]).toEqual(["detached", "detached"]));
    await pending;
    expect(registry.size).toBe(0);
    registry.close();
  });

  it("fails closed when an unacknowledged frame fills the journal", async () => {
    const { client, registry, link } = await fixture(1500, 2);
    link.dropData = true;
    await client.signal();
    await client.signal();
    await expect(client.signal()).rejects.toThrow(/budget/);
    expect(client.state).toBe("detached");
    registry.close();
  });

  it("cancels recovery on explicit close", async () => {
    const { client, registry, link, cut } = await fixture();
    link.offline = true;
    await cut();
    await vi.waitFor(() => expect(client.state).toBe("resuming"));
    await client.close();
    link.offline = false;
    await new Promise(resolve => setTimeout(resolve, 180));
    expect(client.state).toBe("closed");
    expect(link.attempts).toBe(1);
    registry.close();
  });

  it("rejects a changed principal without starting a second session", async () => {
    const { client, registry, link, cut } = await fixture();
    link.scope = "bob";
    await cut();
    await vi.waitFor(() => expect(client.state).toBe("detached"));
    expect(link.attempts).toBe(2);
    registry.close();
  });
});
