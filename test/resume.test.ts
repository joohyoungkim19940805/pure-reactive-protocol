import { describe, expect, it, vi } from "vitest";
import { connectWithRuntime, createRuntime, migrateSession } from "../src/core";
import { createMemoryTransportPair, ResumableTransport, ResumeRegistry, type TransportConnection } from "../src/transport";

async function fixture(windowMs = 1500, maxJournalFrames = 512, onInterruption = vi.fn(), legacy = false, reconnectScope?: string) {
  const registry = new ResumeRegistry({ windowMs }, 1);
  const runtime = createRuntime({ compactFrames: true, closeTimeoutMs: 30, liveness: { intervalMs: 2000, timeoutMs: 8000 } });
  let server!: ReturnType<typeof connectWithRuntime>, current!: TransportConnection;
  const link = { dropData: false, dropAck: false, probes: 0, blockProbes: false, badReply: false, offline: false, scope: "alice", delivered: 0, attempts: 0, calls: 0, attachGate: undefined as Promise<void> | undefined, gate: undefined as Promise<void> | undefined };
  const carrier = {
    id: "test",
    ...(reconnectScope ? { reconnectScope } : {}),
    async connect() {
      link.calls++;
      if (link.gate) await link.gate;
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
            if (frame[4] === 3 && link.attachGate) await link.attachGate;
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
  it("shares admission across carriers without delaying other destinations or reviving expired links", async () => {
    vi.useFakeTimers();
    const sessions = await Promise.all(Array.from({ length: 11 }, (_, i) =>
      fixture(1500, 512, vi.fn(), false, i < 10 ? "shared" : "independent")));
    try {
      let release!: () => void;
      const gate = new Promise<void>(resolve => { release = resolve; });
      const shared = sessions.slice(0, 10);
      for (const { link } of shared) link.gate = gate;
      await Promise.all(sessions.map(s => s.cut()));
      await vi.advanceTimersByTimeAsync(200);
      expect(shared.filter(s => s.link.calls === 2)).toHaveLength(1);
      expect(sessions[10]!.client.state).toBe("ready");
      const queued = shared.find(s => s.link.calls === 1)!;
      const closing = queued.client.close();
      await vi.advanceTimersByTimeAsync(50);
      await closing;
      release();
      await vi.advanceTimersByTimeAsync(200);
      expect(queued.link.attempts).toBe(1);
      expect(shared.filter(s => s.client.state === "ready")).toHaveLength(9);
    } finally {
      sessions.forEach(s => s.registry.close());
      vi.useRealTimers();
    }
  });

  it("pipelines bounded attaches after a successful probe without starting more than three dials", async () => {
    vi.useFakeTimers();
    const sessions = await Promise.all(Array.from({ length: 12 }, () =>
      fixture(1500, 512, vi.fn(), false, "pipelined")));
    try {
      let open!: () => void, attach!: () => void;
      const dialGate = new Promise<void>(resolve => { open = resolve; });
      const attachGate = new Promise<void>(resolve => { attach = resolve; });
      for (const { link } of sessions) link.gate = dialGate;
      await Promise.all(sessions.map(s => s.cut()));
      await vi.advanceTimersByTimeAsync(200);
      const first = sessions.filter(s => s.link.calls === 2);
      expect(first).toHaveLength(1);
      let release!: () => void;
      const remaining = new Promise<void>(resolve => { release = resolve; });
      for (const { link } of sessions) {
        if (link.calls === 1) {
          link.gate = remaining;
          link.attachGate = attachGate;
        }
      }
      open();
      await vi.advanceTimersByTimeAsync(1);
      expect(sessions.filter(s => s.link.calls === 2)).toHaveLength(4);
      release();
      await vi.advanceTimersByTimeAsync(1);
      expect(sessions.filter(s => s.link.calls === 2)).toHaveLength(7);
      expect(sessions.filter(s => s.client.state === "ready")).toHaveLength(1);
      attach();
      await vi.advanceTimersByTimeAsync(100);
      expect(sessions.every(s => s.client.state === "ready")).toBe(true);
    } finally {
      sessions.forEach(s => s.registry.close());
      vi.useRealTimers();
    }
  });

  it("coalesces a WebTransport outage while letting isolated origins and cancellations progress", async () => {
    vi.useFakeTimers();
    const registry = new ResumeRegistry();
    const links: TransportConnection[] = [];
    try {
      const dial = (reconnectScope: string) => vi.fn(async () => {
        const [peer, acceptor] = createMemoryTransportPair();
        void registry.accept(acceptor, reconnectScope);
        return peer.connect();
      });
      const shared = dial("shared"), other = dial("other");
      for (const connect of [shared, shared, shared, shared, other]) {
        const reconnectScope = connect === other ? "other" : "shared";
        links.push(await new ResumableTransport({ id: "webtransport", reconnectScope, connect }).connect());
      }
      for (const link of links) link.recovery!.interrupt();
      await vi.advanceTimersByTimeAsync(700);
      expect(other).toHaveBeenCalledTimes(2);
      expect(shared).toHaveBeenCalledTimes(4);
      await links[0]!.close();
      await vi.advanceTimersByTimeAsync(5000);
      expect(shared).toHaveBeenCalledTimes(7);
    } finally {
      for (const link of links) await link.close();
      registry.close();
      vi.useRealTimers();
    }
  });

  it("paces only recovered WebTransport DATA and can cancel a waiting writer", async () => {
    vi.useFakeTimers();
    const registry = new ResumeRegistry();
    const links: TransportConnection[] = [];
    try {
      for (let i = 0; i < 18; i++) {
        const carrier = {
          id: "webtransport", reconnectScope: "burst",
          async connect() {
            const [peer, acceptor] = createMemoryTransportPair();
            void registry.accept(acceptor, "alice");
            return peer.connect();
          }
        };
        links.push(await new ResumableTransport(carrier).connect());
      }
      const lanes = await Promise.all(links.map(link => link.openLane()));
      const data = Uint8Array.of(1);
      await Promise.all(lanes.map(lane => lane.write(data)));
      links.forEach(link => link.recovery!.interrupt());
      await vi.advanceTimersByTimeAsync(5500);
      let written = 0;
      const writes = lanes.map(lane => lane.write(data).then(() => { written++; }));
      const cancelled = expect(writes.pop()).rejects.toThrow();
      await vi.advanceTimersByTimeAsync(1);
      expect(written).toBe(16);
      await links.at(-1)!.close();
      await cancelled;
      await vi.advanceTimersByTimeAsync(24);
      await Promise.all(writes);
      expect(written).toBe(17);
    } finally {
      for (const link of links) await link.close();
      registry.close();
      vi.useRealTimers();
    }
  });

  it("backs off an offline destination and keeps the original recovery deadline", async () => {
    vi.useFakeTimers();
    const sessions = await Promise.all(Array.from({ length: 20 }, () =>
      fixture(1500, 512, vi.fn(), false, "offline")));
    try {
      for (const { link } of sessions) link.offline = true;
      await Promise.all(sessions.map(s => s.cut()));
      await vi.advanceTimersByTimeAsync(1600);
      const attempts = () => sessions.reduce((n, s) => n + s.link.calls - 1, 0);
      const atExpiry = attempts();
      expect(atExpiry).toBeGreaterThan(0);
      expect(atExpiry).toBeLessThan(10);
      await vi.advanceTimersByTimeAsync(5000);
      expect(attempts()).toBe(atExpiry);
    } finally {
      sessions.forEach(s => s.registry.close());
      vi.useRealTimers();
    }
  });

  it("pauses a full input queue and discards a waiting DATA on reattachment", async () => {
    const registry = new ResumeRegistry();
    const [peer, acceptor] = createMemoryTransportPair();
    const accept = registry.accept(acceptor, "alice");
    const raw = await (await peer.connect()).openLane();
    const replies = raw.incoming[Symbol.asyncIterator]();
    await raw.write(Uint8Array.of(80, 82, 83, 49, 1));
    const link = await (await accept)!.connect();
    const token = (await replies.next()).value.slice(5);
    const lane = await link.openLane();
    const input = lane.incoming[Symbol.asyncIterator]();
    const data = (i: number, value = i) => Uint8Array.of(80, 82, 83, 49, 6, 0, 0, 0, 0, 0, 0, 0, i, value);
    for (let i = 1; i <= 64; i++) {
      await raw.write(data(i));
      expect((await replies.next()).value[12]).toBe(i);
    }
    await raw.write(data(65, 99));
    await new Promise(resolve => setTimeout(resolve, 10));
    expect(registry.size).toBe(1);
    const [other, next] = createMemoryTransportPair();
    const replace = registry.accept(next, "alice");
    const resumed = await (await other.connect()).openLane();
    const response = resumed.incoming[Symbol.asyncIterator]();
    await resumed.write(Uint8Array.of(80, 82, 83, 49, 3, ...token, 0, 0, 0, 0, 0, 0, 0, 1, ...new Uint8Array(8)));
    await replace;
    expect((await response.next()).value[20]).toBe(64);
    await resumed.write(data(65));
    await resumed.write(data(66));
    for (let i = 1; i <= 66; i++) expect((await input.next()).value[0]).toBe(i);
    let last = 64;
    while (last < 66) last = (await response.next()).value[12];
    expect(last).toBe(66);
    registry.close();
  });

  it("waits for byte capacity even below 64 frames and never acknowledges the blocked DATA", async () => {
    const registry = new ResumeRegistry({ maxFrameBytes: 32768 });
    try {
      const [peer, acceptor] = createMemoryTransportPair();
      const accept = registry.accept(acceptor, "alice");
      const raw = await (await peer.connect()).openLane();
      const responses = raw.incoming[Symbol.asyncIterator]();
      await raw.write(Uint8Array.of(80, 82, 83, 49, 1));
      const link = await (await accept)!.connect();
      await responses.next();
      const input = (await link.openLane()).incoming[Symbol.asyncIterator]();
      for (let i = 1; i <= 3; i++) {
        const data = new Uint8Array(32768 + 13);
        data.set([80, 82, 83, 49, 6, 0, 0, 0, 0, 0, 0, 0, i, i]);
        await raw.write(data);
        if (i < 3) expect((await responses.next()).value[12]).toBe(i);
      }
      const ack = vi.fn();
      const pending = responses.next().then(item => ack(item.value[12]));
      await new Promise(resolve => setTimeout(resolve, 10));
      expect(ack).not.toHaveBeenCalled();
      expect((await input.next()).value[0]).toBe(1);
      await pending;
      expect(ack).toHaveBeenCalledExactlyOnceWith(3);
      expect((await input.next()).value[0]).toBe(2);
      expect((await input.next()).value[0]).toBe(3);
    } finally { registry.close(); }
  });

  it.each([true, false])("detects a one-way loss with continuing inbound DATA (blocked write %s)", async blocked => {
    vi.useFakeTimers();
    const registry = new ResumeRegistry();
    try {
      const [peer, acceptor] = createMemoryTransportPair();
      let lost = false;
      const accept = registry.accept({ ...acceptor, async connect() {
        const c = await acceptor.connect();
        return { ...c, async openLane() {
          const lane = await c.openLane();
          return { ...lane, write: async (bytes: Uint8Array) => {
            if (!lost) return lane.write(bytes);
            if (blocked) await new Promise<void>(() => {});
          } };
        } };
      } }, "alice");
      const raw = await (await peer.connect()).openLane();
      await raw.write(Uint8Array.of(80, 82, 83, 49, 1));
      const c = await (await accept)!.connect();
      const changes = vi.fn();
      c.recovery!.listen(changes);
      const probes = c.recovery!.probes!;
      probes.enable();
      lost = true;
      for (let i = 1; i <= 5; i++) {
        await raw.write(Uint8Array.of(80, 82, 83, 49, 6, 0, 0, 0, 0, 0, 0, 0, i, i));
        await vi.advanceTimersByTimeAsync(0);
        probes.check(2000, 8000);
        if (i < 5) {
          expect(changes).not.toHaveBeenCalled();
          await vi.advanceTimersByTimeAsync(2000);
        }
      }
      expect(changes).toHaveBeenCalledExactlyOnceWith(true);
    } finally {
      registry.close();
      vi.useRealTimers();
    }
  });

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
