import { deferred, waitWithAbort, type Deferred } from "../core/async-queue";
import { ConnectionLostError, ProtocolViolationError } from "../core/errors";
import { DEFAULT_PROTOCOL_LIMITS } from "../core/limits";
import { IncomingFrameQueue } from "./incoming";
import { RELIABLE_ORDERED_LANE, type ReactiveTransport, type TransportConnection, type TransportLane, type TransportCloseEvent } from "./types";

export type InterruptionReason = "liveness" | "read" | "write" | "migration";

export interface ResumeOptions {
  /** Reports the first event that interrupts the current attachment. */
  readonly onInterruption?: (reason: InterruptionReason) => void;
  readonly windowMs?: number;
  readonly attemptTimeoutMs?: number;
  readonly maxJournalFrames?: number;
  readonly maxJournalBytes?: number;
  readonly maxFrameBytes?: number;
}

function resolve(options: ResumeOptions): Required<ResumeOptions> {
  const limits = {
    windowMs: options.windowMs ?? 30_000,
    attemptTimeoutMs: options.attemptTimeoutMs ?? 5_000,
    maxJournalFrames: options.maxJournalFrames ?? 512,
    maxJournalBytes: options.maxJournalBytes ?? 32 * 1024 * 1024,
    maxFrameBytes: options.maxFrameBytes ?? DEFAULT_PROTOCOL_LIMITS.maxFrameBytes
  };
  for (const [key, value] of Object.entries(limits)) {
    if (!Number.isInteger(value) || value <= 0 || value > 0x7fffffff - 13) throw new RangeError("Invalid resume limit: " + key);
  }
  return { ...limits, onInterruption: options.onInterruption ?? (() => {}) };
}

const START = 1, ACCEPT = 2, RESUME = 3, OK = 4, REJECT = 5, DATA = 6, ACK = 7, PROBE = 8, REPLY = 9;
const magic = 0x50525331; // PRS1
const maxPosition = 0x7fffffffffffffffn;

function record(kind: number, ...fields: (Uint8Array | bigint)[]): Uint8Array {
  const bytes = new Uint8Array(5 + fields.reduce<number>((n, field) => n + (typeof field === "bigint" ? 8 : field.length), 0));
  const view = new DataView(bytes.buffer);
  view.setUint32(0, magic);
  bytes[4] = kind;
  let offset = 5;
  for (const field of fields) {
    if (typeof field === "bigint") { view.setBigUint64(offset, field); offset += 8; }
    else { bytes.set(field, offset); offset += field.length; }
  }
  return bytes;
}

function check(bytes: Uint8Array, kind: number, size: number) {
  if (bytes.length !== size || bytes[4] !== kind || new DataView(bytes.buffer, bytes.byteOffset).getUint32(0) !== magic)
    throw new ProtocolViolationError("Malformed PRS1 record.");
}
function position(bytes: Uint8Array, offset: number) {
  const value = new DataView(bytes.buffer, bytes.byteOffset).getBigUint64(offset);
  if (value > maxPosition) throw new ProtocolViolationError("Invalid PRS1 position.");
  return value;
}

type Wire = {
  connection: TransportConnection;
  lane: TransportLane;
  input: AsyncIterator<Uint8Array>;
  lastInbound: number;
  lastConfirmed: number;
  writingSince?: number | undefined;
  writer?: { scope: string; until: number; wake: WakeWriter };
  waiting?: AbortController | undefined;
  outstanding?: bigint | undefined;
  probe?: Uint8Array | undefined;
  reply?: Uint8Array | undefined;
};
type Entry = { bytes: Uint8Array; written: Deferred<void> };

function release(connection: TransportConnection) {
  void Promise.resolve().then(() => connection.close(undefined, "release PRS1 carrier")).catch(() => {});
}

async function first(wire: Wire, signal: AbortSignal) {
  const next = await waitWithAbort(wire.input.next(), signal);
  if (next.done) throw new ConnectionLostError();
  return next.value;
}

async function handshake<T>(transport: ReactiveTransport, limits: Required<ResumeOptions>, signal: AbortSignal | undefined,
    handle: (wire: Wire, signal: AbortSignal) => Promise<T>): Promise<T> {
  const timeout = new AbortController();
  const timer = setTimeout(() => timeout.abort(new ConnectionLostError("PRS1 handshake timed out.")), limits.attemptTimeoutMs);
  const abort = () => timeout.abort(signal?.reason);
  signal?.addEventListener("abort", abort, { once: true });
  let connection: TransportConnection | undefined;
  try {
    signal?.throwIfAborted();
    const opening = transport.connect(timeout.signal);
    void opening.then(c => { if (timeout.signal.aborted) release(c); }, () => {});
    connection = await waitWithAbort(opening, timeout.signal);
    const lane = await waitWithAbort(connection.openLane({ ...RELIABLE_ORDERED_LANE, maxFrameBytes: Math.max(53, limits.maxFrameBytes + 13) }), timeout.signal);
    return await handle({ connection, lane, input: lane.incoming[Symbol.asyncIterator](), lastInbound: 0, lastConfirmed: 0 }, timeout.signal);
  } catch (error) {
    if (connection) release(connection);
    throw error;
  } finally {
    clearTimeout(timer);
    signal?.removeEventListener("abort", abort);
  }
}

// Per destination, per JS realm. Admission happens before starting the individual
// handshake deadline. The session's recovery clock keeps running in the queue.
type Dial = (connected: () => void) => Promise<void>;
type Attempt = { run: Dial; signal: AbortSignal; cancel: () => void };
const groups = new Map<string | ReactiveTransport, ReconnectGroup>();

class ReconnectGroup {
  private readonly waiting = new Set<Attempt>();
  private active = 0;
  private dialing = 0;
  private failures = 0;
  private healthy = false;
  private pause?: ReturnType<typeof setTimeout> | undefined;

  constructor(private readonly key: string | ReactiveTransport, burstDelay: number) {
    // A wave of WebTransport interruptions usually shares one unreachable
    // path. Let it settle before the first probe spends a handshake attempt.
    if (burstDelay > 500) {
      const probe = () => {
        this.pause = undefined;
        this.drain();
      };
      this.pause = setTimeout(() => {
        if (this.waiting.size < 2) probe();
        else this.pause = setTimeout(probe, burstDelay * (0.9 + Math.random() * 0.1) - 500);
      }, 500);
    }
  }

  enqueue(signal: AbortSignal, run: Dial) {
    const cancel = () => {
      this.waiting.delete(entry);
      if (!this.waiting.size && !this.active && !this.failures) {
        clearTimeout(this.pause);
        this.pause = undefined;
      }
      this.drain();
    };
    const entry = { run, signal, cancel };
    this.waiting.add(entry);
    signal.addEventListener("abort", cancel, { once: true });
    this.drain();
  }

  private drain() {
    if (this.pause !== undefined) return;
    if (!this.active && !this.waiting.size) {
      groups.delete(this.key);
      return;
    }
    for (const entry of this.waiting) {
      // Bound physical handshakes separately from the wait for a durable RESUME_OK.
      // An unreachable destination still gets just one end-to-end attempt.
      if (this.dialing >= 3 || this.active >= (this.healthy ? 6 : 1)) break;
      this.waiting.delete(entry);
      entry.signal.removeEventListener("abort", entry.cancel);
      this.active++;
      this.dialing++;
      let connected = false;
      void entry.run(() => {
        connected = true;
        this.dialing--;
        this.drain();
      }).then(() => {
        this.healthy = true;
        this.failures = 0;
      }, error => {
        if (entry.signal.aborted || error instanceof ProtocolViolationError) return;
        // A fast failure must not immediately admit the entire backlog.
        this.healthy = false;
        this.failures = Math.min(this.failures + 1, 5);
        if (this.pause !== undefined) return;
        this.pause = setTimeout(() => {
          this.pause = undefined;
          this.drain();
        }, 100 * 2 ** (this.failures - 1) * (0.75 + Math.random() * 0.5));
      }).finally(() => {
        if (!connected) this.dialing--;
        this.active--;
        this.drain();
      });
    }
  }
}

function redial(transport: ReactiveTransport, signal: AbortSignal, burstDelay: number, run: Dial) {
  if (signal.aborted) return;
  const key = transport.reconnectScope ?? transport;
  let group = groups.get(key);
  if (!group) groups.set(key, group = new ReconnectGroup(key, burstDelay));
  group.enqueue(signal, run);
}

// Shape only a synchronized wave across independent, recently recovered
// WebTransport connections. The journal keeps ownership of every queued DATA.
type WakeWriter = () => void;
const writersPerTurn = 16, writerTurnMs = 24;
const writers = new Map<string, { active: Set<WakeWriter>; waiting: Set<WakeWriter> }>();

function admitWriter(scope: string, wake: WakeWriter) {
  let group = writers.get(scope);
  if (!group) {
    const active = new Set<WakeWriter>(), waiting = new Set<WakeWriter>();
    group = { active, waiting };
    writers.set(scope, group);
    const tick = () => {
      active.clear();
      if (!waiting.size) {
        writers.delete(scope);
        return;
      }
      for (const next of waiting) {
        waiting.delete(next);
        active.add(next);
        next();
        if (active.size >= writersPerTurn) break;
      }
      setTimeout(tick, writerTurnMs);
    };
    setTimeout(tick, writerTurnMs);
  }
  if (group.active.has(wake)) return true;
  if (group.active.size < writersPerTurn) {
    group.active.add(wake);
    return true;
  }
  group.waiting.add(wake);
  return false;
}

class LogicalConnection implements TransportConnection {
  readonly description = { id: "prp-resume", traits: ["reliable", "ordered"] };
  private readonly terminal = deferred<TransportCloseEvent>();
  readonly closed = this.terminal.promise;
  private readonly incoming: IncomingFrameQueue;
  private readonly journal = new Map<bigint, Entry>();
  private readonly stop = new AbortController();
  private claimed = false;
  private wire?: Wire | undefined;
  private epoch = 0n;
  private received = 0n;
  private confirmed = 0n;
  private highestSent = 0n;
  private last = 0n;
  private journalBytes = 0;
  private cursor = 0n;
  private ackPending = false;
  private lastWasAck = false;
  private sending = false;
  private expiry: ReturnType<typeof setTimeout> | undefined;
  private retry: ReturnType<typeof setTimeout> | undefined;
  private notify?: (paused: boolean) => void;
  private migration: Deferred<void> | undefined;
  private closeReceipt?: { position: bigint; done: Deferred<void> };
  private probesEnabled = false;
  private nextProbe = 1n;
  readonly recovery = {
    probes: {
      enable: () => {
        this.probesEnabled = true;
        if (this.wire) this.wire.lastInbound = this.wire.lastConfirmed = performance.now();
      },
      check: (intervalMs: number, timeoutMs: number) => {
        const wire = this.wire;
        if (!wire || !this.probesEnabled) return;
        // Inbound DATA alone says nothing about the return path.
        const now = performance.now();
        const idle = now - Math.min(wire.lastInbound, wire.lastConfirmed);
        if (idle >= timeoutMs || (wire.writingSince !== undefined && now - wire.writingSince >= timeoutMs))
          this.lost(wire, "liveness");
        else if (idle >= intervalMs && !wire.outstanding) {
          wire.outstanding = this.nextProbe;
          this.nextProbe = this.nextProbe === maxPosition ? 1n : this.nextProbe + 1n;
          wire.probe = record(PROBE, wire.outstanding);
          this.pump();
        }
      }
    },
    awaitCloseReceipt: () => {
      if (!this.wire || this.confirmed === this.last) return Promise.resolve();
      this.closeReceipt ??= { position: this.last, done: deferred<void>() };
      return this.closeReceipt.done.promise;
    },
    migrate: (target: ReactiveTransport) => {
      if (!this.wire || !this.dial || this.migration || this.stop.signal.aborted)
        throw new ConnectionLostError("Cannot migrate an inactive PRS1 connection.");
      const pending = this.migration = deferred<void>();
      this.dial = target;
      this.lost(this.wire, "migration");
      return pending.promise;
    },
    listen: (notify: (paused: boolean) => void) => { this.notify = notify; if (this.expiry !== undefined) notify(true); },
    interrupt: () => { if (this.wire) this.lost(this.wire, "liveness"); }
  };

  constructor(private readonly limits: Required<ResumeOptions>, private readonly token: Uint8Array,
              private dial?: ReactiveTransport, private readonly unregister?: () => void) {
    this.incoming = new IncomingFrameQueue(limits.maxFrameBytes);
  }

  async openLane(requirements = RELIABLE_ORDERED_LANE): Promise<TransportLane> {
    if (this.claimed || requirements.reliability !== "reliable" || requirements.ordering !== "ordered")
      throw new Error("PRS1 exposes one ordered reliable lane.");
    this.claimed = true;
    return { id: "prp-resume", incoming: this.incoming, maxFrameBytes: this.limits.maxFrameBytes,
      write: frame => this.write(frame), close: reason => this.close(undefined, reason) };
  }

  private async write(frame: Uint8Array) {
    if (this.stop.signal.aborted) throw new ConnectionLostError();
    if (!frame.length || frame.length > this.limits.maxFrameBytes || this.last === maxPosition ||
        this.journal.size >= this.limits.maxJournalFrames || frame.length + 13 > this.limits.maxJournalBytes - this.journalBytes) {
      const error = new ConnectionLostError("PRS1 replay budget exhausted.");
      this.end(error);
      throw error;
    }
    const bytes = record(DATA, ++this.last, frame);
    const written = deferred<void>();
    this.journal.set(this.last, { bytes, written });
    this.journalBytes += bytes.length;
    this.pump();
    return written.promise;
  }

  private acknowledge(value: bigint) {
    if (value < this.confirmed || value > this.highestSent) throw new ProtocolViolationError("Invalid PRS1 acknowledgement.");
    while (this.confirmed < value) {
      const entry = this.journal.get(++this.confirmed)!;
      this.journal.delete(this.confirmed);
      this.journalBytes -= entry.bytes.length;
      entry.written.resolve();
    }
    if (this.closeReceipt && this.confirmed >= this.closeReceipt.position) this.closeReceipt.done.resolve();
  }

  private pump() {
    const wire = this.wire;
    if (!wire || this.sending) return;
    // Control records share the physical writer, never a journal position.
    const control = wire.reply ?? wire.probe;
    let entry = control || (this.ackPending && !this.lastWasAck) ? undefined : this.journal.get(this.cursor + 1n);
    const writer = wire.writer;
    if (entry && writer && writer.until > performance.now() && !admitWriter(writer.scope, writer.wake))
      entry = undefined;
    if (!control && !entry && !this.ackPending) return;
    this.sending = true;
    wire.writingSince = performance.now();
    if (wire.reply) wire.reply = undefined;
    else if (wire.probe) wire.probe = undefined;
    else {
      this.lastWasAck = !entry;
      if (entry) {
        this.cursor++;
        if (this.cursor > this.highestSent) this.highestSent = this.cursor;
      } else this.ackPending = false;
    }
    const bytes = control ?? entry?.bytes ?? record(ACK, this.received);
    void Promise.resolve().then(() => {
      if (wire === this.wire) return wire.lane.write(bytes);
    }).then(() => {
      if (wire !== this.wire) return;
      wire.writingSince = undefined;
      entry?.written.resolve();
      this.sending = false;
      this.pump();
    }, () => this.lost(wire, "write"));
  }

  private async read(wire: Wire) {
    try {
      while (wire === this.wire) {
        const next = await wire.input.next();
        if (wire !== this.wire) return;
        if (next.done) break;
        const bytes = next.value;
        if (this.probesEnabled && (bytes[4] === PROBE || bytes[4] === REPLY)) {
          check(bytes, bytes[4], 13);
          const id = new DataView(bytes.buffer, bytes.byteOffset).getBigUint64(5);
          if (!id) throw new ProtocolViolationError("Invalid PRS1 probe.");
          if (bytes[4] === PROBE) {
            if (wire.reply) throw new ProtocolViolationError("Excess PRS1 probes.");
            wire.reply = record(REPLY, id);
            this.pump();
          } else {
            if (wire.outstanding !== id || wire.probe) throw new ProtocolViolationError("Unexpected PRS1 reply.");
            wire.outstanding = undefined;
            wire.lastConfirmed = performance.now();
          }
          wire.lastInbound = performance.now();
        } else if (bytes[4] === ACK) {
          check(bytes, ACK, 13);
          const before = this.confirmed;
          this.acknowledge(position(bytes, 5));
          if (this.confirmed > before) wire.lastConfirmed = performance.now();
        } else {
          check(bytes, DATA, bytes.length);
          if (bytes.length <= 13 || bytes.length > this.limits.maxFrameBytes + 13 || position(bytes, 5) !== this.received + 1n)
            throw new ProtocolViolationError("Invalid PRS1 delivery sequence.");
          wire.lastInbound = performance.now();
          const frame = bytes.slice(13);
          // Keep the position replayable until this exact attachment admits it.
          while (!this.incoming.tryPush(frame)) {
            wire.waiting ??= new AbortController();
            await this.incoming.waitForSpace(wire.waiting.signal);
            if (wire !== this.wire) return;
          }
          this.received++;
          this.ackPending = true;
          this.pump();
        }
      }
    } catch (error) {
      if (wire === this.wire && error instanceof ProtocolViolationError) { this.end(error); return; }
    }
    this.lost(wire, "read");
  }

  private lost(wire: Wire, reason: InterruptionReason) {
    if (wire !== this.wire || this.stop.signal.aborted) return;
    if (wire.writer) writers.get(wire.writer.scope)?.waiting.delete(wire.writer.wake);
    this.wire = undefined;
    wire.waiting?.abort();
    release(wire.connection);
    if (this.closeReceipt) {
      this.closeReceipt.done.resolve();
      return;
    }
    this.expiry = setTimeout(() => this.end(new ConnectionLostError("PRS1 recovery window expired.")), this.limits.windowMs);
    this.notify?.(true);
    if (this.dial) {
      const burstDelay = reason !== "migration" && this.dial.id === "webtransport"
        ? Math.min(this.limits.attemptTimeoutMs, this.limits.windowMs / 6) : 0;
      this.schedule(100, burstDelay);
    }
    try { this.limits.onInterruption(reason); } catch { /* Diagnostics must not disrupt recovery. */ }
  }

  private schedule(delay: number, burstDelay = 0) {
    if (this.stop.signal.aborted) return;
    this.retry = setTimeout(() => redial(this.dial!, this.stop.signal, burstDelay, connected => {
      const epoch = ++this.epoch;
      return handshake(this.dial!, this.limits, this.stop.signal, async (wire, signal) => {
        connected();
        await waitWithAbort(wire.lane.write(record(RESUME, this.token, epoch, this.received)), signal);
        const reply = await first(wire, signal);
        if (reply[4] === REJECT) {
          check(reply, REJECT, 5);
          throw new ProtocolViolationError("PRS1 resume rejected by the target.");
        }
        check(reply, OK, 21);
        if (position(reply, 5) !== epoch) throw new ProtocolViolationError("Stale PRS1 epoch.");
        this.bind(wire, position(reply, 13));
      }).catch(error => {
        if (error instanceof ProtocolViolationError) this.end(error);
        else this.schedule(Math.min(2000, delay * 2));
        throw error;
      });
    }), delay * (0.75 + Math.random() * 0.5));
  }

  async replace(wire: Wire, epoch: bigint, ack: bigint, signal: AbortSignal) {
    if (epoch <= this.epoch || this.stop.signal.aborted || ack < this.confirmed || ack > this.highestSent) throw new ProtocolViolationError("Rejected PRS1 resume.");
    this.epoch = epoch;
    if (this.wire) this.lost(this.wire, "migration");
    await waitWithAbort(wire.lane.write(record(OK, epoch, this.received)), signal);
    if (epoch !== this.epoch) throw new ProtocolViolationError("Superseded PRS1 attachment.");
    this.bind(wire, ack);
  }

  bind(wire: Wire, ack = 0n) {
    this.stop.signal.throwIfAborted();
    this.acknowledge(ack);
    this.cursor = ack;
    wire.lastInbound = wire.lastConfirmed = performance.now();
    if (this.expiry !== undefined && this.dial?.id === "webtransport") {
      const scope = this.dial.reconnectScope;
      if (scope) wire.writer = { scope, until: performance.now() + this.limits.windowMs, wake: () => this.pump() };
    }
    this.wire = wire;
    this.sending = this.ackPending = this.lastWasAck = false;
    clearTimeout(this.expiry);
    this.expiry = undefined;
    this.migration?.resolve();
    this.migration = undefined;
    this.notify?.(false);
    this.pump();
    void this.read(wire);
  }

  close(code?: number, reason?: string) { this.end(undefined, { ...(code === undefined ? {} : { code }), ...(reason ? { reason } : {}) }); }

  private end(error?: Error, event: TransportCloseEvent = {}) {
    if (this.stop.signal.aborted) return;
    this.stop.abort();
    const writer = this.wire?.writer;
    if (writer) writers.get(writer.scope)?.waiting.delete(writer.wake);
    this.closeReceipt?.done.resolve();
    this.migration?.reject(error ?? new ConnectionLostError());
    this.migration = undefined;
    clearTimeout(this.expiry);
    clearTimeout(this.retry);
    this.unregister?.();
    if (this.wire) release(this.wire.connection);
    this.wire = undefined;
    for (const entry of this.journal.values()) entry.written.reject(error ?? new ConnectionLostError());
    this.journal.clear();
    this.incoming.end(error, true);
    this.terminal.resolve(event);
  }
}

/** Use a fresh, authenticated carrier on each dial. PRS1 never falls back to a new logical session. */
export class ResumableTransport implements ReactiveTransport {
  readonly id = "prp-resume";
  private readonly limits: Required<ResumeOptions>;
  constructor(private readonly carrier: ReactiveTransport, options: ResumeOptions = {}) {
    this.limits = resolve(options);
  }
  connect(signal?: AbortSignal): Promise<TransportConnection> {
    return handshake(this.carrier, this.limits, signal, async (wire, deadline) => {
      await waitWithAbort(wire.lane.write(record(START)), deadline);
      const response = await first(wire, deadline);
      check(response, ACCEPT, 37);
      const connection = new LogicalConnection(this.limits, response.slice(5), this.carrier);
      connection.bind(wire);
      return connection;
    });
  }
}

/** Keep one registry per trusted endpoint and pass the authenticated principal as scope. */
export class ResumeRegistry {
  private readonly sessions = new Map<string, LogicalConnection>();
  private readonly limits: Required<ResumeOptions>;
  private readonly stop = new AbortController();
  constructor(options: ResumeOptions = {}, private readonly maxSessions = 1024) {
    this.limits = resolve(options);
    if (!Number.isSafeInteger(maxSessions) || maxSessions <= 0) throw new RangeError("Invalid PRS1 registry capacity.");
  }

  get size() { return this.sessions.size; }

  /** Only new sessions need runtime.accept. A reattachment returns undefined. */
  accept(carrier: ReactiveTransport, scope: string): Promise<ReactiveTransport | undefined> {
    if (!scope.trim()) throw new TypeError("PRS1 requires an authenticated scope.");
    return handshake(carrier, this.limits, this.stop.signal, async (wire, signal) => {
      const request = await first(wire, signal);
      if (request[4] === RESUME) {
        check(request, RESUME, 53);
        const connection = this.sessions.get(scope + ":" + request.slice(5, 37).join(","));
        if (connection) {
          await connection.replace(wire, position(request, 37), position(request, 45), signal);
          return;
        }
      } else {
        check(request, START, 5);
        if (this.size < this.maxSessions) {
          const token = crypto.getRandomValues(new Uint8Array(32));
          const key = scope + ":" + token.join(",");
          const connection = new LogicalConnection(this.limits, token, undefined, () => this.sessions.delete(key));
          this.sessions.set(key, connection);
          try {
            await waitWithAbort(wire.lane.write(record(ACCEPT, token)), signal);
            connection.bind(wire);
            return { id: "prp-resume", connect: async () => connection };
          } catch (error) { connection.close(); throw error; }
        }
      }
      await waitWithAbort(wire.lane.write(record(REJECT)), signal);
      throw new ConnectionLostError("PRS1 resume unavailable.");
    });
  }

  close() {
    this.stop.abort();
    for (const session of this.sessions.values()) session.close();
  }
}
