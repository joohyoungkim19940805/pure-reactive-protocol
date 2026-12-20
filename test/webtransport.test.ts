import { describe, expect, it, vi } from "vitest";
import { connect } from "../src/core/session";
import { deferred } from "../src/core/async-queue";
import { PassThrough } from "node:stream";
import { NodeDuplexTransport } from "../src/node/duplex";
import { RSocketNodeDuplexTransport } from "../src/compatibility/rsocket-v1/node";
import { ByteStreamTransport } from "../src/transport/byte-stream";
import { RSocketByteStreamTransport } from "../src/compatibility/rsocket-v1/transport";
import { RSocketProtocolError } from "../src/compatibility/rsocket-v1/codec";
import { ProtocolViolationError } from "../src/core/errors";
import { RSocketWebTransportTransport } from "../src/compatibility/rsocket-v1/webtransport";
import { encodeRSocketLengthPrefixedFrame, RSocketLengthPrefixedDecoder } from "../src/compatibility/rsocket-v1/framing";
import { BEST_EFFORT_UNORDERED_LANE, RELIABLE_ORDERED_LANE } from "../src/transport/types";
import { encodeLengthPrefixedFrame, LengthPrefixedFrameDecoder } from "../src/transport/framing";
import { WebTransportTransport } from "../src/transport/webtransport";

it("closes the physical endpoint even when the Web Streams sink never completes a write", async () => {
  const started = deferred<void>();
  const close = vi.fn();
  const connection = await ByteStreamTransport.from({
    readable: new ReadableStream<Uint8Array>(),
    writable: new WritableStream<Uint8Array>({ write() {
      started.resolve();
      return new Promise<void>(() => {});
    } }),
    close
  }, { id: "blocked" }).connect();
  const lane = await connection.openLane();
  const write = expect(lane.write(Uint8Array.of(1))).rejects.toThrow("stalled");
  await started.promise;
  await connection.close(undefined, "stalled");
  await write;
  expect(close).toHaveBeenCalledExactlyOnceWith("stalled");
  expect(await connection.closed).toEqual({ reason: "stalled" });
});

it.each([NodeDuplexTransport, RSocketNodeDuplexTransport])("disposes a blocked $name writer before the peer drains", async Transport => {
  const stream = new PassThrough({ highWaterMark: 1 });
  const connection = await Transport.from(stream, { id: "blocked" }).connect();
  const lane = await connection.openLane();
  stream.pause();
  const write = lane.write(new Uint8Array(1024)).catch(() => {});
  expect(stream.writableLength).toBeGreaterThan(0);
  await connection.close();
  expect(stream.destroyed).toBe(true);
  await connection.closed;
  void write;
});

class MockWebTransport {
  static last: MockWebTransport | undefined;
  readonly ready = Promise.resolve();
  readonly closed = new Promise<WebTransportCloseInfo>(() => {});
  readonly writes: Uint8Array[] = [];
  readonly datagramWrites: Uint8Array[] = [];
  closeInfo: WebTransportCloseInfo | undefined;
  private controller!: ReadableStreamDefaultController<Uint8Array>;
  private datagramController!: ReadableStreamDefaultController<Uint8Array>;
  private readonly readable = new ReadableStream<Uint8Array>({ start: (controller) => { this.controller = controller; } });
  private readonly writable = new WritableStream<Uint8Array>({ write: (chunk) => { this.writes.push(chunk.slice()); } });
  readonly datagrams = {
    maxDatagramSize: 1200,
    incomingHighWaterMark: 1,
    incomingMaxAge: null,
    outgoingHighWaterMark: 1,
    outgoingMaxAge: null,
    readable: new ReadableStream<Uint8Array>({ start: (controller) => { this.datagramController = controller; } }),
    writable: new WritableStream<Uint8Array>({ write: (chunk) => { this.datagramWrites.push(chunk.slice()); } })
  } as WebTransportDatagramDuplexStream;

  constructor(_url: string | URL, _options?: WebTransportOptions) { MockWebTransport.last = this; }

  async createBidirectionalStream(): Promise<WebTransportBidirectionalStream> {
    return { readable: this.readable, writable: this.writable };
  }

  push(chunk: Uint8Array): void { this.controller.enqueue(chunk); }
  finishIncoming(): void { this.controller.close(); }
  pushDatagram(chunk: Uint8Array): void { this.datagramController.enqueue(chunk); }
  close(closeInfo?: WebTransportCloseInfo): void { this.closeInfo = closeInfo; }
}

const mockCtor = MockWebTransport as unknown as typeof WebTransport;

describe.each([
  { name: "PRP", Decoder: LengthPrefixedFrameDecoder, encode: encodeLengthPrefixedFrame, ErrorType: ProtocolViolationError },
  { name: "RSocket", Decoder: RSocketLengthPrefixedDecoder, encode: encodeRSocketLengthPrefixedFrame, ErrorType: RSocketProtocolError }
])("$name decoder EOF", ({ Decoder, encode, ErrorType }) => {
  it("accepts empty and complete streams and rejects a partial prefix or body at every offset", () => {
    const encoded = encode(Uint8Array.of(1, 2, 3, 4));
    for (let length = 0; length <= encoded.length; length++) {
      const decoder = new Decoder();
      for (const byte of encoded.subarray(0, length)) decoder.push(Uint8Array.of(byte));
      if (length === 0 || length === encoded.length) expect(() => decoder.finish()).not.toThrow();
      else expect(() => decoder.finish()).toThrow(ErrorType);
    }
  });
});

const webStreams = async (rsocket: boolean) => {
  let controller!: ReadableStreamDefaultController<Uint8Array>;
  const readable = new ReadableStream<Uint8Array>({ start(c) { controller = c; } });
  const Transport = rsocket ? RSocketByteStreamTransport : ByteStreamTransport;
  const connection = await Transport.from({ readable, writable: new WritableStream() }, { id: "test" }).connect();
  return { connection, push: (chunk: Uint8Array) => controller.enqueue(chunk), end: () => controller.close() };
};

const nodeStreams = async (rsocket: boolean) => {
  const stream = new PassThrough();
  const Transport = rsocket ? RSocketNodeDuplexTransport : NodeDuplexTransport;
  const connection = await Transport.from(stream, { id: "test" }).connect();
  return { connection, push: (chunk: Uint8Array) => stream.write(chunk), end: () => stream.end() };
};

const webTransport = async (rsocket: boolean) => {
  const Transport = rsocket ? RSocketWebTransportTransport : WebTransportTransport;
  const connection = await new Transport("https://localhost/prp", { webTransportCtor: mockCtor }).connect();
  const endpoint = MockWebTransport.last!;
  return { connection, push: (chunk: Uint8Array) => endpoint.push(chunk), end: () => endpoint.finishIncoming() };
};

describe.each([
  { name: "Web Streams", open: webStreams }, { name: "Node duplex", open: nodeStreams }, { name: "WebTransport", open: webTransport }
])("$name framed input", ({ open }) => {
  describe.each([
    { name: "PRP", rsocket: false, encode: encodeLengthPrefixedFrame, ErrorType: ProtocolViolationError },
    { name: "RSocket", rsocket: true, encode: encodeRSocketLengthPrefixedFrame, ErrorType: RSocketProtocolError }
  ])("$name", ({ rsocket, encode, ErrorType }) => {
    const data = Uint8Array.of(1, 2, 3);
    const frame = encode(data);

    it("delivers a complete frame before reporting a truncated next frame", async () => {
      const { connection, push, end } = await open(rsocket);
      const lane = await connection.openLane();
      const input = lane.incoming[Symbol.asyncIterator]();
      push(Uint8Array.from([...frame, ...frame.subarray(0, -data.length)]));
      end();
      await expect(input.next()).resolves.toEqual({ value: data, done: false });
      await expect(input.next()).rejects.toBeInstanceOf(ErrorType);
      await connection.close();
    });

    it("completes normally at a frame boundary", async () => {
      const { connection, push, end } = await open(rsocket);
      const lane = await connection.openLane();
      const input = lane.incoming[Symbol.asyncIterator]();
      push(frame);
      end();
      await expect(input.next()).resolves.toEqual({ value: data, done: false });
      await expect(input.next()).resolves.toMatchObject({ done: true });
      await connection.close();
    });

    it("keeps local cancellation clean with a pending partial frame", async () => {
      const { connection, push } = await open(rsocket);
      const lane = await connection.openLane();
      const input = lane.incoming[Symbol.asyncIterator]();
      push(Uint8Array.from([...frame, ...frame.subarray(0, -1)]));
      await expect(input.next()).resolves.toEqual({ value: data, done: false });
      await connection.close(undefined, "cancelled");
      await expect(input.next()).resolves.toMatchObject({ done: true });
    });
  });
});

describe("WebTransport carriers", () => {
  it("uses PRP unsigned 32-bit framing without claiming native multiplexing", async () => {
    const connection = await new WebTransportTransport("https://localhost/prp", { webTransportCtor: mockCtor }).connect();
    const lane = await connection.openLane({ ...RELIABLE_ORDERED_LANE, maxFrameBytes: 1024 });
    const mock = MockWebTransport.last!;
    const frame = Uint8Array.of(1, 2, 3, 4);

    await lane.write(frame);
    expect(new LengthPrefixedFrameDecoder(1024).push(mock.writes[0]!)).toEqual([frame]);
    expect(connection.description.traits).toContain("single-bidirectional-stream");
    expect(connection.description.traits).not.toContain("native-multiplexing");

    const next = lane.incoming[Symbol.asyncIterator]().next();
    mock.push(Uint8Array.of(0, 0));
    mock.push(Uint8Array.of(0, 4, 1, 2, 3, 4));
    await expect(next).resolves.toEqual({ done: false, value: frame });
    await connection.close(undefined, "done");
    expect(mock.closeInfo).toEqual({ reason: "done" });
  });

  it("maps the PRP best-effort lane directly to WebTransport datagrams", async () => {
    const connection = await new WebTransportTransport("https://localhost/prp", { webTransportCtor: mockCtor }).connect();
    expect(connection.supportsLane?.(BEST_EFFORT_UNORDERED_LANE)).toBe(true);
    const lane = await connection.openLane({ ...BEST_EFFORT_UNORDERED_LANE, maxFrameBytes: 1000 });
    const mock = MockWebTransport.last!;
    const frame = Uint8Array.of(5, 4, 3, 2, 1);

    expect(lane.maxFrameBytes).toBe(1000);
    await lane.write(frame);
    expect(mock.datagramWrites).toEqual([frame]);

    const next = lane.incoming[Symbol.asyncIterator]().next();
    mock.pushDatagram(frame);
    await expect(next).resolves.toEqual({ done: false, value: frame });
    await connection.close(undefined, "done");
  });

  it("uses RSocket 24-bit framing over the same WebTransport endpoint", async () => {
    const connection = await new RSocketWebTransportTransport("https://localhost/rsocket", { webTransportCtor: mockCtor }).connect();
    const lane = await connection.openLane({ ...RELIABLE_ORDERED_LANE, maxFrameBytes: 1024 });
    const mock = MockWebTransport.last!;
    const frame = Uint8Array.of(9, 8, 7);

    await lane.write(frame);
    expect(new RSocketLengthPrefixedDecoder(1024).push(mock.writes[0]!)).toEqual([frame]);

    const next = lane.incoming[Symbol.asyncIterator]().next();
    mock.push(Uint8Array.of(0));
    mock.push(Uint8Array.of(0, 3, 9, 8, 7));
    await expect(next).resolves.toEqual({ done: false, value: frame });
    await connection.close(undefined, "done");
  });

  it.each([
    { name: "native", Transport: WebTransportTransport },
    { name: "RSocket", Transport: RSocketWebTransportTransport }
  ])(
    "$name preserves the timeout reason when closing a pending browser handshake",
    async ({ Transport }) => {
      const handshake = deferred<void>();
      const close = vi.fn(() => handshake.reject(new DOMException("close() is called while connecting.", "WebTransportError")));
      class PendingWebTransport extends MockWebTransport {
        override readonly ready = handshake.promise;
        override close = close;
      }
      const controller = new AbortController();
      const reason = new DOMException("opening timed out", "TimeoutError");
      const connected = new Transport("https://localhost/prp", {
        webTransportCtor: PendingWebTransport as unknown as typeof WebTransport
      }).connect(controller.signal);

      controller.abort(reason);
      await expect(connected).rejects.toBe(reason);
      expect(close).toHaveBeenCalledTimes(1);
    }
  );
});

describe.each([
  { name: "native", Transport: WebTransportTransport },
  { name: "RSocket", Transport: RSocketWebTransportTransport }
])("$name WebTransport opening retries", ({ Transport }) => {
  it("uses one connection by default and retries only before ready when opted in", async () => {
    let attempts = 0;
    const close = vi.fn();
    const error = new DOMException("Opening handshake failed.", "WebTransportError");
    class Flaky extends MockWebTransport {
      override readonly ready = ++attempts < 3 ? Promise.reject(error) : Promise.resolve();
      override close = close;
    }
    const webTransportCtor = Flaky as unknown as typeof WebTransport;
    await expect(new Transport("https://localhost/", { webTransportCtor }).connect()).rejects.toBe(error);
    expect(attempts).toBe(1);
    const connection = await new Transport("https://localhost/", { webTransportCtor, handshakeRetries: 1 }).connect();
    expect(attempts).toBe(3);
    expect(close).toHaveBeenCalledTimes(2);
    await connection.close();
  });

  it("stops at the configured bound and never retries permission errors", async () => {
    let error = new DOMException("handshake failed", "WebTransportError");
    const close = vi.fn();
    class Failed extends MockWebTransport {
      override readonly ready = Promise.reject(error);
      override close = close;
    }
    const transport = new Transport("https://localhost/", {
      webTransportCtor: Failed as unknown as typeof WebTransport, handshakeRetries: 1
    });
    await expect(transport.connect()).rejects.toBe(error);
    expect(close).toHaveBeenCalledTimes(2);
    error = new DOMException("denied", "SecurityError");
    await expect(transport.connect()).rejects.toBe(error);
    expect(close).toHaveBeenCalledTimes(3);
  });

  it("does not launch a doomed second handshake after a slow failure under a shared deadline", async () => {
    vi.useFakeTimers();
    try {
      const failed = deferred<void>();
      const close = vi.fn();
      const opening = vi.fn(() => failed.promise);
      class SlowFailure extends MockWebTransport {
        override readonly ready = opening();
        override close = close;
      }
      const transport = new Transport("https://localhost/", {
        webTransportCtor: SlowFailure as unknown as typeof WebTransport, handshakeRetries: 2
      });
      const controller = new AbortController();
      const timeout = new Error("outer PRS1 deadline");
      const result = expect(transport.connect(controller.signal)).rejects.toBe(timeout);
      setTimeout(() => controller.abort(timeout), 5000);
      await vi.advanceTimersByTimeAsync(4000);
      failed.reject(new DOMException("slow handshake", "WebTransportError"));
      await vi.advanceTimersByTimeAsync(5000);
      await result;
      expect(opening).toHaveBeenCalledTimes(1);
      expect(close).toHaveBeenCalledTimes(1);
    } finally {
      vi.useRealTimers();
    }
  });

  it("cancels the backoff without creating another carrier", async () => {
    const closed = deferred<void>();
    const close = vi.fn(() => closed.resolve());
    class Failed extends MockWebTransport {
      override readonly ready = Promise.reject(new DOMException("Failed", "WebTransportError"));
      override close = close;
    }
    const controller = new AbortController();
    const opening = new Transport("https://localhost/", {
      webTransportCtor: Failed as unknown as typeof WebTransport, handshakeRetries: 2
    }).connect(controller.signal);
    await closed.promise;
    controller.abort();
    await expect(opening).rejects.toBe(controller.signal.reason);
    expect(close).toHaveBeenCalledTimes(1);
  });
});

describe("native WebTransport shutdown", () => {
  it("aborts a native attachment while its first stream is opening and releases a late stream", async () => {
    const started = deferred<void>();
    const opening = deferred<WebTransportBidirectionalStream>();
    const cancelled = deferred<void>();
    const aborted = deferred<void>();
    const closed = vi.fn();
    class PendingStream extends MockWebTransport {
      override createBidirectionalStream() { started.resolve(); return opening.promise; }
      override close() { closed(); }
    }
    const controller = new AbortController();
    const session = connect(new WebTransportTransport("https://localhost/prp", {
      webTransportCtor: PendingStream as unknown as typeof WebTransport
    }), { signal: controller.signal });
    await started.promise;
    const reason = new Error("cancel stream creation");
    controller.abort(reason);
    await expect(session).rejects.toBe(reason);
    expect(closed).toHaveBeenCalledTimes(1);
    opening.resolve({
      readable: new ReadableStream({ cancel: () => cancelled.resolve() }),
      writable: new WritableStream({ abort: () => aborted.resolve() })
    });
    await Promise.all([cancelled.promise, aborted.promise]);
    expect(closed).toHaveBeenCalledTimes(1);
  });

  it.each([RELIABLE_ORDERED_LANE, BEST_EFFORT_UNORDERED_LANE])(
    "closes the carrier and settles a pending $reliability write", async (requirements) => {
      let started!: () => void;
      const pending = new Promise<void>((resolve) => { started = resolve; });
      let closeCount = 0;
      class BackpressuredTransport extends MockWebTransport {
        private readonly blocked = new WritableStream<Uint8Array>({
          write: () => { started(); return new Promise<void>(() => {}); }
        });
        constructor(url: string) {
          super(url);
          Object.assign(this.datagrams, { writable: this.blocked });
        }
        override async createBidirectionalStream() {
          return { readable: new ReadableStream<Uint8Array>(), writable: this.blocked };
        }
        override close(info?: WebTransportCloseInfo) { closeCount++; super.close(info); }
      }
      const connection = await new WebTransportTransport("https://localhost/prp", {
        webTransportCtor: BackpressuredTransport as unknown as typeof WebTransport
      }).connect();
      const lane = await connection.openLane(requirements);
      const write = expect(lane.write(Uint8Array.of(1))).rejects.toThrow("finished");
      await pending;
      await Promise.all([connection.close(undefined, "finished"), connection.close(), write]);
      expect(closeCount).toBe(1);
      await expect(connection.openLane(requirements)).rejects.toThrow("closed");
    }
  );
});
