import { waitWithAbort } from "../core/async-queue";
import { TransportUnavailableError } from "../core/errors";
import type { ByteStreamEndpoint } from "./byte-stream";

export interface WebTransportEndpointOptions {
  readonly options?: WebTransportOptions;
  /** Extra attempts for WebTransportError before ready. Disabled by default. Shares the caller's deadline. */
  readonly handshakeRetries?: 0 | 1 | 2;
  readonly webTransportCtor?: typeof WebTransport;
}

/** Retry only the physical handshake. Never repeat stream creation or a protocol write. */
export async function connectWebTransport(url: string, options: WebTransportEndpointOptions, signal?: AbortSignal) {
  const WebTransportCtor = options.webTransportCtor ?? globalThis.WebTransport;
  if (!WebTransportCtor) throw new TransportUnavailableError("WebTransport is not available in this runtime.");
  const retries = options.handshakeRetries ?? 0;
  if (retries !== 0 && retries !== 1 && retries !== 2) throw new RangeError("Invalid WebTransport handshake retry count.");
  for (let attempt = 0; ; attempt++) {
    signal?.throwIfAborted();
    const started = performance.now();
    const transport = new WebTransportCtor(url, options.options);
    void transport.closed.catch(() => {});
    try {
      await waitWithAbort(transport.ready, signal);
      signal?.throwIfAborted();
      return transport;
    } catch (error) {
      try { transport.close({ reason: "connection failed" }); } catch { /* best effort */ }
      signal?.throwIfAborted();
      if (attempt >= retries || !(error instanceof Error) || error.name !== "WebTransportError") throw error;
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        // A slow handshake can consume most of the outer PRS1 attempt. Back off
        // before creating another carrier that the caller may immediately abort.
        const elapsed = performance.now() - started;
        const backoff = Math.max(100 * 2 ** attempt, Math.min(2000, elapsed / 2));
        const delay = backoff * (0.75 + Math.random() * 0.5);
        await waitWithAbort(new Promise<void>(resolve => { timer = setTimeout(resolve, delay); }), signal);
      } finally {
        clearTimeout(timer);
      }
    }
  }
}

/** Opens one reliable bidirectional WebTransport stream as an ordered byte-stream endpoint. */
export const openWebTransportBidirectionalEndpoint = async (
  url: string,
  options: WebTransportEndpointOptions = {},
  signal?: AbortSignal
): Promise<ByteStreamEndpoint> => {
  const transport = await connectWebTransport(url, options, signal);
  try {
    signal?.throwIfAborted();
    const stream = await waitWithAbort(transport.createBidirectionalStream(), signal);
    return {
      readable: stream.readable,
      writable: stream.writable,
      close: (reason) => transport.close(reason === undefined ? undefined : { reason })
    };
  } catch (error) {
    try { transport.close({ reason: "connection failed" }); } catch { /* best effort */ }
    throw error;
  }
};
