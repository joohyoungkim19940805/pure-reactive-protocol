export type LaneReliability = "reliable" | "best-effort";
export type LaneOrdering = "ordered" | "unordered";

export interface LaneRequirements {
  readonly reliability: LaneReliability;
  readonly ordering: LaneOrdering;
  /** Maximum raw PRP frame size this receiver admits on the lane. */
  readonly maxFrameBytes?: number;
}

export const RELIABLE_ORDERED_LANE: LaneRequirements = Object.freeze({
  reliability: "reliable",
  ordering: "ordered"
});

export const BEST_EFFORT_UNORDERED_LANE: LaneRequirements = Object.freeze({
  reliability: "best-effort",
  ordering: "unordered"
});

export interface TransportDescription {
  readonly id: string;
  readonly traits: readonly string[];
}

export interface TransportCloseEvent {
  readonly code?: number;
  readonly reason?: string;
  readonly error?: unknown;
}

export interface TransportLane {
  readonly id: string;
  /** Maximum raw frame bytes this lane can send, when known. */
  readonly maxFrameBytes?: number;
  readonly incoming: AsyncIterable<Uint8Array>;
  write(frame: Uint8Array): Promise<void>;
  close(reason?: string): void | Promise<void>;
}

export interface TransportConnection {
  readonly description: TransportDescription;
  /** Present only after the PRS1 resume handshake on a native reliable lane. */
  readonly recovery?: {
    listen(listener: (paused: boolean) => void): void;
    interrupt(): void;
    /** PRS1 attachment probes, usable only after bilateral negotiation. */
    readonly probes?: {
      enable(): void;
      check(intervalMs: number, timeoutMs: number): void;
    };
    /** Drain through the final PRS1 position before releasing a closing carrier. */
    awaitCloseReceipt?(): Promise<void>;
    migrate?(carrier: ReactiveTransport): Promise<void>;
  };
  /** Diagnostic close event. The ordered lane is authoritative for draining protocol input. */
  readonly closed: Promise<TransportCloseEvent>;
  /** Synchronous carrier capability probe. Older transports may omit this and expose only the base lane. */
  supportsLane?(requirements: LaneRequirements): boolean;
  openLane(requirements?: LaneRequirements): Promise<TransportLane>;
  close(code?: number, reason?: string): void | Promise<void>;
}

export interface ReactiveTransport {
  readonly id: string;
  /** Transports with the same scope share PRS1 redial admission. Defaults to this instance. */
  readonly reconnectScope?: string;
  connect(signal?: AbortSignal): Promise<TransportConnection>;
}

export interface ReactiveTransportFactory {
  readonly id: string;
  readonly priority?: number;
  isSupported(): boolean;
  create(): ReactiveTransport;
}
