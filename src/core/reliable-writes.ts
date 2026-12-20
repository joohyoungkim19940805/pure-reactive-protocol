import { deferred, type Deferred } from "./async-queue";
import type { TransportLane } from "../transport/types";

/** One completion per logical send, including all of its ordered fragments. */
export class ReliableWrites {
  private tail: Promise<void> = Promise.resolve();
  private active: Deferred<void> | undefined;
  private pending: Deferred<void> | undefined;
  private failure: Error | undefined;

  get reason(): Error | undefined { return this.failure; }

  enqueue(send: () => Promise<void>): Promise<void> {
    const job = deferred<void>();
    void this.run(this.tail, send, job);
    this.tail = job.promise;
    return job.promise;
  }

  private async run(previous: Promise<void>, send: () => Promise<void>, job: Deferred<void>): Promise<void> {
    // Keep admission asynchronous and let the previous caller handle its error.
    try { await previous; } catch { /* The next send checks its own stream and lane. */ }
    this.active = job;
    try {
      await send();
      job.resolve();
    } catch (error) {
      job.reject(error);
    } finally {
      if (this.active === job) this.active = undefined;
    }
  }

  // Return the carrier's own promise. Call settled() in the caller's finally
  // so a carrier that finished before shutdown keeps its original outcome.
  write(lane: TransportLane, frame: Uint8Array): Promise<void> {
    this.pending = this.active;
    return lane.write(frame);
  }

  settled(): void {
    this.pending = undefined;
  }

  abort(reason: Error): void {
    if (this.failure) return;
    this.failure = reason;
    const job = this.pending;
    // Release the queue even if the carrier stalls. Both sessions clear
    // their lane before aborting, so queued sends fail without writing.
    if (job) queueMicrotask(() => {
      if (this.pending !== job) return;
      this.pending = this.active = undefined;
      job.reject(reason);
    });
  }
}
