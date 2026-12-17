# PRP/1 reliable attachment recovery (PRS1, version 1)

Recovery is opt-in at both ends. Use a dedicated endpoint over authenticated, confidential transport. The initiator wraps a factory that creates a **fresh** physical connection on each dial. The acceptor keeps a bounded registry and passes a server-derived tenant and authenticated principal as the scope. Do not put the token in a URL, log, trace or persistent browser storage. A valid token is a bearer secret within that scope.

After the PRS1 preface the peers exchange normal PRP/1 HELLO and WELCOME and must negotiate `prp.core.resume` v1. Reattachment skips HELLO and WELCOME. On the same live instance it reuses the same PRP session, stream IDs, demand, cancellation, fragmentation buffers, half-close state and application subscriptions. While the public state is `resuming`, the existing logical writer can wait for recovery. Application timeouts and cancellation still apply. Explicit close terminates recovery. Ordinary transports, native datagrams and the RSocket compatibility wire do not acquire this behavior.

## Wire format

Each record occupies one message on a reliable ordered lane. A byte stream retains the carrier's usual length prefix. The first five bytes are ASCII `PRS1` followed by a one-byte kind. Positions and epochs are unsigned big-endian eight-byte integers in 0..2^63-1. Tokens are 32 cryptographically random bytes assigned by the server.

| Kind | Fields after kind | Purpose |
| --- | --- | --- |
| 1 START | empty | Request a new attachment |
| 2 ACCEPT | token | Admit the new attachment |
| 3 RESUME | token, epoch, received | Reattach an existing session |
| 4 OK | epoch, received | Fence the old attachment and accept the new one |
| 5 REJECT | empty | Refuse admission or an unknown session |
| 6 DATA | position, complete encoded PRP frame | Deliver one reliable frame |
| 7 ACK | received | Cumulative receipt for the opposite direction |

Each direction assigns positions starting at one, including bootstrap, PING and terminal frames. A receiver admits only its next position to the bounded logical input queue. It acknowledges the highest contiguous admitted position. ACKs do not acknowledge other ACKs. Receipt confirms acceptance into the live session. It gives no guarantee that an application transaction committed.

Each writer retains the exact encoded bytes until cumulative receipt. An ACK cannot move backwards or exceed the highest attempted send. The initiator increments its epoch on every reattachment attempt. The acceptor validates the scope, token, epoch and peer position before replacing the old wire. In-flight callbacks from an older wire cannot advance the current cursor. Each sender restarts at the peer's reported position plus one. Missing ACKs alone do not cause duplicate callback delivery. A new application request is never synthesized.

## Operational bounds

Defaults are 512 retained frames or 32 MiB per direction, a 30 second recovery window and a 5 second attempt timeout. Dial attempts use exponential backoff from 100 ms to 2 s with 25% jitter. The recovery window starts on detected physical loss or local peer timeout. It is additional to peer detection time. Size the registry and per-session caps for the deployment. Set the physical record limit to at least the maximum encoded PRP frame plus 13 bytes, and at least 53 bytes for the preface.

Explicit rejection, malformed records, exhausted replay budget or an expired window fail closed. A clean PRP CLOSE retires the session. The default Java registry and the TypeScript acceptor keep state in process memory. Use a sticky route in this mode.

## Java server restart and transfer

For PRP/1 acceptors that can share a private recovery directory, construct one registry per endpoint on each Java server.

```java
var registry = new ResumableTransport.Registry(128, limits,
    new FileResumeStore(directory), recoveryAcceptor);
```

Use the same endpoint, identity scope, protocol settings, extensions and recovery limits on each instance. Include the tenant, authenticated principal and endpoint in the scope. Authenticate every carrier. Do not share a directory with untrusted writers. The key is a digest of the scope and random token. The images contain protocol data, including attributes and unacknowledged payloads. Protect them like the original traffic.

Pass **every** present registry result to `runtime.accept`. An in-process reattachment returns empty. After a restart or transfer the runtime reconstructs the session locally from its bootstrap and checks the encoded WELCOME before replying OK. The peer receives no second handshake. The acceptor restores sequence positions, stream identities, credits, half-closes, partial inbound items and unacknowledged frames. The supplied `StreamAcceptor` binds fresh subscribers to surviving streams, including server-initiated streams. A declined stream is cancelled. Use stream attributes and durable application state to rebind safely. A callback, pending application task or external transaction cannot move between JVMs. Already received messages are never rerun. Use application receipts and idempotency keys for business effects.

The registry commits a bounded checkpoint before acknowledging input or attempting output. The complete image must fit `maxJournalBytes`, including any outbound fragmented item. Registry shutdown preserves live checkpoints for the window. Explicit session CLOSE retires them. Owners renew idle state and a successful conditional update fences earlier writers. After a hard crash the deadline counts from the last successful write or renewal. Keep server clocks synchronized. The client must remain alive and reconnect before expiry.

The Java registry serializes events per session on a bounded number of shared workers. It suspends only the affected session until `ResumeStore.compareAndSetAsync` completes. Implementations must commit before reporting success. The default adapter runs synchronous CAS on a bounded worker pool. Database and filesystem latency still count toward protocol deadlines.

`FileResumeStore` needs a private directory with cross-process locking and atomic replacement. It appends checksummed records to `sessions.prj`, groups commits under `sessions.lock` and forces the journal before completing writes. A full queue (8,192 entries or 64 MiB) rejects the write. Expiry is checked on access. Compaction discards obsolete images. Call `purgeExpired()` for idle cleanup. Protect the entire directory, including temporary files and previous versions of session data.

**Upgrade from individual .prs files** — Stop every old writer and back up the directory before first use. On first access the store imports live records, publishes the journal atomically and removes the imported legacy files. Never mix old and new writers. To roll back, stop the new writers and restore a compatible backup. The PRP/1 wire format is unchanged.

## TypeScript initiator

Automatic redial uses the carrier factory supplied to `ResumableTransport`. For a planned transfer, import `migrateSession` from `@byeolnaerim/pure-reactive-protocol/core` and call `await migrateSession(session, nextCarrier)` on a ready initiator. Pass a fresh, trusted physical carrier in the same recovery domain. The client sends its bearer token to that target and keeps using it for later reconnects. It never falls back to a new logical session if recovery fails.
