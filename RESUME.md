# PRP/1 reliable attachment recovery (PRS1, version 1)

Recovery is opt-in at both ends. Use a dedicated endpoint over authenticated, confidential transport. The initiator wraps a factory that creates a **fresh** physical connection on each dial. The acceptor keeps a bounded registry and passes a server-derived tenant and authenticated principal as the scope. Do not put the token in a URL, log, trace or persistent browser storage. A valid token is a bearer secret within that scope.

After the PRS1 preface the peers exchange normal PRP/1 HELLO and WELCOME and must negotiate `prp.core.resume` v1. Reattachment skips HELLO and WELCOME. On the same live instance it reuses the same PRP session, stream IDs, demand, cancellation, fragmentation buffers, half-close state and application subscriptions. While the public state is `resuming`, the existing logical writer can wait for recovery. Application timeouts and cancellation still apply. Explicit close terminates recovery. Ordinary transports, native datagrams and the RSocket compatibility wire do not acquire this behavior.

## Reconnect admission

Automatic reattachment uses a FIFO per destination within one client process or JavaScript realm. The first retry tests reachability. After the first success, Java admits up to three concurrent attempts. TypeScript allows three simultaneous physical dials and up to six attempts overall, including those waiting for durable PRS1 acceptance. The next dial may start when a physical lane opens. A failed dial adds a shared randomized delay (100 ms doubling to 1.6 s, with 25% jitter) and restricts new attempts to one until success. A session still has its own retry jitter, expiry and journal limits. Time in the queue consumes the recovery window. The individual handshake clock starts on admission. Initial connections are unaffected.

On a TypeScript WebTransport interruption, a new destination queue collects peers for 500 ms after the normal retry jitter. When at least two are waiting, the first probe waits for 90–100% of the smaller of one handshake budget and one sixth of the recovery window, including collection time. With the defaults this is 4.5–5 seconds. Budgets of 500 ms or less skip collection. The delay applies once per affected group and consumes the original recovery window. This limits failed browser handshakes during a shared blackout. An isolated disconnect adds only collection time. Explicit transfers do not initiate this hold.

For one recovery window after reattachment, WebTransport initiators sharing a destination in the same JS realm admit DATA from up to 16 distinct recovered sessions every 24 ms. An admitted writer can keep writing during its turn. Excess writers wait in FIFO order with data still in the bounded journal. PROBE, REPLY and ACK can pass the queue. The burst limit does not extend RPC or liveness deadlines. Account for the extra waiting time if hosting many clients in one JS realm.

Built-in TCP and WebSocket clients group by destination. The TypeScript WebTransport and HTTP/2 clients group by origin. Reuse a custom carrier instance or provide a stable `reconnectScope` across instances targeting the same destination. Keep credentials out of this key. Different processes and browser realms do not share a queue. Size capacity for the aggregate arrival rate and include failed handshakes and replay in your retention budget. An expired session remains terminal.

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
| 8 PROBE | nonzero unsigned 64-bit ID | Check this attachment without advancing replay state |
| 9 REPLY | same ID | Answer a PROBE on the current attachment |

Peers that negotiate `prp.core.resume.probes` v1 in HELLO and WELCOME use these two 13-byte control records for idle checks. The ID is big-endian. Each attachment has at most one outstanding probe per direction. An unsolicited or mismatched REPLY is invalid. A replacement starts with fresh probe state. With an older peer the original sequenced PRP PING/PONG path remains active.

PROBE and REPLY share the ordered physical writer but have no DATA position, PRP sequence, ACK or checkpoint. Receiving a probe or its matching reply demonstrates transport activity only. Neither a live attachment nor an ACK commits an application transaction. Storage waits do not pause the peer timer or extend RPC deadlines. A saturated carrier or exhausted bounded receive window can still prevent control delivery. Ordinary records still wait for durable state before delivery or transmission.

Both directions must progress. DATA and valid probe traffic refresh the inbound timer. A matching REPLY or an advancing cumulative ACK confirms the return path. A duplicate ACK never confirms new progress. Idle time in either direction triggers a probe. Missing progress in either direction or a pending physical write exceeding the configured timeout interrupts the attachment, even while inbound DATA continues. Only the time inside the physical writer counts toward its deadline. Waiting for a local checkpoint does not start a write timer.

At the logical input limit (64 records, also subject to the TypeScript byte budget), the receiver stops admitting DATA. A waiting record consumes no position and receives no ACK. Draining the queue allows ordered admission to resume. On replacement the old waiting record is discarded and the sender replays from the last admitted position. Probes cannot overtake DATA already blocking an ordered read. A sustained stall can therefore trigger recovery, which still uses the original bounded journal, deadline and session identity.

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

The registry commits a bounded checkpoint before acknowledging input or attempting output. The complete image must fit `maxJournalBytes`, including any outbound fragmented item. Registry shutdown preserves live checkpoints for the window. Explicit session CLOSE retires them. Owners renew idle state and a successful conditional update fences earlier writers. A detached Java owner with a saved revision checks ownership and expiry in that same epoch write. It sends `OK` only after the commit. A live handoff still checks ownership before releasing the old carrier. After a hard crash the deadline counts from the last successful write or renewal. Keep server clocks synchronized. The client must remain alive and reconnect before expiry.

The Java registry serializes events per session on a bounded number of shared workers. It suspends only the affected session until `ResumeStore.compareAndSetAsync` completes. Implementations must commit before reporting success. The default adapter runs synchronous CAS on a bounded worker pool. Database and filesystem latency still count toward protocol deadlines.

`FileResumeStore` needs a private directory with cross-process locking and atomic replacement. It appends checksummed records to `sessions.prj`, groups commits under `sessions.lock` and forces the journal before completing writes. A full queue (8,192 entries or 64 MiB) rejects the write. Expiry is checked on access. Compaction discards obsolete images. Call `purgeExpired()` for idle cleanup. Protect the entire directory, including temporary files and previous versions of session data.

**Upgrade from individual .prs files** — Stop every old writer and back up the directory before first use. On first access the store imports live records, publishes the journal atomically and removes the imported legacy files. Never mix old and new writers. To roll back, stop the new writers and restore a compatible backup. The PRP/1 wire format is unchanged.

## Storage choices for Java acceptors

A registry with no store retains state only in its JVM. Route a returning client to that process. A hard restart in this mode loses the session. The TypeScript initiator keeps the same PRS1 wire and supplies its cumulative receive position at every reattachment.

Java also offers optional stores for acceptors on separate hosts. Add the relevant driver to the application alongside PRP. No database driver is required by the in-memory and file implementations.

| Store | Application dependency | Setup |
| --- | --- | --- |
| `MongoResumeStore` | `org.mongodb:mongodb-driver-reactivestreams` | Supply a dedicated `MongoCollection<Document>`. Initialization creates a TTL index. Use a journaled deployment and allow at most 15 MiB per checkpoint including changes. |
| `PostgresResumeStore` | `org.postgresql:r2dbc-postgresql` and a pool such as `io.r2dbc:r2dbc-pool` | Supply an auto-commit `ConnectionFactory` with synchronous commits. Initialization creates `prp_sessions` and an expiry index in the current schema. Schedule `purgeExpired()` to reclaim expired rows. |

```java
var store = new PostgresResumeStore(pool);
// Or use new MongoResumeStore(database.getCollection("prp_sessions"))
return store.initialize().thenApply(ignored ->
    new ResumableTransport.Registry(4096, limits, store, recoveryAcceptor));
```

Finish initialization before advertising readiness. The application owns the client or pool and must keep it alive through session shutdown. Use the same cluster, collection or schema, synchronized clocks and compatible limits on all instances. Expiry applies even before physical cleanup. Contending owners update the same live revision conditionally. A stale owner cannot retire the next revision. Database acknowledgement, failover and backup policies determine recovery after infrastructure loss.

The registry uses asynchronous load and CAS. Legacy synchronous implementations run on bounded storage workers. An incoming ACK only prunes already committed outbound data. ACKs covering application frames share a flush scheduled for 5 ms later or the next write, whichever runs first. An ACK covering only PING/PONG can fold into the next checkpoint or lease renewal. The original probe is still durable before transmission. A returning peer supplies the cumulative position again. A receiver still commits before delivering or acknowledging a new DATA record. Idle renewals skip a tick when a recent write already refreshed the lease.

Stores implementing `ResumeStore.Incremental` atomically append ordered changes to a full image. Each change records current positions, changed or removed streams, and newly journaled frames. Restore applies cumulative receipts without replaying application callbacks. The writer starts a fresh base on transfer, after 32 deltas, or sooner to respect the byte budget. Other stores continue receiving full images.

For file upgrades, stop writers and back up the directory first. The new reader accepts full PRJ1 records. Negative on-disk revisions now mark append records and require the new reader. Do not mix these writers with older binaries. Rollback requires a compatible backup.

## Liveness under load

Only one unanswered probe is outstanding per direction. A matching reply rearms probing. Timeout checks continue while a write is pending. The timeout and recovery window remain independent.

## TypeScript initiator

Pass `onInterruption` in `ResumeOptions` to observe the first event interrupting an attachment. Values are `liveness`, `read`, `write` and `migration`. A read ending may originate on the peer. Use server logs to identify its cause. Keep this callback lightweight. An observer exception cannot cancel automatic recovery.

On an explicit close, the initiator keeps the carrier open for the cumulative receipt covering CLOSE. Both the write and the receipt share the existing `closeTimeoutMs` deadline. Receipt allows immediate shutdown. If the carrier ends during this wait the initiator finishes closing without redialing. A lost receipt or an unreachable server can still leave a checkpoint until expiry. Session close remains best effort.

Automatic redial uses the carrier factory supplied to `ResumableTransport`. For a planned transfer, import `migrateSession` from `@byeolnaerim/pure-reactive-protocol/core` and call `await migrateSession(session, nextCarrier)` on a ready initiator. Pass a fresh, trusted physical carrier in the same recovery domain. The client sends its bearer token to that target and keeps using it for later reconnects. It never falls back to a new logical session if recovery fails.

For a browser connection, set `handshakeRetries: 1` or `2` in the PRP transport options to retry a rejected WebTransport `ready` promise with jitter. The default is zero. Both native and RSocket adapters share this behavior. After a slow failure the base delay increases to half the failed attempt duration, capped at 2 seconds before jitter. This gives an expiring caller time to cancel without starting an additional handshake. The original PRS1 attempt and recovery deadlines continue to run. The browser exposes a generic WebTransportError, so a permanent rejection can also consume the extra attempt. Pass an AbortSignal to bound the entire operation. Stream creation and protocol writes are never retried by this option.
