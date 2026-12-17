# PRP/1 reliable attachment recovery (PRS1, version 1)

Recovery is opt-in at both ends. Use a dedicated endpoint over authenticated, confidential transport. The initiator wraps a factory that creates a **fresh** physical connection on each dial. The acceptor keeps a bounded registry and passes a server-derived tenant and authenticated principal as the scope. Do not put the token in a URL, log, trace or persistent browser storage. A valid token is a bearer secret within that scope.

After the PRS1 preface the peers exchange normal PRP/1 HELLO and WELCOME and must negotiate `prp.core.resume` v1. Reattachment skips HELLO and WELCOME. It reuses the same PRP session, stream IDs, demand, cancellation, fragmentation buffers, half-close state and application subscriptions. While the public state is `resuming`, the existing logical writer can wait for recovery. Application timeouts and cancellation still apply. Explicit close terminates recovery. Ordinary transports, native datagrams and the RSocket compatibility wire do not acquire this behavior.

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

Explicit rejection, malformed records, exhausted replay budget or an expired window fail closed. A clean PRP CLOSE retires the session. The journal lives in process memory. Reconnect to the same server instance. Process loss, migration, storage-backed recovery and application-level exactly-once effects are outside this version. Use application idempotency keys when retrying operations after terminal failure.
