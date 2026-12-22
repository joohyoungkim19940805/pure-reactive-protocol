# @byeolnaerim/pure-reactive-protocol

Pure Reactive Protocol (PRP) is a transport-independent reactive protocol/runtime for browsers and Node.js.

Install the [latest npm release](https://www.npmjs.com/package/@byeolnaerim/pure-reactive-protocol) with `npm install @byeolnaerim/pure-reactive-protocol@latest`. Node.js consumers need Node 22.4 or later. The optional `/rxjs` entry point requires RxJS `>=7.8 <9`.

The [interoperability lab](https://github.com/joohyoungkim19940805/prp-lab) pairs TypeScript `0.0.2` with [Java](https://github.com/joohyoungkim19940805/pure-reactive-protocol-java) `com.byeolnaerim:pure-reactive-protocol:0.0.1`. The native wire protocol is **PRP/1**. Package and wire versions are independent.

For [PRP/1 recovery](RESUME.md), import `ResumableTransport` and
`ResumeRegistry` from `@byeolnaerim/pure-reactive-protocol/transport`.
Use `connectWithRuntime(new ResumableTransport(carrier), runtime, { origin: "initiator" })`.
The acceptor calls `await registry.accept(carrier, authenticatedScope)` on
each physical connection. Pass a returned transport to `connectWithRuntime`
with origin `acceptor`. An undefined result means an existing session resumed.
Use `migrateSession(session, nextCarrier)` from the core entry point for a
planned transfer to a trusted Java server with shared recovery state.

PRP is not an RSocket reimplementation. The native protocol has its own symmetric duplex-stream model, while RSocket 1.0 is provided as a compatibility wire/session that maps onto the same public `ReactiveSession` and RPC profile model.

## Core model

PRP has one application primitive: a logical full-duplex reactive stream. Each direction independently supports zero, one, or many logical `DATA` items, demand, completion, cancellation, and failure.

The native PRP/1 session control/data frames are:

- `HELLO`, `WELCOME`, `CLOSE`
- `PING`, `PONG`
- `OPEN`, `DATA`, `FRAGMENT`, `DEMAND`, `COMPLETE`, `CANCEL`, `ERROR`
- `SIGNAL`

`FRAGMENT` is wire-internal. A fragmented logical item still consumes exactly one demand unit and appears to application code as one `StreamMessage`.

## Native PRP

```ts
import { connect } from "@byeolnaerim/pure-reactive-protocol";
import { WebSocketTransport } from "@byeolnaerim/pure-reactive-protocol/browser";

const session = await connect(
  new WebSocketTransport("wss://example.com/prp")
);

const stream = await session.open();
await stream.send(new TextEncoder().encode("hello"));
await stream.complete();

for await (const message of stream) {
  console.log(new TextDecoder().decode(message.data));
}
```

`AsyncIterator.next()` grants one logical item of protocol demand. `return()` or breaking from `for await` cancels the logical stream. `request(n)` remains available for deliberate prefetch.

Native sessions negotiate limits, fragmentation, liveness, and installed optional profiles before becoming ready. Idle healthy sessions are probed automatically; applications do not need a second keepalive API.

### Optional compact headers

Both peers can opt into `createRuntime({ compactFrames: true })` from the `core` entrypoint and use `connectWithRuntime`. This offers `prp.core.compact-frames` version 1. Handshake frames retain PRP/1 framing, and a peer that does not offer the capability continues using the original wire format.

After negotiation, small reliable frames use a four-byte core header instead of the fixed 36-byte header. The header grows with the absolute stream/sequence values. Common attribute names use fixed numeric IDs; unknown names remain valid UTF-8 literals. The native Datagram envelope falls from four bytes to one byte; routed Datagram overhead is seven bytes instead of ten. Application payloads and carrier/TLS/QUIC framing are separate costs. This is an encoding change, not encryption or a claim that total application traffic falls by the header's percentage.

The feature preserves the full uint64 sequence/stream range, demand, fragmentation, cancellation and logical metadata limits. See [the wire specification](PROTOCOL.md#optional-compact-frames-prpcorecompact-frames1) for the negotiated layout and shared Java/TypeScript fixtures.

### Browser / WebTransport

```ts
import { connect } from "@byeolnaerim/pure-reactive-protocol";
import { WebTransportTransport } from "@byeolnaerim/pure-reactive-protocol/browser";

const session = await connect(
  new WebTransportTransport("https://example.com/prp")
);
```

The alpha WebTransport carrier exposes two independent native PRP lanes when the browser/peer supports them: one reliable ordered bidirectional stream using PRP/1 unsigned 32-bit byte-stream framing, and one best-effort unordered datagram lane. The datagram lane is negotiated as `prp.core.datagram` v1 and is never emulated over a reliable stream.

```ts
if (session.supports("prp.core.datagram")) {
  await session.sendDatagram(positionPacket);
  for await (const datagram of session.datagrams) {
    consumeLatestWorldState(datagram.data);
  }
}
```

`session.maxDatagramBytes` is the current application-payload ceiling after intersecting the peer-advertised PRP limit with the physical carrier limit. Datagram delivery, ordering, and uniqueness are not guaranteed, and datagrams are never fragmented by PRP.

### Routed datagrams

Install `datagramRoutingProfile({ routes })` on both peers when application-level datagram routing is needed. The profile negotiates the common route set once, assigns deterministic uint16 route ids, and sends only the numeric id on each datagram. Raw native datagrams remain available for payloads that do not use the routed `PRR1` envelope.

```ts
const runtime = createRuntime({
  extensions: [
    rpcProfile(),
    datagramRoutingProfile({ routes: ["player.position", "entity.snapshot"] })
  ]
});

const datagram = new DatagramPeer(session);
datagram.route("entity.snapshot", ({ data }) => applySnapshot(data));
await datagram.sendLatest("player.position", encodePosition(player));
```

## RPC/1 is an installed profile

RPC is not part of the PRP core vocabulary. Both peers must install and negotiate `rpc/1` with the same payload codec.

```ts
import { createRuntime } from "@byeolnaerim/pure-reactive-protocol/core";
import { connectWithRuntime } from "@byeolnaerim/pure-reactive-protocol/core";
import { rpcProfile, RpcPeer } from "@byeolnaerim/pure-reactive-protocol/profile/rpc";
import { WebSocketTransport } from "@byeolnaerim/pure-reactive-protocol/browser";

const runtime = createRuntime({
  extensions: [rpcProfile()]
});

const session = await connectWithRuntime(
  new WebSocketTransport("wss://example.com/prp"),
  runtime,
  { origin: "initiator" }
);

const rpc = new RpcPeer(session);
const account = await rpc.requestResponse("account.find", { id: 42 });
```

The default RPC codec is JSON. `binaryCodec` is also provided. A JSON peer and a binary peer do not silently connect as a usable RPC session: codec identity is part of the negotiated RPC capability.

## RSocket 1.0 compatibility

The compatibility entrypoint implements an RSocket 1.0 wire/session while preserving the same PRP-facing `ReactiveSession` and `RpcPeer` model.

### Browser / WebSocket

```ts
import { WebSocketTransport } from "@byeolnaerim/pure-reactive-protocol/browser";
import { connectRSocket } from "@byeolnaerim/pure-reactive-protocol/compatibility/rsocket-v1";
import { RpcPeer } from "@byeolnaerim/pure-reactive-protocol/profile/rpc";

const session = await connectRSocket(
  new WebSocketTransport("wss://example.com/rsocket")
);

const rpc = new RpcPeer(session);
const result = await rpc.requestResponse("hello", { name: "PRP" });
```

### Node / TCP

```ts
import { connectRSocket } from "@byeolnaerim/pure-reactive-protocol/compatibility/rsocket-v1";
import { RSocketTcpTransport } from "@byeolnaerim/pure-reactive-protocol/compatibility/rsocket-v1/node";
import { RpcPeer } from "@byeolnaerim/pure-reactive-protocol/profile/rpc";

const session = await connectRSocket(
  new RSocketTcpTransport({ host: "localhost", port: 7000 })
);

const rpc = new RpcPeer(session);
```

### Browser / WebTransport

```ts
import {
  connectRSocket,
  RSocketWebTransportTransport
} from "@byeolnaerim/pure-reactive-protocol/compatibility/rsocket-v1";

const session = await connectRSocket(
  new RSocketWebTransportTransport("https://example.com/rsocket")
);
```

This path puts RSocket 1.0 directly on one WebTransport bidirectional byte stream with RSocket's unsigned 24-bit length prefix. It does not wrap RSocket in PRP or PRP in RSocket.

The compatibility implementation covers RSocket 1.0 setup, periodic client keepalive, request-response, fire-and-forget, request-stream, request-channel, `REQUEST_N`, payload fragmentation/reassembly, cancel/error, metadata push, composite metadata, and routing metadata. Fragmentation is performed before whole-frame encoding, so one logical payload may exceed the 24-bit wire-frame ceiling while each emitted frame stays within the configured frame limit. Incomplete fragmented sequences are bounded by a session-wide byte budget and may be terminated by `CANCEL`/`ERROR` without corrupting the whole connection. Unknown frame types are skipped only when the RSocket IGNORE flag permits it, and requester stream IDs are validated as contiguous `+2` sequences. Lease and resume are not advertised or pretended to be implemented.

Advanced compatibility deployments may tune `maxFrameBytes`, `maxItemBytes`, `maxInFlightReassemblyBytes`, `keepAliveMs`, `lifetimeMs`, `handshakeTimeoutMs` and `closeTimeoutMs`. The RSocket close frame has a 500 ms flush deadline by default. Both Native and RSocket check peer silence while a probe write is pending. Each keeps at most one outstanding probe.

Independent Lab runs have passed browser WebSocket and Node TCP interoperability against Spring WebFlux/rsocket-java, including reverse requests, cancellation, >16 MiB logical payload fragmentation, and periodic keepalive. Real browser-to-Java WebTransport execution remains a separate environment gate; the committed transport tests cover stream opening, framing, fragmentation boundaries, and abort cleanup without claiming that network run.

## Transport surfaces

Current transport/adaptation surfaces include:

- WebSocket
- native PRP/1 over one WebTransport reliable bidirectional stream plus a separately negotiated native datagram lane
- generic Web `ReadableStream` / `WritableStream`
- MessagePort / Worker bridging
- Node TCP/TLS
- Node HTTP/2 full-duplex stream
- already-accepted Node `Duplex`
- in-memory transport for protocol tests
- RSocket 24-bit-framed WebTransport/byte-stream and Node TCP/TLS compatibility transports

The native core asks for lane semantics, not a transport brand name. Every session needs the reliable ordered base lane. `prp.core.datagram` is advertised only when the physical carrier also exposes a genuine best-effort unordered lane. General priority/multi-lane scheduling beyond this dedicated datagram lane remains a later protocol phase.

## Resource safety

The reference runtime bounds frame size, attributes, logical item size, concurrent incomplete reassembly bytes, inbound streams, pending unclaimed streams/signals, raw transport backlog, retained OPEN metadata, and retired-stream state. Native inbound item limits are enforced for both fragmented and unfragmented `DATA`. RSocket compatibility separately bounds logical payloads, aggregate incomplete reassembly bytes, and in-flight fragment count.

Wire-relevant native limits are negotiated. Dynamic local pressure limits remain local. Oversized logical data is rejected before sending when the peer limit is already known, and receivers independently enforce their advertised/native acceptance boundaries.

## Subpaths

```text
@byeolnaerim/pure-reactive-protocol
@byeolnaerim/pure-reactive-protocol/core
@byeolnaerim/pure-reactive-protocol/transport
@byeolnaerim/pure-reactive-protocol/browser
@byeolnaerim/pure-reactive-protocol/node
@byeolnaerim/pure-reactive-protocol/profile/rpc
@byeolnaerim/pure-reactive-protocol/rxjs
@byeolnaerim/pure-reactive-protocol/compatibility/rsocket-v1
@byeolnaerim/pure-reactive-protocol/compatibility/rsocket-v1/node
```

See `PHILOSOPHY.md`, `DX.md`, `ARCHITECTURE.md`, `PROTOCOL.md`, `SECURITY.md`, `VALIDATION.md`, and `ROADMAP.md` for the design contract and current validation boundary.
