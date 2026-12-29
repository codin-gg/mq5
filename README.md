# mqisdp (mq5)
[![ci](https://img.shields.io/github/actions/workflow/status/codin-gg/mqisdp/ci.yml?style=flat-square&label=ci)](https://github.com/codin-gg/mqisdp/actions/workflows/ci.yml)
[![cd](https://img.shields.io/github/actions/workflow/status/codin-gg/mqisdp/cd.yml?style=flat-square&label=cd)](https://github.com/codin-gg/mqisdp/actions/workflows/cd.yml)
[![dependencies](https://img.shields.io/badge/dependencies-0-blue.svg?style=flat-square&colorB=44CC11)](package.json)
[![linter](https://img.shields.io/badge/style-neostandard-brightgreen.svg?style=flat-square)](https://github.com/neostandard/neostandard)
[![coverage](https://img.shields.io/coverallsCoverage/github/codin-gg/mqisdp?branch=main&style=flat-square)](https://coveralls.io/github/codin-gg/mqisdp?branch=main)
[![node](https://img.shields.io/badge/node-24%2B-blue.svg?style=flat-square)](https://nodejs.org/docs/latest-v24.x/api)
[![version](https://img.shields.io/npm/v/mqisdp.svg?style=flat-square&colorB=007EC6)](https://www.npmjs.com/package/mqisdp)
[![license](https://img.shields.io/badge/license-MIT-blue.svg?style=flat-square&colorB=007EC6)](https://spdx.org/licenses/MIT)

Pure ES2026 **MQTT 5.0** (OASIS Standard) wire codec, streaming parser, topic matcher, client (`MqttClient`), in-memory broker (`MqttServer`), and WebSocket subprotocol (`mqtt`) adapter for Node.js (`>=24`).

```bash
npm install mqisdp
```

## Why `mqisdp`?

Formerly `mq5` (killed by npm's `md5` similarity filter). `MQIsdp` is the original 6-byte magic string inside MQTT's legacy `CONNECT` packet. To avoid typing `mqsidp` at 4 AM, just read it as **`mq` • `is` • `dp`** – client and broker at both ends of the socket.

<!--
Originally built as **`mq5`**, until npm's similarity filter decided `mq5` looked suspiciously like `md5`.

**`MQIsdp`** (*MQ Integrator SCADA Device Protocol*) is the literal 6-byte magic string (`0x00 0x06 4d 51 49 73 64 70`) sent inside the `CONNECT` header of the original 1999 specification before OASIS shortened it to `MQTT`. Naming a strict, zero-dependency **MQTT 5.0** engine after its 1999 wire ancestor felt right.

> **Typing mnemonic:** **`mq`** · **`is`** · **`dp`** (*"MQ is DP"* — keeps your fingers from typing `mqsidp` at 3 AM).
-->

## Features

- **Zero runtime dependencies** — built exclusively on Node.js core (`node:net`, `node:tls`, `node:events`, `node:stream`, `node:crypto`) and standard JS/Web primitives (`Uint8Array`, `DataView`, `TextEncoder`, `TextDecoder`, `Promise.withResolvers`, `Symbol.asyncDispose`).
- **Complete MQTT 5.0 wire codec** — all 15 control packet types, all 27 OASIS properties with packet-validity bitmasks, duplicate single-value property detection (`0x82`), and compact 0/2/3-byte ACK/`DISCONNECT`/`AUTH` omissions.
- **Strict encapsulation & Explicit Resource Management** — `#private` class fields/methods across all classes (zero `_underscore` leaks) and `await using` (`[Symbol.asyncDispose]`) on `MqttClient`, `Subscription`, and `MqttServer`.
- **Flow control, QoS 0/1/2 & Topic Aliases** — `receiveMaximum` outbound backpressure queue, inbound QoS 2 packet-ID deduplication prior to `PUBREL`, directional inbound/outbound Topic Aliases, and `AsyncIterable` subscriptions.
- **Transport agnostic (TCP, TLS, Custom `Duplex`, WebSocket)** — supports `mqtt://`, `mqtts://`, `ws://`, `wss://`, custom `connectTransport`, `server.handleStream(duplex)`, `server.handleWebSocket(ws)`, and RFC 6455 `server.handleUpgrade(req, socket, head)`.
- **Verified against Eclipse Mosquitto** — continuously tested in both directions against native C `mosquitto`, `mosquitto_pub -V mqttv5`, and `mosquitto_sub -V mqttv5`.

## Quick Start

### Client & Server (`await using`)

```js
import { createServer, connect } from 'mqisdp'

await using server = createServer({
  authenticate: (_info, username, password) =>
    username === 'sensor' && Buffer.from(password ?? '').toString() === 'secret'
})
const port = await server.listen(0, '127.0.0.1')

await using client = await connect(`mqtt://127.0.0.1:${port}`, {
  clientId: '',
  username: 'sensor',
  password: 'secret',
  topicAliasMaximum: 8
})

await using sub = await client.subscribe('telemetry/+/watts', {
  qos: 2,
  subscriptionIdentifier: 7
})

await client.publish('telemetry/east/watts', '1420', {
  qos: 2,
  retain: true,
  properties: { userProperties: [['unit', 'W']] }
})

for await (const msg of sub) {
  console.log(msg.topic, msg.payload.toString(), msg.properties)
  break
}
```

### MQTT 5.0 over WebSocket (OASIS Section 6)

```js
import http from 'node:http'
import { createServer, connect } from 'mqisdp'

await using broker = createServer()
const httpServer = http.createServer()
httpServer.on('upgrade', (req, socket, head) => broker.handleUpgrade(req, socket, head))
httpServer.listen(8080)

// Or with an external WebSocket server (`ws` / `wss`):
// wss.on('connection', (ws, req) => broker.handleWebSocket(ws, { req }))

await using client = await connect('ws://127.0.0.1:8080', { clientId: 'browser-peer' })
await client.publish('ui/events', JSON.stringify({ ok: true }), { qos: 1 })
```

### Low-Level Wire Codec & Streaming Parser

```js
import { encode, decode, createParser } from 'mqisdp'

const wire = encode({
  type: 'PUBLISH',
  qos: 1,
  packetId: 42,
  topic: 'sensors/temp',
  payload: '22.4',
  properties: { contentType: 'text/plain' }
})

const pkt = decode(wire)

const parser = createParser({ maximumPacketSize: 65_536 })
for (const frame of parser.push(wire)) {
  console.log(frame.type, frame.topic)
}
```

## Protocol Conformance Matrix

| OASIS MQTT 5.0 Capability | Codec | `MqttClient` | `MqttServer` |
| --- | :---: | :---: | :---: |
| All 15 Control Packet Types (`CONNECT`..`AUTH`) | Yes | Yes | Yes |
| All 27 MQTT 5.0 Properties & Packet Masks (`0x82`) | Yes | Yes | Yes |
| Strict UTF-8 (`U+0000`, surrogates, non-characters `0x81`) | Yes | Yes | Yes |
| Compact ACK / `DISCONNECT` / `AUTH` Omissions | Yes | Yes | Yes |
| QoS 0, QoS 1 (`PUBACK`), QoS 2 (`PUBREC`/`PUBREL`/`PUBCOMP`) | Yes | Yes | Yes |
| `receiveMaximum` Flow Control Backpressure | Yes | Yes | Yes |
| Directional Topic Aliases (`1..topicAliasMaximum`) | Yes | Yes | Yes |
| Retained Messages, Empty-Payload Clear & `retainHandling` | Yes | Yes | Yes |
| `noLocal`, `retainAsPublished` & `subscriptionIdentifiers` | Yes | Yes | Yes |
| Last Will & Testament (Abrupt Close & `DISCONNECT 0x04`) | Yes | Yes | Yes |
| Assigned Client Identifier & Server Keep-Alive (`1.5x`) | Yes | Yes | Yes |
| Wildcard Matching (`+`, `#`, `$`-Prefix Isolation) | — | Yes | Yes |
| MQTT over WebSocket (`mqtt` Subprotocol, Binary Frames) | — | Yes | Yes |

## Architecture

| Module | Responsibility |
| --- | --- |
| `index.js` | Public package entry point |
| `lib/errors.js` | Frozen OASIS `REASON` hex table and `MqttError(message, reasonCode, options)` |
| `lib/varint.js` | 1–4 byte Variable Byte Integer encoder, streaming decoder, and `varintLength` |
| `lib/utf8.js` | Strict MQTT-1.5.4 UTF-8 string and binary data length-prefixed framing |
| `lib/props.js` | Table-driven MQTT 5.0 property block & Will property encoder/decoder |
| `lib/codec.js` | Wire packet encoder/decoder across all 15 MQTT 5.0 packet types |
| `lib/parser.js` | Streaming `MqttParser` with `#buffer` framing and `maximumPacketSize` (`0x95`) |
| `lib/topic.js` | Zero-regex `validateTopic`, `validateFilter`, and `matchTopic` |
| `lib/session.js` | `AsyncIterable` `Subscription`, transport opener, packet ID allocator, and directional Topic Alias maps |
| `lib/client.js` | `MqttClient` state machine and `connect()` helper |
| `lib/server.js` | In-memory `MqttServer` broker (`listen`, `handleStream`, `handleWebSocket`, `handleUpgrade`) |
| `lib/ws.js` | Zero-dependency WebSocket `Duplex` adapter and RFC 6455 `mqtt` upgrade handler |

## Scripts

```bash
npm test        # Unit, state-machine, TCP, WebSocket, and Mosquitto C interop tests
npm run lcov    # Coverage gate (>= 95% line, branch & function) + lcov.info output
npm run lint    # ESLint + neostandard check
```

## License

[MIT](./LICENSE)
