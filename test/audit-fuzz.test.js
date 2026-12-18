import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { PassThrough } from 'node:stream'
import {
  MqttError, REASON, encode, decode, createParser,
  MqttClient, createServer
} from '../index.js'

const ALL_PACKETS = [
  {
    type: 'CONNECT',
    clientId: 'fuzz-1',
    cleanStart: true,
    keepAlive: 30,
    username: 'u',
    password: Buffer.from('pw'),
    properties: { sessionExpiryInterval: 10, receiveMaximum: 5, userProperties: [['a', 'b']] },
    will: {
      topic: 'w/t',
      payload: Buffer.from('bye'),
      qos: 1,
      retain: true,
      properties: { willDelayInterval: 2, contentType: 'text/plain' }
    }
  },
  { type: 'CONNACK', sessionPresent: true, reasonCode: 0x00, properties: { reasonString: 'ok', receiveMaximum: 10 } },
  { type: 'PUBLISH', qos: 0, topic: 'a/b', payload: Buffer.from('hello'), properties: { contentType: 'text/plain' } },
  { type: 'PUBLISH', qos: 2, dup: true, retain: true, packetId: 77, topic: 'a/b', payload: Buffer.from('world'), properties: { topicAlias: 1, userProperties: [['k', 'v']] } },
  { type: 'PUBACK', packetId: 1, reasonCode: 0x10, properties: { reasonString: 'no sub' } },
  { type: 'PUBREC', packetId: 2, reasonCode: 0x00, properties: {} },
  { type: 'PUBREL', packetId: 2, reasonCode: 0x00, properties: {} },
  { type: 'PUBCOMP', packetId: 2, reasonCode: 0x00, properties: {} },
  { type: 'SUBSCRIBE', packetId: 10, properties: { subscriptionIdentifier: 42 }, subscriptions: [{ topicFilter: 'a/+/b', qos: 2, noLocal: true, retainAsPublished: true, retainHandling: 2 }] },
  { type: 'SUBACK', packetId: 10, reasonCodes: [0x02], properties: {} },
  { type: 'UNSUBSCRIBE', packetId: 11, topicFilters: ['a/+/b'], properties: {} },
  { type: 'UNSUBACK', packetId: 11, reasonCodes: [0x00], properties: {} },
  { type: 'PINGREQ' },
  { type: 'PINGRESP' },
  { type: 'DISCONNECT', reasonCode: 0x04, properties: { reasonString: 'will' } },
  { type: 'AUTH', reasonCode: 0x18, properties: { authenticationMethod: 'PLAIN', authenticationData: Buffer.from('x') } }
]

describe('Phase 1 Audit: RFC Conformance & Hostile Wire Fuzzing', () => {
  it('throws MqttError(0x81) on every single truncated byte offset across all 15 packet types', () => {
    for (const pkt of ALL_PACKETS) {
      const wire = encode(pkt)
      for (let len = 0; len < wire.byteLength; len++) {
        const sliced = wire.subarray(0, len)
        assert.throws(
          () => decode(sliced),
          (err) => err instanceof MqttError && err.reasonCode === REASON.MALFORMED_PACKET,
          `Expected MqttError(0x81) for truncated ${pkt.type} at len=${len}/${wire.byteLength}`
        )
      }
    }
  })

  it('buffers every truncated prefix cleanly in MqttParser without corrupting state', () => {
    for (const pkt of ALL_PACKETS) {
      const wire = encode(pkt)
      for (let split = 1; split < wire.byteLength; split++) {
        const parser = createParser()
        const first = parser.push(wire.subarray(0, split))
        assert.deepEqual(first, [])
        const second = parser.push(wire.subarray(split))
        assert.equal(second.length, 1)
        assert.equal(second[0].type, pkt.type)
      }
    }
  })

  it('enforces CONNECT RFC invariants (protocol name, version 0x84, reserved flag 0x81, will QoS 3, receiveMaximum 0)', () => {
    // Non-5 protocol version -> 0x84
    const v4 = Buffer.from([0x10, 0x0c, 0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x04, 0x02, 0x00, 0x3c, 0x00, 0x00])
    assert.throws(
      () => decode(v4),
      (err) => err instanceof MqttError && err.reasonCode === REASON.UNSUPPORTED_PROTOCOL_VERSION
    )

    // Reserved CONNECT flag bit 0 set -> 0x81
    const badFlag = Buffer.from([0x10, 0x0d, 0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x05, 0x03, 0x00, 0x3c, 0x00, 0x00, 0x00])
    assert.throws(
      () => decode(badFlag),
      (err) => err instanceof MqttError && err.reasonCode === REASON.MALFORMED_PACKET
    )

    // Will QoS 3 -> 0x81
    const badWillQos = Buffer.from([0x10, 0x0d, 0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x05, 0x1e, 0x00, 0x3c, 0x00, 0x00, 0x00])
    assert.throws(
      () => decode(badWillQos),
      (err) => err instanceof MqttError && err.reasonCode === REASON.MALFORMED_PACKET
    )

    // receiveMaximum === 0 -> 0x82
    const rxZero = Buffer.from([
      0x10, 0x10,
      0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x05,
      0x02, 0x00, 0x3c,
      0x03, 0x21, 0x00, 0x00, // props: receiveMaximum = 0
      0x00, 0x00 // empty clientId
    ])
    assert.throws(
      () => decode(rxZero),
      (err) => err instanceof MqttError && err.reasonCode === REASON.PROTOCOL_ERROR
    )

    // CONNACK maximumQoS (0x24) >= 2 -> 0x82 Protocol Error (OASIS 3.2.2.3.4)
    assert.throws(
      () => encode({ type: 'CONNACK', reasonCode: 0x00, properties: { maximumQoS: 2 } }),
      (err) => err instanceof MqttError && err.reasonCode === REASON.PROTOCOL_ERROR
    )
    assert.throws(
      () => decode(Buffer.from([0x20, 0x05, 0x00, 0x00, 0x02, 0x24, 0x02])),
      (err) => err instanceof MqttError && err.reasonCode === REASON.PROTOCOL_ERROR
    )
  })

  it('enforces PUBLISH RFC invariants (empty topic without alias 0x82, topicAlias 0 0x82, QoS 0 dup 0x81)', () => {
    // PUBLISH QoS 0, DUP=1 -> 0x81
    assert.throws(
      () => decode(Buffer.from([0x38, 0x04, 0x00, 0x01, 0x61, 0x00])),
      (err) => err instanceof MqttError && err.reasonCode === REASON.MALFORMED_PACKET
    )

    // PUBLISH topic '' with NO topicAlias -> 0x82 Protocol Error
    assert.throws(
      () => decode(Buffer.from([0x30, 0x03, 0x00, 0x00, 0x00])),
      (err) => err instanceof MqttError && err.reasonCode === REASON.PROTOCOL_ERROR
    )

    // PUBLISH topicAlias === 0 -> 0x82 Protocol Error
    assert.throws(
      () => decode(Buffer.from([0x30, 0x07, 0x00, 0x01, 0x61, 0x03, 0x23, 0x00, 0x00])),
      (err) => err instanceof MqttError && err.reasonCode === REASON.PROTOCOL_ERROR
    )
  })

  it('enforces SUBSCRIBE RFC invariants (reserved bits 0x81, retainHandling=3 0x82, empty list 0x82, subscriptionIdentifier=0 0x82)', () => {
    // Reserved upper bits in Subscription Options (0x40) -> 0x81
    assert.throws(
      () => decode(Buffer.from([0x82, 0x07, 0x00, 0x01, 0x00, 0x00, 0x01, 0x61, 0x40])),
      (err) => err instanceof MqttError && err.reasonCode === REASON.MALFORMED_PACKET
    )

    // retainHandling === 3 (0x30) -> 0x82 Protocol Error
    assert.throws(
      () => decode(Buffer.from([0x82, 0x07, 0x00, 0x01, 0x00, 0x00, 0x01, 0x61, 0x30])),
      (err) => err instanceof MqttError && err.reasonCode === REASON.PROTOCOL_ERROR
    )

    // subscriptionIdentifier === 0 -> 0x82 Protocol Error
    assert.throws(
      () => decode(Buffer.from([0x82, 0x09, 0x00, 0x01, 0x02, 0x0b, 0x00, 0x00, 0x01, 0x61, 0x00])),
      (err) => err instanceof MqttError && err.reasonCode === REASON.PROTOCOL_ERROR
    )

    // Empty UNSUBSCRIBE filter list -> 0x82 Protocol Error
    assert.throws(
      () => decode(Buffer.from([0xa2, 0x03, 0x00, 0x01, 0x00])),
      (err) => err instanceof MqttError && err.reasonCode === REASON.PROTOCOL_ERROR
    )
  })

  it('sends DISCONNECT(0x82) and closes socket on second CONNECT packet (MQTT-3.1.0-2)', async () => {
    await using server = createServer()
    const c2s = new PassThrough()
    const s2c = new PassThrough()
    const serverStream = new PassThrough()
    serverStream._write = (c, e, cb) => s2c.write(c, e, cb)
    c2s.on('data', (c) => serverStream.push(c))

    server.handleStream(serverStream)
    const received = []
    const parser = createParser()
    s2c.on('data', (c) => received.push(...parser.push(c)))

    const closed = new Promise((resolve) => serverStream.once('close', resolve))
    c2s.write(encode({ type: 'CONNECT', clientId: 'dup-connect', keepAlive: 0 }))
    await new Promise((resolve) => setTimeout(resolve, 20))
    c2s.write(encode({ type: 'CONNECT', clientId: 'dup-connect', keepAlive: 0 }))
    await closed

    assert.equal(received[0].type, 'CONNACK')
    assert.equal(received[1].type, 'DISCONNECT')
    assert.equal(received[1].reasonCode, REASON.PROTOCOL_ERROR)
  })

  it('rejects client/server malformed random packet bytes without throwing uncaught RangeError/TypeError', () => {
    for (let i = 0; i < 64; i++) {
      const len = 1 + (i % 12)
      const garbage = Buffer.alloc(len, (i * 37) & 0xff)
      try {
        decode(garbage)
      } catch (err) {
        assert.ok(
          err instanceof MqttError,
          `Expected MqttError for garbage [${[...garbage]}], got ${err?.constructor?.name}: ${err?.message}`
        )
      }
    }
    assert.ok(new MqttClient({ connectTransport: () => new PassThrough() }) instanceof MqttClient)
  })
})
