import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { MqttError, REASON } from '../lib/errors.js'
import { encodeVarint, decodeVarint, varintLength } from '../lib/varint.js'
import { encodeUtf8, decodeUtf8 } from '../lib/utf8.js'
import { encodeProperties, decodeProperties } from '../lib/props.js'

describe('Primitives: Varint, UTF-8 & Properties', () => {
  it('encodes and decodes OASIS spec boundary varints (0, 127, 128, 16383, 16384, 2097151, 268435455)', () => {
    const cases = [
      [0, [0x00]],
      [127, [0x7f]],
      [128, [0x80, 0x01]],
      [16_383, [0xff, 0x7f]],
      [16_384, [0x80, 0x80, 0x01]],
      [2_097_151, [0xff, 0xff, 0x7f]],
      [2_097_152, [0x80, 0x80, 0x80, 0x01]],
      [268_435_455, [0xff, 0xff, 0xff, 0x7f]]
    ]

    for (const [val, bytes] of cases) {
      assert.equal(varintLength(val), bytes.length)
      const encoded = encodeVarint(val)
      assert.deepEqual([...encoded], bytes)
      const res = decodeVarint(encoded, 0)
      assert.deepEqual(res, { value: val, bytesRead: bytes.length })
    }
  })

  it('returns null on incomplete varint buffer and throws MqttError(0x81) on >4 bytes or negative/overflow', () => {
    assert.equal(decodeVarint(Uint8Array.from([0x80, 0x80]), 0), null)
    assert.throws(() => encodeVarint(-1), RangeError)
    assert.throws(() => encodeVarint(268_435_456), RangeError)
    assert.throws(
      () => decodeVarint(Uint8Array.from([0x80, 0x80, 0x80, 0x80, 0x01]), 0),
      (err) => err instanceof MqttError && err.reasonCode === REASON.MALFORMED_PACKET
    )
  })

  it('encodes/decodes valid UTF-8 and rejects U+0000, lone surrogates, and >65535 byte strings', () => {
    const buf = encodeUtf8('Sliema 🇲🇹 / Tignale')
    const { value, bytesRead } = decodeUtf8(buf, 0)
    assert.equal(value, 'Sliema 🇲🇹 / Tignale')
    assert.equal(bytesRead, buf.byteLength)

    // Null char U+0000 forbidden by MQTT-1.5.4-2
    assert.throws(() => encodeUtf8('bad\u0000str'), MqttError)
    assert.throws(
      () => decodeUtf8(Uint8Array.from([0x00, 0x03, 0x61, 0x00, 0x62]), 0),
      (err) => err instanceof MqttError && err.reasonCode === REASON.MALFORMED_PACKET
    )

    // Lone UTF-16 surrogate U+D800 forbidden by MQTT-1.5.4-1
    assert.throws(() => encodeUtf8('bad\ud800str'), MqttError)

    // Invalid raw UTF-8 byte sequence 0xff
    assert.throws(
      () => decodeUtf8(Uint8Array.from([0x00, 0x02, 0xff, 0xfe]), 0),
      (err) => err instanceof MqttError && err.reasonCode === REASON.MALFORMED_PACKET
    )

    // >65535 bytes
    assert.throws(() => encodeUtf8('a'.repeat(65_536)), RangeError)
  })

  it('round-trips single & multi-value properties and throws 0x82 on duplicate single-value property', () => {
    const props = {
      payloadFormatIndicator: 1,
      messageExpiryInterval: 3600,
      contentType: 'application/json',
      responseTopic: 'rpc/reply',
      correlationData: Uint8Array.from([0xde, 0xad]),
      subscriptionIdentifiers: [1, 128],
      topicAlias: 4,
      userProperties: [['k1', 'v1'], ['k1', 'v2']]
    }

    const bin = encodeProperties(props, 'PUBLISH')
    const { properties, bytesRead } = decodeProperties(bin, 0, 'PUBLISH')
    assert.equal(bytesRead, bin.byteLength)
    assert.equal(properties.contentType, 'application/json')
    assert.deepEqual(properties.subscriptionIdentifiers, [1, 128])
    assert.deepEqual(properties.userProperties, [['k1', 'v1'], ['k1', 'v2']])
    assert.deepEqual([...properties.correlationData], [0xde, 0xad])

    // Duplicate contentType (0x03) -> Protocol Error (0x82)
    const dup = Uint8Array.from([
      0x08,
      0x03, 0x00, 0x01, 0x61,
      0x03, 0x00, 0x01, 0x62
    ])
    assert.throws(
      () => decodeProperties(dup, 0, 'PUBLISH'),
      (err) => err instanceof MqttError && err.reasonCode === REASON.PROTOCOL_ERROR
    )

    // Property invalid for packet type (e.g. willDelayInterval 0x18 on PUBLISH) -> Protocol Error (0x82)
    const wrongPktProp = Uint8Array.from([0x05, 0x18, 0x00, 0x00, 0x00, 0x05])
    assert.throws(
      () => decodeProperties(wrongPktProp, 0, 'PUBLISH'),
      (err) => err instanceof MqttError && err.reasonCode === REASON.PROTOCOL_ERROR
    )
  })
})
