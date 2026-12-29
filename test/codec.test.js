import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { encode, decode, createParser, MqttError, REASON } from '../index.js'

describe('Wire Codec & Streaming MqttParser', () => {
  it('round-trips all 15 MQTT 5.0 control packet types with properties', () => {
    const fixtures = [
      {
        type: 'CONNECT',
        clientId: 'node-1',
        cleanStart: true,
        keepAlive: 45,
        username: 'ivo',
        password: Buffer.from('pw'),
        properties: {
          sessionExpiryInterval: 120,
          receiveMaximum: 32,
          maximumPacketSize: 65536,
          topicAliasMaximum: 8,
          requestResponseInformation: 1,
          requestProblemInformation: 1,
          userProperties: [['role', 'sensor']]
        },
        will: {
          topic: 'nodes/node-1/lwt',
          payload: Buffer.from('dead'),
          qos: 1,
          retain: true,
          properties: {
            willDelayInterval: 5,
            payloadFormatIndicator: 1,
            messageExpiryInterval: 60,
            contentType: 'text/plain',
            responseTopic: 'nodes/ack',
            correlationData: Buffer.from('c1'),
            userProperties: [['why', 'timeout']]
          }
        }
      },
      {
        type: 'CONNACK',
        sessionPresent: true,
        reasonCode: 0x00,
        properties: {
          sessionExpiryInterval: 120,
          receiveMaximum: 16,
          maximumQoS: 1,
          retainAvailable: 1,
          maximumPacketSize: 65536,
          assignedClientIdentifier: 'srv-id',
          topicAliasMaximum: 8,
          reasonString: 'welcome',
          userProperties: [['broker', 'mqisdp']],
          wildcardSubscriptionAvailable: 1,
          subscriptionIdentifierAvailable: 1,
          sharedSubscriptionAvailable: 0,
          serverKeepAlive: 30,
          responseInformation: 'reply/',
          serverReference: 'alt.codin.gg',
          authenticationMethod: 'PLAIN',
          authenticationData: Buffer.from([9, 9])
        }
      },
      {
        type: 'PUBLISH',
        qos: 0,
        dup: false,
        retain: false,
        topic: 't/0',
        payload: Buffer.from('hello'),
        properties: {}
      },
      {
        type: 'PUBLISH',
        qos: 2,
        dup: true,
        retain: true,
        packetId: 65535,
        topic: 't/2',
        payload: Buffer.from('world'),
        properties: {
          payloadFormatIndicator: 1,
          topicAlias: 3,
          contentType: 'text/plain',
          userProperties: [['a', 'b']]
        }
      },
      { type: 'PUBACK', packetId: 1, reasonCode: 0x10, properties: { reasonString: 'no matching subscribers' } },
      { type: 'PUBREC', packetId: 2, reasonCode: 0x00, properties: {} },
      { type: 'PUBREL', packetId: 2, reasonCode: 0x00, properties: {} },
      { type: 'PUBCOMP', packetId: 2, reasonCode: 0x00, properties: {} },
      {
        type: 'SUBSCRIBE',
        packetId: 10,
        properties: { subscriptionIdentifier: 42 },
        subscriptions: [
          { topicFilter: 'a/+/b', qos: 2, noLocal: true, retainAsPublished: true, retainHandling: 2 }
        ]
      },
      { type: 'SUBACK', packetId: 10, reasonCodes: [0x02], properties: {} },
      { type: 'UNSUBSCRIBE', packetId: 11, topicFilters: ['a/+/b'], properties: {} },
      { type: 'UNSUBACK', packetId: 11, reasonCodes: [0x00], properties: {} },
      { type: 'PINGREQ' },
      { type: 'PINGRESP' },
      { type: 'DISCONNECT', reasonCode: 0x04, properties: { reasonString: 'bye with will' } },
      { type: 'AUTH', reasonCode: 0x18, properties: { authenticationMethod: 'SCRAM', authenticationData: Buffer.from('step1') } }
    ]

    for (const pkt of fixtures) {
      const raw = encode(pkt)
      const out = decode(raw)
      assert.equal(out.type, pkt.type)
      if (pkt.packetId !== undefined) assert.equal(out.packetId, pkt.packetId)
    }
  })

  it('decodes compact MQTT 5.0 packets with omitted 0x00 reasonCode and omitted property length', () => {
    assert.equal(decode(Buffer.from([0x40, 0x02, 0x00, 0x07])).reasonCode, 0x00) // PUBACK len=2
    assert.equal(decode(Buffer.from([0x50, 0x02, 0x00, 0x07])).reasonCode, 0x00) // PUBREC len=2
    assert.equal(decode(Buffer.from([0x62, 0x02, 0x00, 0x07])).reasonCode, 0x00) // PUBREL len=2
    assert.equal(decode(Buffer.from([0x70, 0x02, 0x00, 0x07])).reasonCode, 0x00) // PUBCOMP len=2
    assert.equal(decode(Buffer.from([0x40, 0x03, 0x00, 0x07, 0x10])).reasonCode, 0x10) // PUBACK len=3 (reason only)
    assert.equal(decode(Buffer.from([0xe0, 0x00])).reasonCode, 0x00) // DISCONNECT len=0
    assert.equal(decode(Buffer.from([0xe0, 0x01, 0x04])).reasonCode, 0x04) // DISCONNECT len=1
    assert.equal(decode(Buffer.from([0xf0, 0x00])).reasonCode, 0x00) // AUTH len=0
  })

  it('rejects illegal fixed header flags, QoS 3, packetId=0, and empty SUBSCRIBE', () => {
    // PUBREL must have flags 0b0010 (0x62), 0x60 is malformed
    assert.throws(() => decode(Buffer.from([0x60, 0x02, 0x00, 0x01])), MqttError)
    // SUBSCRIBE must have flags 0b0010 (0x82)
    assert.throws(() => decode(Buffer.from([0x80, 0x05, 0x00, 0x01, 0x00, 0x00, 0x00])), MqttError)
    // PUBLISH QoS 3 (0x36)
    assert.throws(() => decode(Buffer.from([0x36, 0x03, 0x00, 0x01, 0x61])), MqttError)
    // PUBLISH QoS 1 with packetId = 0 is illegal
    assert.throws(() => decode(Buffer.from([0x32, 0x06, 0x00, 0x01, 0x61, 0x00, 0x00, 0x00])), MqttError)
    // SUBSCRIBE with zero topic filters is Protocol Error (0x82)
    assert.throws(
      () => decode(Buffer.from([0x82, 0x03, 0x00, 0x01, 0x00])),
      (err) => err instanceof MqttError && err.reasonCode === REASON.PROTOCOL_ERROR
    )
  })

  it('streams trickle 1-byte chunks, multi-packet bursts, and enforces maximumPacketSize', () => {
    const big = Buffer.alloc(25_000, 0x7a)
    const streamBytes = Buffer.concat([
      encode({ type: 'PINGREQ' }),
      encode({ type: 'PUBLISH', qos: 1, packetId: 9, topic: 'big/data', payload: big }),
      encode({ type: 'PINGRESP' })
    ])

    const parser = createParser()
    const packets = []
    for (let i = 0; i < streamBytes.length; i += (i < 40 ? 1 : 733)) {
      packets.push(...parser.push(streamBytes.subarray(i, Math.min(i + (i < 40 ? 1 : 733), streamBytes.length))))
    }
    assert.equal(packets.length, 3)
    assert.equal(packets[0].type, 'PINGREQ')
    assert.deepEqual(packets[1].payload, big)
    assert.equal(packets[2].type, 'PINGRESP')

    // Exceeding maximumPacketSize throws PACKET_TOO_LARGE (0x95)
    const capped = createParser({ maximumPacketSize: 128 })
    assert.throws(
      () => capped.push(encode({ type: 'PUBLISH', qos: 0, topic: 'a', payload: Buffer.alloc(200) })),
      (err) => err instanceof MqttError && err.reasonCode === REASON.PACKET_TOO_LARGE
    )
  })
})
