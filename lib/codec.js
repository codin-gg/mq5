import { MqttError, REASON } from './errors.js'
import { encodeVarint, decodeVarint } from './varint.js'
import { encodeUtf8, decodeUtf8, encodeBinary, decodeBinary } from './utf8.js'
import { encodeProperties, decodeProperties } from './props.js'

const TYPES = [
  null, 'CONNECT', 'CONNACK', 'PUBLISH', 'PUBACK', 'PUBREC', 'PUBREL', 'PUBCOMP',
  'SUBSCRIBE', 'SUBACK', 'UNSUBSCRIBE', 'UNSUBACK', 'PINGREQ', 'PINGRESP', 'DISCONNECT', 'AUTH'
]
const TYPE_IDS = Object.fromEntries(TYPES.map((t, i) => [t, i]).slice(1))
const FIXED_FLAGS = { PUBREL: 0x02, SUBSCRIBE: 0x02, UNSUBSCRIBE: 0x02 }
const MQTT_PROTO_HEADER = Uint8Array.from([0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x05])
const encoder = new TextEncoder()
const u16 = (n) => Uint8Array.from([(n >>> 8) & 0xff, n & 0xff])

function readU16 (buf, pos) {
  if (pos + 2 > buf.byteLength) throw new MqttError('Truncated uint16', REASON.MALFORMED_PACKET)
  return (buf[pos] << 8) | buf[pos + 1]
}
function assertPacketId (id) {
  if (!Number.isInteger(id) || id < 1 || id > 65_535) throw new MqttError(`Invalid packetId: ${id}`, REASON.MALFORMED_PACKET)
  return id
}
const readPacketId = (buf, pos) => assertPacketId(readU16(buf, pos))
function assertEnd (buf, pos) {
  if (pos !== buf.byteLength) throw new MqttError('Trailing bytes in packet', REASON.MALFORMED_PACKET)
}

export function framePacket (type, flags, parts) {
  const typeId = TYPE_IDS[type]
  if (!typeId) throw new MqttError(`Unknown packet type: ${type}`, REASON.MALFORMED_PACKET)
  let bodyLen = 0
  for (const p of parts) bodyLen += p.byteLength
  const rem = encodeVarint(bodyLen)
  const out = Buffer.allocUnsafe(1 + rem.byteLength + bodyLen)
  out[0] = (typeId << 4) | (flags & 0x0f)
  out.set(rem, 1)
  let pos = 1 + rem.byteLength
  for (const p of parts) { out.set(p, pos); pos += p.byteLength }
  return out
}

export function parseHeader (buf) {
  if (buf.byteLength < 2) throw new MqttError('Truncated fixed header', REASON.MALFORMED_PACKET)
  const type = TYPES[buf[0] >>> 4]
  const flags = buf[0] & 0x0f
  if (!type) throw new MqttError('Invalid packet type 0', REASON.MALFORMED_PACKET)
  if (type !== 'PUBLISH' && flags !== (FIXED_FLAGS[type] ?? 0x00)) {
    throw new MqttError(`Invalid fixed header flags for ${type}`, REASON.MALFORMED_PACKET)
  }
  const rem = decodeVarint(buf, 1)
  if (!rem || 1 + rem.bytesRead + rem.value > buf.byteLength) throw new MqttError('Incomplete packet', REASON.MALFORMED_PACKET)
  const start = 1 + rem.bytesRead
  return { type, flags, body: buf.subarray(start, start + rem.value), totalLength: start + rem.value }
}

function encodeAck (pkt) {
  const id = u16(assertPacketId(pkt.packetId))
  const rc = pkt.reasonCode ?? 0x00
  const props = encodeProperties(pkt.properties, pkt.type)
  const flags = FIXED_FLAGS[pkt.type] ?? 0x00
  if (rc === 0x00 && props.byteLength === 1) return framePacket(pkt.type, flags, [id])
  if (props.byteLength === 1) return framePacket(pkt.type, flags, [id, Uint8Array.from([rc])])
  return framePacket(pkt.type, flags, [id, Uint8Array.from([rc]), props])
}

const makeDecodeAck = (type) => (body) => {
  const packetId = readPacketId(body, 0)
  if (body.byteLength === 2) return { type, packetId, reasonCode: 0x00, properties: {} }
  if (body.byteLength === 3) return { type, packetId, reasonCode: body[2], properties: {} }
  const props = decodeProperties(body, 3, type)
  assertEnd(body, 3 + props.bytesRead)
  return { type, packetId, reasonCode: body[2], properties: props.properties }
}

function encodeReasonAck (pkt) {
  if (!pkt.reasonCodes?.length) throw new MqttError(`Empty ${pkt.type} reasonCodes`, REASON.PROTOCOL_ERROR)
  return framePacket(pkt.type, 0, [u16(assertPacketId(pkt.packetId)), encodeProperties(pkt.properties, pkt.type), Uint8Array.from(pkt.reasonCodes)])
}

const makeDecodeReasonAck = (type) => (body) => {
  const packetId = readPacketId(body, 0)
  const props = decodeProperties(body, 2, type)
  const pos = 2 + props.bytesRead
  if (pos >= body.byteLength) throw new MqttError(`Empty ${type} payload`, REASON.PROTOCOL_ERROR)
  return { type, packetId, properties: props.properties, reasonCodes: [...body.subarray(pos)] }
}

const ENCODERS = {
  CONNECT (pkt) {
    const will = pkt.will
    const hasUser = pkt.username !== undefined
    const hasPass = pkt.password !== undefined
    const flags = ((pkt.cleanStart ?? true) ? 0x02 : 0) |
      (will ? 0x04 | (((will.qos ?? 0) & 0x03) << 3) | (will.retain ? 0x20 : 0) : 0) |
      (hasPass ? 0x40 : 0) | (hasUser ? 0x80 : 0)
    const parts = [MQTT_PROTO_HEADER, Uint8Array.from([flags]), u16(pkt.keepAlive ?? 60), encodeProperties(pkt.properties, 'CONNECT'), encodeUtf8(pkt.clientId ?? '')]
    if (will) parts.push(encodeProperties(will.properties, 'WILL'), encodeUtf8(will.topic), encodeBinary(will.payload ?? new Uint8Array(0)))
    if (hasUser) parts.push(encodeUtf8(pkt.username))
    if (hasPass) parts.push(encodeBinary(pkt.password))
    return framePacket('CONNECT', 0, parts)
  },
  CONNACK (pkt) {
    return framePacket('CONNACK', 0, [Uint8Array.from([pkt.sessionPresent ? 0x01 : 0x00, pkt.reasonCode ?? 0x00]), encodeProperties(pkt.properties, 'CONNACK')])
  },
  PUBLISH (pkt) {
    const qos = pkt.qos ?? 0
    if (qos < 0 || qos > 2) throw new MqttError(`Invalid QoS ${qos}`, REASON.MALFORMED_PACKET)
    const topic = pkt.topic ?? ''
    if (topic.includes('+') || topic.includes('#')) throw new MqttError('Wildcard in PUBLISH topic', REASON.PROTOCOL_ERROR)
    const parts = [encodeUtf8(topic)]
    if (qos > 0) parts.push(u16(assertPacketId(pkt.packetId)))
    parts.push(encodeProperties(pkt.properties, 'PUBLISH'))
    const payload = pkt.payload === undefined ? new Uint8Array(0) : (typeof pkt.payload === 'string' ? encoder.encode(pkt.payload) : pkt.payload)
    if (payload.byteLength > 0) parts.push(payload)
    return framePacket('PUBLISH', (pkt.dup && qos > 0 ? 0x08 : 0) | (qos << 1) | (pkt.retain ? 0x01 : 0), parts)
  },
  PUBACK: encodeAck,
  PUBREC: encodeAck,
  PUBREL: encodeAck,
  PUBCOMP: encodeAck,
  SUBSCRIBE (pkt) {
    if (!pkt.subscriptions?.length) throw new MqttError('Empty SUBSCRIBE', REASON.PROTOCOL_ERROR)
    const parts = [u16(assertPacketId(pkt.packetId)), encodeProperties(pkt.properties, 'SUBSCRIBE')]
    for (const s of pkt.subscriptions) {
      const opts = ((s.qos ?? 0) & 0x03) | (s.noLocal ? 0x04 : 0) | (s.retainAsPublished ? 0x08 : 0) | (((s.retainHandling ?? 0) & 0x03) << 4)
      parts.push(encodeUtf8(s.topicFilter), Uint8Array.from([opts]))
    }
    return framePacket('SUBSCRIBE', 0x02, parts)
  },
  SUBACK: encodeReasonAck,
  UNSUBSCRIBE (pkt) {
    if (!pkt.topicFilters?.length) throw new MqttError('Empty UNSUBSCRIBE', REASON.PROTOCOL_ERROR)
    const parts = [u16(assertPacketId(pkt.packetId)), encodeProperties(pkt.properties, 'UNSUBSCRIBE')]
    for (const tf of pkt.topicFilters) parts.push(encodeUtf8(tf))
    return framePacket('UNSUBSCRIBE', 0x02, parts)
  },
  UNSUBACK: encodeReasonAck
}

const DECODERS = {
  CONNECT (body) {
    const proto = decodeUtf8(body, 0)
    let pos = proto.bytesRead
    if (proto.value !== 'MQTT' || pos + 4 > body.byteLength) throw new MqttError('Invalid protocol header', REASON.MALFORMED_PACKET)
    const version = body[pos++]
    if (version !== 5) throw new MqttError(`Unsupported version ${version}`, REASON.UNSUPPORTED_PROTOCOL_VERSION)
    const cFlags = body[pos++]
    const willFlag = (cFlags & 0x04) !== 0
    const willQos = (cFlags >>> 3) & 0x03
    const willRetain = (cFlags & 0x20) !== 0
    if ((cFlags & 0x01) !== 0 || willQos === 3 || (!willFlag && (willQos !== 0 || willRetain))) throw new MqttError('Invalid CONNECT flags', REASON.MALFORMED_PACKET)
    const keepAlive = readU16(body, pos); pos += 2
    const props = decodeProperties(body, pos, 'CONNECT'); pos += props.bytesRead
    const cid = decodeUtf8(body, pos); pos += cid.bytesRead
    const out = { type: 'CONNECT', clientId: cid.value, cleanStart: (cFlags & 0x02) !== 0, keepAlive, properties: props.properties }
    if (willFlag) {
      const wp = decodeProperties(body, pos, 'WILL'); pos += wp.bytesRead
      const wt = decodeUtf8(body, pos); pos += wt.bytesRead
      const wpl = decodeBinary(body, pos); pos += wpl.bytesRead
      out.will = { topic: wt.value, payload: wpl.value, qos: willQos, retain: willRetain, properties: wp.properties }
    }
    if (cFlags & 0x80) { const u = decodeUtf8(body, pos); pos += u.bytesRead; out.username = u.value }
    if (cFlags & 0x40) { const p = decodeBinary(body, pos); pos += p.bytesRead; out.password = p.value }
    assertEnd(body, pos)
    return out
  },
  CONNACK (body) {
    if (body.byteLength < 2 || (body[0] & 0xfe) !== 0) throw new MqttError('Malformed CONNACK', REASON.MALFORMED_PACKET)
    const props = body.byteLength === 2 ? { properties: {}, bytesRead: 0 } : decodeProperties(body, 2, 'CONNACK')
    assertEnd(body, 2 + props.bytesRead)
    return { type: 'CONNACK', sessionPresent: (body[0] & 0x01) === 1, reasonCode: body[1], properties: props.properties }
  },
  PUBLISH (body, flags) {
    const dup = (flags & 0x08) !== 0
    const qos = (flags >>> 1) & 0x03
    if (qos === 3 || (qos === 0 && dup)) throw new MqttError('Invalid PUBLISH flags', REASON.MALFORMED_PACKET)
    const t = decodeUtf8(body, 0)
    if (t.value.includes('+') || t.value.includes('#')) throw new MqttError('Wildcard in PUBLISH topic', REASON.PROTOCOL_ERROR)
    let pos = t.bytesRead
    let packetId
    if (qos > 0) { packetId = readPacketId(body, pos); pos += 2 }
    const props = decodeProperties(body, pos, 'PUBLISH'); pos += props.bytesRead
    const out = { type: 'PUBLISH', qos, dup, retain: (flags & 0x01) !== 0, topic: t.value, properties: props.properties, payload: Buffer.from(body.subarray(pos)) }
    if (packetId !== undefined) out.packetId = packetId
    return out
  },
  PUBACK: makeDecodeAck('PUBACK'),
  PUBREC: makeDecodeAck('PUBREC'),
  PUBREL: makeDecodeAck('PUBREL'),
  PUBCOMP: makeDecodeAck('PUBCOMP'),
  SUBSCRIBE (body) {
    const packetId = readPacketId(body, 0)
    const props = decodeProperties(body, 2, 'SUBSCRIBE')
    let pos = 2 + props.bytesRead
    if (pos >= body.byteLength) throw new MqttError('Empty SUBSCRIBE payload', REASON.PROTOCOL_ERROR)
    const subscriptions = []
    while (pos < body.byteLength) {
      const tf = decodeUtf8(body, pos); pos += tf.bytesRead
      if (pos >= body.byteLength) throw new MqttError('Truncated SUBSCRIBE options', REASON.MALFORMED_PACKET)
      const opts = body[pos++]
      const qos = opts & 0x03
      const retainHandling = (opts >>> 4) & 0x03
      if ((opts & 0xc0) !== 0 || qos === 3 || retainHandling === 3) throw new MqttError('Invalid SUBSCRIBE options', REASON.MALFORMED_PACKET)
      subscriptions.push({ topicFilter: tf.value, qos, noLocal: Boolean(opts & 0x04), retainAsPublished: Boolean(opts & 0x08), retainHandling })
    }
    return { type: 'SUBSCRIBE', packetId, properties: props.properties, subscriptions }
  },
  SUBACK: makeDecodeReasonAck('SUBACK'),
  UNSUBSCRIBE (body) {
    const packetId = readPacketId(body, 0)
    const props = decodeProperties(body, 2, 'UNSUBSCRIBE')
    let pos = 2 + props.bytesRead
    if (pos >= body.byteLength) throw new MqttError('Empty UNSUBSCRIBE payload', REASON.PROTOCOL_ERROR)
    const topicFilters = []
    while (pos < body.byteLength) {
      const tf = decodeUtf8(body, pos); pos += tf.bytesRead
      topicFilters.push(tf.value)
    }
    return { type: 'UNSUBSCRIBE', packetId, properties: props.properties, topicFilters }
  },
  UNSUBACK: makeDecodeReasonAck('UNSUBACK')
}

export function encode (pkt) {
  const fn = ENCODERS[pkt?.type]
  if (!fn) throw new MqttError(`Unsupported packet type: ${pkt?.type}`, REASON.MALFORMED_PACKET)
  return fn(pkt)
}

export function decode (buf) {
  const { type, flags, body } = parseHeader(buf)
  return DECODERS[type](body, flags)
}
