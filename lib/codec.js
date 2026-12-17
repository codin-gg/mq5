import { MqttError, REASON } from './errors.js'
import { encodeVarint, decodeVarint } from './varint.js'
import { encodeUtf8, decodeUtf8, encodeBinary, decodeBinary } from './utf8.js'
import { encodeProperties, decodeProperties } from './props.js'

const TYPES = [null, 'CONNECT', 'CONNACK', 'PUBLISH', 'PUBACK', 'PUBREC', 'PUBREL', 'PUBCOMP', 'SUBSCRIBE', 'SUBACK', 'UNSUBSCRIBE', 'UNSUBACK', 'PINGREQ', 'PINGRESP', 'DISCONNECT', 'AUTH']
const TYPE_IDS = Object.fromEntries(TYPES.map((t, i) => [t, i]).slice(1))
const FIXED_FLAGS = { PUBREL: 0x02, SUBSCRIBE: 0x02, UNSUBSCRIBE: 0x02 }
const MQTT_PROTO_HEADER = Uint8Array.from([0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x05])
const encoder = new TextEncoder()
const u16 = (n) => Uint8Array.from([(n >>> 8) & 0xff, n & 0xff])
const bad = (msg, code = REASON.MALFORMED_PACKET) => { throw new MqttError(msg, code) }
const readU16 = (buf, pos) => pos + 2 <= buf.byteLength ? (buf[pos] << 8) | buf[pos + 1] : bad('Truncated uint16')
const assertPacketId = (id) => (Number.isInteger(id) && id >= 1 && id <= 65_535) ? id : bad(`Invalid packetId: ${id}`)
const readPacketId = (buf, pos) => assertPacketId(readU16(buf, pos))
const assertEnd = (buf, pos) => { if (pos !== buf.byteLength) bad('Trailing bytes in packet') }

export function framePacket (type, flags, parts) {
  const typeId = TYPE_IDS[type] || bad(`Unknown packet type: ${type}`)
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
  if (buf.byteLength < 2) bad('Truncated fixed header')
  const type = TYPES[buf[0] >>> 4] || bad('Invalid packet type 0')
  const flags = buf[0] & 0x0f
  if (type !== 'PUBLISH' && flags !== (FIXED_FLAGS[type] ?? 0x00)) bad(`Invalid flags for ${type}`)
  const rem = decodeVarint(buf, 1)
  if (!rem || 1 + rem.bytesRead + rem.value > buf.byteLength) bad('Incomplete packet')
  const start = 1 + rem.bytesRead
  return { type, flags, body: buf.subarray(start, start + rem.value), totalLength: start + rem.value }
}

function encodeAck (pkt) {
  const id = u16(assertPacketId(pkt.packetId))
  const rc = pkt.reasonCode ?? 0x00
  const props = encodeProperties(pkt.properties, pkt.type)
  const flags = FIXED_FLAGS[pkt.type] ?? 0x00
  if (rc === 0x00 && props.byteLength === 1) return framePacket(pkt.type, flags, [id])
  return framePacket(pkt.type, flags, props.byteLength === 1 ? [id, Uint8Array.from([rc])] : [id, Uint8Array.from([rc]), props])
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
  if (!pkt.reasonCodes?.length) bad(`Empty ${pkt.type} reasonCodes`, REASON.PROTOCOL_ERROR)
  return framePacket(pkt.type, 0, [u16(assertPacketId(pkt.packetId)), encodeProperties(pkt.properties, pkt.type), Uint8Array.from(pkt.reasonCodes)])
}
const makeDecodeReasonAck = (type) => (body) => {
  const packetId = readPacketId(body, 0)
  const props = decodeProperties(body, 2, type)
  if (2 + props.bytesRead >= body.byteLength) bad(`Empty ${type} payload`, REASON.PROTOCOL_ERROR)
  return { type, packetId, properties: props.properties, reasonCodes: [...body.subarray(2 + props.bytesRead)] }
}

function encodeStatus (pkt) {
  const rc = pkt.reasonCode ?? 0x00
  const props = encodeProperties(pkt.properties, pkt.type)
  if (rc === 0x00 && props.byteLength === 1) return framePacket(pkt.type, 0, [])
  return framePacket(pkt.type, 0, props.byteLength === 1 ? [Uint8Array.from([rc])] : [Uint8Array.from([rc]), props])
}
const makeDecodeStatus = (type) => (body) => {
  if (body.byteLength === 0) return { type, reasonCode: 0x00, properties: {} }
  if (body.byteLength === 1) return { type, reasonCode: body[0], properties: {} }
  const props = decodeProperties(body, 1, type)
  assertEnd(body, 1 + props.bytesRead)
  return { type, reasonCode: body[0], properties: props.properties }
}

const ENCODERS = {
  CONNECT (pkt) {
    const w = pkt.will
    const hasUser = pkt.username !== undefined
    const hasPass = pkt.password !== undefined
    const flags = ((pkt.cleanStart ?? true) ? 0x02 : 0) | (w ? 0x04 | (((w.qos ?? 0) & 0x03) << 3) | (w.retain ? 0x20 : 0) : 0) | (hasPass ? 0x40 : 0) | (hasUser ? 0x80 : 0)
    const parts = [MQTT_PROTO_HEADER, Uint8Array.from([flags]), u16(pkt.keepAlive ?? 60), encodeProperties(pkt.properties, 'CONNECT'), encodeUtf8(pkt.clientId ?? '')]
    if (w) parts.push(encodeProperties(w.properties, 'WILL'), encodeUtf8(w.topic), encodeBinary(w.payload ?? new Uint8Array(0)))
    if (hasUser) parts.push(encodeUtf8(pkt.username))
    if (hasPass) parts.push(encodeBinary(pkt.password))
    return framePacket('CONNECT', 0, parts)
  },
  CONNACK: (pkt) => framePacket('CONNACK', 0, [Uint8Array.from([pkt.sessionPresent ? 0x01 : 0x00, pkt.reasonCode ?? 0x00]), encodeProperties(pkt.properties, 'CONNACK')]),
  PUBLISH (pkt) {
    const qos = pkt.qos ?? 0
    if (qos < 0 || qos > 2) bad(`Invalid QoS ${qos}`)
    const topic = pkt.topic ?? ''
    if (topic.includes('+') || topic.includes('#')) bad('Wildcard in PUBLISH topic', REASON.PROTOCOL_ERROR)
    const parts = [encodeUtf8(topic)]
    if (qos > 0) parts.push(u16(assertPacketId(pkt.packetId)))
    parts.push(encodeProperties(pkt.properties, 'PUBLISH'))
    const payload = pkt.payload === undefined ? new Uint8Array(0) : (typeof pkt.payload === 'string' ? encoder.encode(pkt.payload) : pkt.payload)
    if (payload.byteLength > 0) parts.push(payload)
    return framePacket('PUBLISH', (pkt.dup && qos > 0 ? 0x08 : 0) | (qos << 1) | (pkt.retain ? 0x01 : 0), parts)
  },
  ...Object.fromEntries(['PUBACK', 'PUBREC', 'PUBREL', 'PUBCOMP'].map((k) => [k, encodeAck])),
  SUBSCRIBE (pkt) {
    if (!pkt.subscriptions?.length) bad('Empty SUBSCRIBE', REASON.PROTOCOL_ERROR)
    const parts = [u16(assertPacketId(pkt.packetId)), encodeProperties(pkt.properties, 'SUBSCRIBE')]
    for (const s of pkt.subscriptions) {
      const opts = ((s.qos ?? 0) & 0x03) | (s.noLocal ? 0x04 : 0) | (s.retainAsPublished ? 0x08 : 0) | (((s.retainHandling ?? 0) & 0x03) << 4)
      parts.push(encodeUtf8(s.topicFilter), Uint8Array.from([opts]))
    }
    return framePacket('SUBSCRIBE', 0x02, parts)
  },
  SUBACK: encodeReasonAck,
  UNSUBSCRIBE (pkt) {
    if (!pkt.topicFilters?.length) bad('Empty UNSUBSCRIBE', REASON.PROTOCOL_ERROR)
    const parts = [u16(assertPacketId(pkt.packetId)), encodeProperties(pkt.properties, 'UNSUBSCRIBE')]
    for (const tf of pkt.topicFilters) parts.push(encodeUtf8(tf))
    return framePacket('UNSUBSCRIBE', 0x02, parts)
  },
  UNSUBACK: encodeReasonAck,
  PINGREQ: () => Buffer.from([0xc0, 0x00]),
  PINGRESP: () => Buffer.from([0xd0, 0x00]),
  DISCONNECT: encodeStatus,
  AUTH: encodeStatus
}

const DECODERS = {
  CONNECT (body) {
    const proto = decodeUtf8(body, 0)
    let pos = proto.bytesRead
    if (proto.value !== 'MQTT' || pos + 4 > body.byteLength) bad('Invalid protocol header')
    const version = body[pos++]
    if (version !== 5) bad(`Unsupported version ${version}`, REASON.UNSUPPORTED_PROTOCOL_VERSION)
    const cFlags = body[pos++]
    const willFlag = (cFlags & 0x04) !== 0
    const willQos = (cFlags >>> 3) & 0x03
    const willRetain = (cFlags & 0x20) !== 0
    if ((cFlags & 0x01) !== 0 || willQos === 3 || (!willFlag && (willQos !== 0 || willRetain))) bad('Invalid CONNECT flags')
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
    if (body.byteLength < 2 || (body[0] & 0xfe) !== 0) bad('Malformed CONNACK')
    const props = body.byteLength === 2 ? { properties: {}, bytesRead: 0 } : decodeProperties(body, 2, 'CONNACK')
    assertEnd(body, 2 + props.bytesRead)
    return { type: 'CONNACK', sessionPresent: (body[0] & 0x01) === 1, reasonCode: body[1], properties: props.properties }
  },
  PUBLISH (body, flags) {
    const dup = (flags & 0x08) !== 0
    const qos = (flags >>> 1) & 0x03
    if (qos === 3 || (qos === 0 && dup)) bad('Invalid PUBLISH flags')
    const t = decodeUtf8(body, 0)
    if (t.value.includes('+') || t.value.includes('#')) bad('Wildcard in PUBLISH topic', REASON.PROTOCOL_ERROR)
    let pos = t.bytesRead
    const packetId = qos > 0 ? (pos += 2, readPacketId(body, pos - 2)) : undefined
    const props = decodeProperties(body, pos, 'PUBLISH'); pos += props.bytesRead
    if (t.value.length === 0 && props.properties.topicAlias === undefined) bad('Empty PUBLISH topic without topicAlias', REASON.PROTOCOL_ERROR)
    const out = { type: 'PUBLISH', qos, dup, retain: (flags & 0x01) !== 0, topic: t.value, properties: props.properties, payload: Buffer.from(body.subarray(pos)) }
    if (packetId !== undefined) out.packetId = packetId
    return out
  },
  ...Object.fromEntries(['PUBACK', 'PUBREC', 'PUBREL', 'PUBCOMP'].map((k) => [k, makeDecodeAck(k)])),
  SUBSCRIBE (body) {
    const packetId = readPacketId(body, 0)
    const props = decodeProperties(body, 2, 'SUBSCRIBE')
    let pos = 2 + props.bytesRead
    if (pos >= body.byteLength) bad('Empty SUBSCRIBE payload', REASON.PROTOCOL_ERROR)
    const subscriptions = []
    while (pos < body.byteLength) {
      const tf = decodeUtf8(body, pos); pos += tf.bytesRead
      if (pos >= body.byteLength) bad('Truncated SUBSCRIBE options')
      const opts = body[pos++]
      if ((opts & 0xc0) !== 0 || (opts & 0x03) === 3) bad('Invalid SUBSCRIBE options')
      if (((opts >>> 4) & 0x03) === 3) bad('Invalid retainHandling option 3', REASON.PROTOCOL_ERROR)
      subscriptions.push({ topicFilter: tf.value, qos: opts & 0x03, noLocal: Boolean(opts & 0x04), retainAsPublished: Boolean(opts & 0x08), retainHandling: (opts >>> 4) & 0x03 })
    }
    return { type: 'SUBSCRIBE', packetId, properties: props.properties, subscriptions }
  },
  SUBACK: makeDecodeReasonAck('SUBACK'),
  UNSUBSCRIBE (body) {
    const packetId = readPacketId(body, 0)
    const props = decodeProperties(body, 2, 'UNSUBSCRIBE')
    let pos = 2 + props.bytesRead
    if (pos >= body.byteLength) bad('Empty UNSUBSCRIBE payload', REASON.PROTOCOL_ERROR)
    const topicFilters = []
    while (pos < body.byteLength) { const tf = decodeUtf8(body, pos); pos += tf.bytesRead; topicFilters.push(tf.value) }
    return { type: 'UNSUBSCRIBE', packetId, properties: props.properties, topicFilters }
  },
  UNSUBACK: makeDecodeReasonAck('UNSUBACK'),
  PINGREQ: (body) => { assertEnd(body, 0); return { type: 'PINGREQ' } },
  PINGRESP: (body) => { assertEnd(body, 0); return { type: 'PINGRESP' } },
  DISCONNECT: makeDecodeStatus('DISCONNECT'),
  AUTH: makeDecodeStatus('AUTH')
}

export function encode (pkt) {
  return (ENCODERS[pkt?.type] || (() => bad(`Unsupported packet type: ${pkt?.type}`)))(pkt)
}
export function decode (buf) {
  const { type, flags, body } = parseHeader(buf)
  return DECODERS[type](body, flags)
}
