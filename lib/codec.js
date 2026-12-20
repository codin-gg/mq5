import { MqttError, REASON } from './errors.js'
import { encodeVarint, decodeVarint } from './varint.js'
import { encodeUtf8, decodeUtf8, encodeBinary, decodeBinary } from './utf8.js'
import { encodeProperties, decodeProperties } from './props.js'

const TYPES = [null, 'CONNECT', 'CONNACK', 'PUBLISH', 'PUBACK', 'PUBREC', 'PUBREL', 'PUBCOMP', 'SUBSCRIBE', 'SUBACK', 'UNSUBSCRIBE', 'UNSUBACK', 'PINGREQ', 'PINGRESP', 'DISCONNECT', 'AUTH']
const TYPE_IDS = Object.fromEntries(TYPES.map((t, i) => [t, i]).slice(1))
const FIXED_FLAGS = { PUBREL: 0x02, SUBSCRIBE: 0x02, UNSUBSCRIBE: 0x02 }
const PROTO_HEADER = Uint8Array.of(0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x05)
const encoder = new TextEncoder()
const u16 = (n) => { const b = new Uint8Array(2); b[0] = (n >>> 8) & 0xff; b[1] = n & 0xff; return b }
const bad = (msg, code = REASON.MALFORMED_PACKET) => { throw new MqttError(msg, code) }
const assertId = (id) => (Number.isInteger(id) && id >= 1 && id <= 65_535) ? id : bad(`Invalid packetId: ${id}`)

class Reader {
  #b
  #p = 0
  constructor (b) { this.#b = b }
  get more () { return this.#p < this.#b.byteLength }
  #adv (r) { this.#p += r.bytesRead; return r }
  byte () { return this.#p < this.#b.byteLength ? this.#b[this.#p++] : bad('Truncated byte') }
  u16 () { return this.#p + 2 <= this.#b.byteLength ? ((this.#b[this.#p++] << 8) | this.#b[this.#p++]) : bad('Truncated uint16') }
  id () { return assertId(this.u16()) }
  str () { return this.#adv(decodeUtf8(this.#b, this.#p)).value }
  bin () { return this.#adv(decodeBinary(this.#b, this.#p)).value }
  props (t) { return this.#adv(decodeProperties(this.#b, this.#p, t)).properties }
  rest () { return Buffer.from(this.#b.subarray(this.#p)) }
  end () { if (this.#p !== this.#b.byteLength) bad('Trailing bytes in packet') }
}

function frame (type, flags, parts) {
  let bodyLen = 0
  for (const p of parts) bodyLen += p.byteLength
  const rem = encodeVarint(bodyLen)
  const out = Buffer.allocUnsafe(1 + rem.byteLength + bodyLen)
  out[0] = (TYPE_IDS[type] << 4) | flags
  out.set(rem, 1)
  let pos = 1 + rem.byteLength
  for (const p of parts) { out.set(p, pos); pos += p.byteLength }
  return out
}

function encodeReasonTail (pkt, prefix) {
  const rc = pkt.reasonCode ?? 0
  const props = encodeProperties(pkt.properties, pkt.type)
  const flags = FIXED_FLAGS[pkt.type] ?? 0
  if (rc === 0 && props.byteLength === 1) return frame(pkt.type, flags, prefix)
  const rcByte = Uint8Array.from([rc])
  return frame(pkt.type, flags, props.byteLength === 1 ? [...prefix, rcByte] : [...prefix, rcByte, props])
}

function decodeReasonTail (r, type) {
  if (!r.more) return { reasonCode: 0, properties: {} }
  const reasonCode = r.byte()
  const properties = r.more ? r.props(type) : {}
  r.end()
  return { reasonCode, properties }
}

const encodeAck = (pkt) => encodeReasonTail(pkt, [u16(assertId(pkt.packetId))])
const makeDecodeAck = (type) => (r) => ({ type, packetId: r.id(), ...decodeReasonTail(r, type) })
const encodeStatus = (pkt) => encodeReasonTail(pkt, [])
const makeDecodeStatus = (type) => (r) => ({ type, ...decodeReasonTail(r, type) })

function encodeReasonList (pkt) {
  if (!pkt.reasonCodes?.length) bad(`Empty ${pkt.type} reasonCodes`, REASON.PROTOCOL_ERROR)
  return frame(pkt.type, 0, [u16(assertId(pkt.packetId)), encodeProperties(pkt.properties, pkt.type), Uint8Array.from(pkt.reasonCodes)])
}

const makeDecodeReasonList = (type) => (r) => {
  const head = { type, packetId: r.id(), properties: r.props(type) }
  return r.more ? { ...head, reasonCodes: [...r.rest()] } : bad(`Empty ${type} payload`, REASON.PROTOCOL_ERROR)
}

const ENCODERS = {
  CONNECT (pkt) {
    const w = pkt.will
    const hasUser = pkt.username !== undefined
    const hasPass = pkt.password !== undefined
    const willBits = w ? 0x04 | (((w.qos ?? 0) & 0x03) << 3) | (w.retain ? 0x20 : 0) : 0
    const flags = ((pkt.cleanStart ?? true) ? 0x02 : 0) | willBits | (hasPass ? 0x40 : 0) | (hasUser ? 0x80 : 0)
    const parts = [PROTO_HEADER, Uint8Array.from([flags]), u16(pkt.keepAlive ?? 60), encodeProperties(pkt.properties, 'CONNECT'), encodeUtf8(pkt.clientId ?? '')]
    if (w) parts.push(encodeProperties(w.properties, 'WILL'), encodeUtf8(w.topic), encodeBinary(w.payload ?? new Uint8Array(0)))
    if (hasUser) parts.push(encodeUtf8(pkt.username))
    if (hasPass) parts.push(encodeBinary(pkt.password))
    return frame('CONNECT', 0, parts)
  },
  CONNACK: (pkt) => frame('CONNACK', 0, [Uint8Array.from([pkt.sessionPresent ? 0x01 : 0x00, pkt.reasonCode ?? 0]), encodeProperties(pkt.properties, 'CONNACK')]),
  PUBLISH (pkt) {
    const qos = pkt.qos ?? 0
    if (qos < 0 || qos > 2) bad(`Invalid QoS ${qos}`)
    const topic = pkt.topic ?? ''
    if (topic.includes('+') || topic.includes('#')) bad('Wildcard in PUBLISH topic', REASON.PROTOCOL_ERROR)
    const parts = [encodeUtf8(topic)]
    if (qos > 0) parts.push(u16(assertId(pkt.packetId)))
    parts.push(encodeProperties(pkt.properties, 'PUBLISH'))
    const payload = typeof pkt.payload === 'string' ? encoder.encode(pkt.payload) : pkt.payload
    if (payload && payload.byteLength > 0) parts.push(payload)
    return frame('PUBLISH', (pkt.dup && qos > 0 ? 0x08 : 0) | (qos << 1) | (pkt.retain ? 0x01 : 0), parts)
  },
  SUBSCRIBE (pkt) {
    if (!pkt.subscriptions?.length) bad('Empty SUBSCRIBE', REASON.PROTOCOL_ERROR)
    const parts = [u16(assertId(pkt.packetId)), encodeProperties(pkt.properties, 'SUBSCRIBE')]
    for (const s of pkt.subscriptions) {
      const opts = ((s.qos ?? 0) & 0x03) | (s.noLocal ? 0x04 : 0) | (s.retainAsPublished ? 0x08 : 0) | (((s.retainHandling ?? 0) & 0x03) << 4)
      parts.push(encodeUtf8(s.topicFilter), Uint8Array.from([opts]))
    }
    return frame('SUBSCRIBE', 0x02, parts)
  },
  UNSUBSCRIBE (pkt) {
    if (!pkt.topicFilters?.length) bad('Empty UNSUBSCRIBE', REASON.PROTOCOL_ERROR)
    return frame('UNSUBSCRIBE', 0x02, [u16(assertId(pkt.packetId)), encodeProperties(pkt.properties, 'UNSUBSCRIBE'), ...pkt.topicFilters.map(encodeUtf8)])
  },
  PINGREQ: () => Buffer.from([0xc0, 0x00]),
  PINGRESP: () => Buffer.from([0xd0, 0x00])
}
for (const t of ['PUBACK', 'PUBREC', 'PUBREL', 'PUBCOMP']) ENCODERS[t] = encodeAck
for (const t of ['SUBACK', 'UNSUBACK']) ENCODERS[t] = encodeReasonList
for (const t of ['DISCONNECT', 'AUTH']) ENCODERS[t] = encodeStatus

const DECODERS = {
  CONNECT (r) {
    if (r.str() !== 'MQTT') bad('Invalid protocol header')
    const version = r.byte()
    if (version !== 5) bad(`Unsupported version ${version}`, REASON.UNSUPPORTED_PROTOCOL_VERSION)
    const cFlags = r.byte()
    const willFlag = (cFlags & 0x04) !== 0
    const willQos = (cFlags >>> 3) & 0x03
    const willRetain = (cFlags & 0x20) !== 0
    if ((cFlags & 0x01) !== 0 || willQos === 3 || (!willFlag && (willQos !== 0 || willRetain))) bad('Invalid CONNECT flags')
    const keepAlive = r.u16()
    const properties = r.props('CONNECT')
    const out = { type: 'CONNECT', clientId: r.str(), cleanStart: (cFlags & 0x02) !== 0, keepAlive, properties }
    if (willFlag) out.will = { properties: r.props('WILL'), topic: r.str(), payload: r.bin(), qos: willQos, retain: willRetain }
    if (cFlags & 0x80) out.username = r.str()
    if (cFlags & 0x40) out.password = r.bin()
    r.end()
    return out
  },
  CONNACK (r) {
    const ackFlags = r.byte()
    if ((ackFlags & 0xfe) !== 0) bad('Malformed CONNACK')
    const reasonCode = r.byte()
    const properties = r.more ? r.props('CONNACK') : {}
    r.end()
    return { type: 'CONNACK', sessionPresent: (ackFlags & 0x01) === 1, reasonCode, properties }
  },
  PUBLISH (r, flags) {
    const dup = (flags & 0x08) !== 0
    const qos = (flags >>> 1) & 0x03
    if (qos === 3 || (qos === 0 && dup)) bad('Invalid PUBLISH flags')
    const topic = r.str()
    if (topic.includes('+') || topic.includes('#')) bad('Wildcard in PUBLISH topic', REASON.PROTOCOL_ERROR)
    const packetId = qos > 0 ? r.id() : undefined
    const properties = r.props('PUBLISH')
    if (topic.length === 0 && properties.topicAlias === undefined) bad('Empty PUBLISH topic without topicAlias', REASON.PROTOCOL_ERROR)
    const out = { type: 'PUBLISH', qos, dup, retain: (flags & 0x01) !== 0, topic, properties, payload: r.rest() }
    if (packetId !== undefined) out.packetId = packetId
    return out
  },
  SUBSCRIBE (r) {
    const packetId = r.id()
    const properties = r.props('SUBSCRIBE')
    if (!r.more) bad('Empty SUBSCRIBE payload', REASON.PROTOCOL_ERROR)
    const subscriptions = []
    while (r.more) {
      const topicFilter = r.str()
      const opts = r.byte()
      if ((opts & 0xc0) !== 0 || (opts & 0x03) === 3) bad('Invalid SUBSCRIBE options')
      if (((opts >>> 4) & 0x03) === 3) bad('Invalid retainHandling option 3', REASON.PROTOCOL_ERROR)
      subscriptions.push({ topicFilter, qos: opts & 0x03, noLocal: Boolean(opts & 0x04), retainAsPublished: Boolean(opts & 0x08), retainHandling: (opts >>> 4) & 0x03 })
    }
    return { type: 'SUBSCRIBE', packetId, properties, subscriptions }
  },
  UNSUBSCRIBE (r) {
    const packetId = r.id()
    const properties = r.props('UNSUBSCRIBE')
    if (!r.more) bad('Empty UNSUBSCRIBE payload', REASON.PROTOCOL_ERROR)
    const topicFilters = []
    while (r.more) topicFilters.push(r.str())
    return { type: 'UNSUBSCRIBE', packetId, properties, topicFilters }
  },
  PINGREQ: (r) => { r.end(); return { type: 'PINGREQ' } },
  PINGRESP: (r) => { r.end(); return { type: 'PINGRESP' } }
}
for (const t of ['PUBACK', 'PUBREC', 'PUBREL', 'PUBCOMP']) DECODERS[t] = makeDecodeAck(t)
for (const t of ['SUBACK', 'UNSUBACK']) DECODERS[t] = makeDecodeReasonList(t)
for (const t of ['DISCONNECT', 'AUTH']) DECODERS[t] = makeDecodeStatus(t)

export function encode (pkt) {
  const fn = pkt && ENCODERS[pkt.type]
  return fn ? fn(pkt) : bad(`Unsupported packet type: ${pkt && pkt.type}`)
}

export function decode (buf) {
  if (buf.byteLength < 2) bad('Truncated fixed header')
  const type = TYPES[buf[0] >>> 4] || bad('Invalid packet type 0')
  const flags = buf[0] & 0x0f
  if (type !== 'PUBLISH' && flags !== (FIXED_FLAGS[type] ?? 0)) bad(`Invalid flags for ${type}`)
  const rem = decodeVarint(buf, 1)
  if (!rem || 1 + rem.bytesRead + rem.value > buf.byteLength) bad('Incomplete packet')
  return DECODERS[type](new Reader(buf.subarray(1 + rem.bytesRead, 1 + rem.bytesRead + rem.value)), flags)
}
