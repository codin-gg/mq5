import { MqttError, REASON } from './errors.js'
import { encodeVarint, decodeVarint } from './varint.js'
import { encodeUtf8, decodeUtf8, encodeBinary, decodeBinary } from './utf8.js'

const NAMES = ['CONNECT', 'CONNACK', 'PUBLISH', 'PUBACK', 'PUBREC', 'PUBREL', 'PUBCOMP', 'SUBSCRIBE', 'SUBACK', 'UNSUBSCRIBE', 'UNSUBACK', 'DISCONNECT', 'AUTH', 'WILL']
const PKT = Object.fromEntries(NAMES.map((k, i) => [k, 1 << i]))
const ACKS = PKT.PUBACK | PKT.PUBREC | PKT.PUBREL | PKT.PUBCOMP | PKT.SUBACK | PKT.UNSUBACK
const PUB_OR_WILL = PKT.PUBLISH | PKT.WILL
const ALL = PKT.CONNECT | PKT.CONNACK | PUB_OR_WILL | ACKS | PKT.SUBSCRIBE | PKT.UNSUBSCRIBE | PKT.DISCONNECT | PKT.AUTH

const REGISTRY = [
  [0x01, 'payloadFormatIndicator', 'byte', PUB_OR_WILL], [0x02, 'messageExpiryInterval', 'u32', PUB_OR_WILL],
  [0x03, 'contentType', 'utf8', PUB_OR_WILL], [0x08, 'responseTopic', 'utf8', PUB_OR_WILL],
  [0x09, 'correlationData', 'binary', PUB_OR_WILL], [0x0b, 'subscriptionIdentifier', 'varint', PKT.PUBLISH | PKT.SUBSCRIBE],
  [0x11, 'sessionExpiryInterval', 'u32', PKT.CONNECT | PKT.CONNACK | PKT.DISCONNECT], [0x12, 'assignedClientIdentifier', 'utf8', PKT.CONNACK],
  [0x13, 'serverKeepAlive', 'u16', PKT.CONNACK], [0x15, 'authenticationMethod', 'utf8', PKT.CONNECT | PKT.CONNACK | PKT.AUTH],
  [0x16, 'authenticationData', 'binary', PKT.CONNECT | PKT.CONNACK | PKT.AUTH], [0x17, 'requestProblemInformation', 'byte', PKT.CONNECT],
  [0x18, 'willDelayInterval', 'u32', PKT.WILL], [0x19, 'requestResponseInformation', 'byte', PKT.CONNECT],
  [0x1a, 'responseInformation', 'utf8', PKT.CONNACK], [0x1c, 'serverReference', 'utf8', PKT.CONNACK | PKT.DISCONNECT],
  [0x1f, 'reasonString', 'utf8', PKT.CONNACK | ACKS | PKT.DISCONNECT | PKT.AUTH], [0x21, 'receiveMaximum', 'u16', PKT.CONNECT | PKT.CONNACK],
  [0x22, 'topicAliasMaximum', 'u16', PKT.CONNECT | PKT.CONNACK], [0x23, 'topicAlias', 'u16', PKT.PUBLISH],
  [0x24, 'maximumQoS', 'byte', PKT.CONNACK], [0x25, 'retainAvailable', 'byte', PKT.CONNACK],
  [0x26, 'userProperties', 'pair', ALL], [0x27, 'maximumPacketSize', 'u32', PKT.CONNECT | PKT.CONNACK],
  [0x28, 'wildcardSubscriptionAvailable', 'byte', PKT.CONNACK], [0x29, 'subscriptionIdentifierAvailable', 'byte', PKT.CONNACK],
  [0x2a, 'sharedSubscriptionAvailable', 'byte', PKT.CONNACK]
]

const PROP_BY_ID = new Map(REGISTRY.map(([id, name, kind, mask]) => [id, { id, name, kind, mask }]))
const PROP_BY_NAME = new Map(REGISTRY.map(([id, name, kind, mask]) => [name, { id, name, kind, mask }]))
const NON_ZERO_IDS = new Set([0x0b, 0x21, 0x23, 0x27])
const BINARY_FLAG_IDS = new Set([0x01, 0x17, 0x19, 0x24, 0x25, 0x28, 0x29, 0x2a])
const ZERO_PROP = new Uint8Array(1)
const PAIR_TAG = Uint8Array.of(0x26)
const fail = (msg, code) => { throw new MqttError(msg, code) }

function validatePropValue (id, val) {
  if (NON_ZERO_IDS.has(id) && val === 0) fail(`Property 0x${id.toString(16)} must not be 0`, REASON.PROTOCOL_ERROR)
  if (BINARY_FLAG_IDS.has(id) && val !== 0 && val !== 1) fail(`Property 0x${id.toString(16)} must be 0 or 1`, REASON.PROTOCOL_ERROR)
}

function writeU32 (val) {
  const out = new Uint8Array(4)
  new DataView(out.buffer).setUint32(0, val >>> 0, false)
  return out
}

const SCALARS = {
  byte: { enc: (v) => Uint8Array.of(v & 0xff), dec: (s, p) => p + 1 <= s.byteLength ? { value: s[p], bytesRead: 1 } : fail('Truncated byte', REASON.MALFORMED_PACKET) },
  u16: { enc: (v) => Uint8Array.of((v >>> 8) & 0xff, v & 0xff), dec: (s, p) => p + 2 <= s.byteLength ? { value: (s[p] << 8) | s[p + 1], bytesRead: 2 } : fail('Truncated u16', REASON.MALFORMED_PACKET) },
  u32: { enc: writeU32, dec: (s, p) => p + 4 <= s.byteLength ? { value: new DataView(s.buffer, s.byteOffset + p, 4).getUint32(0, false), bytesRead: 4 } : fail('Truncated u32', REASON.MALFORMED_PACKET) },
  varint: { enc: encodeVarint, dec: (s, p) => decodeVarint(s, p) || fail('Truncated varint', REASON.MALFORMED_PACKET) },
  utf8: { enc: encodeUtf8, dec: decodeUtf8 },
  binary: { enc: encodeBinary, dec: decodeBinary }
}

function pushScalar (add, id, kind, val) {
  validatePropValue(id, val)
  add(Uint8Array.of(id))
  add(SCALARS[kind].enc(val))
}

export function encodeProperties (props, packetType) {
  const pktMask = PKT[packetType] || fail(`Unknown packet type: ${packetType}`, REASON.PROTOCOL_ERROR)
  if (!props) return ZERO_PROP
  const chunks = []
  let total = 0
  const add = (c) => { chunks.push(c); total += c.byteLength }
  for (const key in props) {
    const val = props[key]
    if (val === undefined) continue
    const spec = PROP_BY_NAME.get(key === 'subscriptionIdentifiers' ? 'subscriptionIdentifier' : key)
    if (!spec || (spec.mask & pktMask) === 0) fail(`Property ${key} invalid on ${packetType}`, REASON.PROTOCOL_ERROR)
    if (spec.id === 0x26) {
      for (const [k, v] of val) { add(PAIR_TAG); add(encodeUtf8(k)); add(encodeUtf8(v)) }
    } else if (spec.id === 0x0b && Array.isArray(val)) {
      if (packetType === 'SUBSCRIBE' && val.length > 1) fail('Multiple subscription identifiers on SUBSCRIBE', REASON.PROTOCOL_ERROR)
      for (const idVal of val) pushScalar(add, 0x0b, 'varint', idVal)
    } else pushScalar(add, spec.id, spec.kind, val)
  }
  if (total === 0) return ZERO_PROP
  const head = encodeVarint(total)
  const out = new Uint8Array(head.byteLength + total)
  out.set(head, 0)
  let pos = head.byteLength
  for (const c of chunks) { out.set(c, pos); pos += c.byteLength }
  return out
}

export function decodeProperties (buf, offset = 0, packetType) {
  const pktMask = PKT[packetType] || fail(`Unknown packet type: ${packetType}`, REASON.PROTOCOL_ERROR)
  const lenRes = decodeVarint(buf, offset)
  if (!lenRes || offset + lenRes.bytesRead + lenRes.value > buf.byteLength) fail('Truncated property block', REASON.MALFORMED_PACKET)
  const end = offset + lenRes.bytesRead + lenRes.value
  const sub = buf.subarray(0, end)
  let pos = offset + lenRes.bytesRead
  const properties = {}
  while (pos < end) {
    const id = sub[pos++]
    const spec = PROP_BY_ID.get(id) || fail(`Unknown property 0x${id.toString(16)}`, REASON.MALFORMED_PACKET)
    if ((spec.mask & pktMask) === 0) fail(`Property ${spec.name} not allowed on ${packetType}`, REASON.PROTOCOL_ERROR)
    if (id === 0x26) {
      const k = decodeUtf8(sub, pos)
      const v = decodeUtf8(sub, pos + k.bytesRead)
      pos += k.bytesRead + v.bytesRead
      ;(properties.userProperties ??= []).push([k.value, v.value])
    } else {
      const { value, bytesRead } = SCALARS[spec.kind].dec(sub, pos)
      pos += bytesRead
      validatePropValue(id, value)
      if (id === 0x0b && packetType === 'PUBLISH') (properties.subscriptionIdentifiers ??= []).push(value)
      else if (Object.hasOwn(properties, spec.name)) fail(`Duplicate property ${spec.name}`, REASON.PROTOCOL_ERROR)
      else properties[spec.name] = value
    }
  }
  return { properties, bytesRead: lenRes.bytesRead + lenRes.value }
}
