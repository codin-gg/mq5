import { MqttError, REASON } from './errors.js'
import { encodeVarint, decodeVarint } from './varint.js'
import { encodeUtf8, decodeUtf8, encodeBinary, decodeBinary } from './utf8.js'

const PKT = Object.freeze({
  CONNECT: 1 << 0,
  CONNACK: 1 << 1,
  PUBLISH: 1 << 2,
  PUBACK: 1 << 3,
  PUBREC: 1 << 4,
  PUBREL: 1 << 5,
  PUBCOMP: 1 << 6,
  SUBSCRIBE: 1 << 7,
  SUBACK: 1 << 8,
  UNSUBSCRIBE: 1 << 9,
  UNSUBACK: 1 << 10,
  DISCONNECT: 1 << 11,
  AUTH: 1 << 12,
  WILL: 1 << 13
})

const ACKS = PKT.PUBACK | PKT.PUBREC | PKT.PUBREL | PKT.PUBCOMP | PKT.SUBACK | PKT.UNSUBACK
const PUB_OR_WILL = PKT.PUBLISH | PKT.WILL
const ALL = PKT.CONNECT | PKT.CONNACK | PUB_OR_WILL | ACKS | PKT.SUBSCRIBE | PKT.UNSUBSCRIBE | PKT.DISCONNECT | PKT.AUTH

const REGISTRY = [
  [0x01, 'payloadFormatIndicator', 'byte', PUB_OR_WILL],
  [0x02, 'messageExpiryInterval', 'u32', PUB_OR_WILL],
  [0x03, 'contentType', 'utf8', PUB_OR_WILL],
  [0x08, 'responseTopic', 'utf8', PUB_OR_WILL],
  [0x09, 'correlationData', 'binary', PUB_OR_WILL],
  [0x0b, 'subscriptionIdentifier', 'varint', PKT.PUBLISH | PKT.SUBSCRIBE],
  [0x11, 'sessionExpiryInterval', 'u32', PKT.CONNECT | PKT.CONNACK | PKT.DISCONNECT],
  [0x12, 'assignedClientIdentifier', 'utf8', PKT.CONNACK],
  [0x13, 'serverKeepAlive', 'u16', PKT.CONNACK],
  [0x15, 'authenticationMethod', 'utf8', PKT.CONNECT | PKT.CONNACK | PKT.AUTH],
  [0x16, 'authenticationData', 'binary', PKT.CONNECT | PKT.CONNACK | PKT.AUTH],
  [0x17, 'requestProblemInformation', 'byte', PKT.CONNECT],
  [0x18, 'willDelayInterval', 'u32', PKT.WILL],
  [0x19, 'requestResponseInformation', 'byte', PKT.CONNECT],
  [0x1a, 'responseInformation', 'utf8', PKT.CONNACK],
  [0x1c, 'serverReference', 'utf8', PKT.CONNACK | PKT.DISCONNECT],
  [0x1f, 'reasonString', 'utf8', PKT.CONNACK | ACKS | PKT.DISCONNECT | PKT.AUTH],
  [0x21, 'receiveMaximum', 'u16', PKT.CONNECT | PKT.CONNACK],
  [0x22, 'topicAliasMaximum', 'u16', PKT.CONNECT | PKT.CONNACK],
  [0x23, 'topicAlias', 'u16', PKT.PUBLISH],
  [0x24, 'maximumQoS', 'byte', PKT.CONNACK],
  [0x25, 'retainAvailable', 'byte', PKT.CONNACK],
  [0x26, 'userProperties', 'pair', ALL],
  [0x27, 'maximumPacketSize', 'u32', PKT.CONNECT | PKT.CONNACK],
  [0x28, 'wildcardSubscriptionAvailable', 'byte', PKT.CONNACK],
  [0x29, 'subscriptionIdentifierAvailable', 'byte', PKT.CONNACK],
  [0x2a, 'sharedSubscriptionAvailable', 'byte', PKT.CONNACK]
]

export const PROP_BY_ID = new Map(REGISTRY.map(([id, name, kind, mask]) => [id, { id, name, kind, mask }]))
export const PROP_BY_NAME = new Map(REGISTRY.map(([id, name, kind, mask]) => [name, { id, name, kind, mask }]))

const BINARY_FLAG_IDS = new Set([0x01, 0x17, 0x19, 0x24, 0x25, 0x28, 0x29, 0x2a])

function validatePropValue (id, val) {
  if ((id === 0x0b || id === 0x21 || id === 0x23 || id === 0x27) && val === 0) {
    throw new MqttError(`Property 0x${id.toString(16)} must not be 0`, REASON.PROTOCOL_ERROR)
  }
  if (BINARY_FLAG_IDS.has(id) && val !== 0 && val !== 1) {
    throw new MqttError(`Property 0x${id.toString(16)} must be 0 or 1`, REASON.PROTOCOL_ERROR)
  }
}

function encodeScalar (id, kind, val) {
  validatePropValue(id, val)
  if (kind === 'byte') return Uint8Array.from([id, val & 0xff])
  if (kind === 'u16') return Uint8Array.from([id, (val >>> 8) & 0xff, val & 0xff])
  if (kind === 'u32') {
    const out = new Uint8Array(5)
    out[0] = id
    new DataView(out.buffer).setUint32(1, val >>> 0, false)
    return out
  }
  if (kind === 'varint') {
    const v = encodeVarint(val)
    const out = new Uint8Array(1 + v.byteLength)
    out[0] = id
    out.set(v, 1)
    return out
  }
  const body = kind === 'utf8' ? encodeUtf8(val) : encodeBinary(val)
  const out = new Uint8Array(1 + body.byteLength)
  out[0] = id
  out.set(body, 1)
  return out
}

export function encodeProperties (props, packetType) {
  if (!props) return Uint8Array.from([0x00])
  const pktMask = PKT[packetType]
  if (!pktMask) throw new MqttError(`Unknown packet type: ${packetType}`, REASON.PROTOCOL_ERROR)

  const chunks = []
  let total = 0
  const push = (chunk) => { chunks.push(chunk); total += chunk.byteLength }

  for (const [key, val] of Object.entries(props)) {
    if (val === undefined) continue
    const lookupKey = key === 'subscriptionIdentifiers' ? 'subscriptionIdentifier' : key
    const spec = PROP_BY_NAME.get(lookupKey)
    if (!spec || (spec.mask & pktMask) === 0) {
      throw new MqttError(`Property ${key} invalid on ${packetType}`, REASON.PROTOCOL_ERROR)
    }
    if (spec.id === 0x26) {
      for (const [k, v] of val) {
        const kb = encodeUtf8(k)
        const vb = encodeUtf8(v)
        const pair = new Uint8Array(1 + kb.byteLength + vb.byteLength)
        pair[0] = 0x26
        pair.set(kb, 1)
        pair.set(vb, 1 + kb.byteLength)
        push(pair)
      }
    } else if (spec.id === 0x0b && Array.isArray(val)) {
      if (packetType === 'SUBSCRIBE' && val.length > 1) {
        throw new MqttError('Multiple subscription identifiers on SUBSCRIBE', REASON.PROTOCOL_ERROR)
      }
      for (const idVal of val) push(encodeScalar(0x0b, 'varint', idVal))
    } else {
      push(encodeScalar(spec.id, spec.kind, val))
    }
  }

  const lenBytes = encodeVarint(total)
  const out = new Uint8Array(lenBytes.byteLength + total)
  out.set(lenBytes, 0)
  let offset = lenBytes.byteLength
  for (const c of chunks) {
    out.set(c, offset)
    offset += c.byteLength
  }
  return out
}

function decodeScalar (kind, sub, pos) {
  if (kind === 'byte') {
    if (pos + 1 > sub.byteLength) throw new MqttError('Truncated byte property', REASON.MALFORMED_PACKET)
    return { value: sub[pos], bytesRead: 1 }
  }
  if (kind === 'u16') {
    if (pos + 2 > sub.byteLength) throw new MqttError('Truncated u16 property', REASON.MALFORMED_PACKET)
    return { value: (sub[pos] << 8) | sub[pos + 1], bytesRead: 2 }
  }
  if (kind === 'u32') {
    if (pos + 4 > sub.byteLength) throw new MqttError('Truncated u32 property', REASON.MALFORMED_PACKET)
    const view = new DataView(sub.buffer, sub.byteOffset + pos, 4)
    return { value: view.getUint32(0, false), bytesRead: 4 }
  }
  if (kind === 'varint') {
    const res = decodeVarint(sub, pos)
    if (!res) throw new MqttError('Truncated varint property', REASON.MALFORMED_PACKET)
    return res
  }
  return kind === 'utf8' ? decodeUtf8(sub, pos) : decodeBinary(sub, pos)
}

export function decodeProperties (buf, offset = 0, packetType) {
  const pktMask = PKT[packetType]
  if (!pktMask) throw new MqttError(`Unknown packet type: ${packetType}`, REASON.PROTOCOL_ERROR)

  const lenRes = decodeVarint(buf, offset)
  if (!lenRes || offset + lenRes.bytesRead + lenRes.value > buf.byteLength) {
    throw new MqttError('Truncated property block length', REASON.MALFORMED_PACKET)
  }

  const end = offset + lenRes.bytesRead + lenRes.value
  const sub = buf.subarray(0, end)
  let pos = offset + lenRes.bytesRead
  const properties = {}

  while (pos < end) {
    const idRes = decodeVarint(sub, pos)
    if (!idRes) throw new MqttError('Truncated property identifier', REASON.MALFORMED_PACKET)
    pos += idRes.bytesRead
    const spec = PROP_BY_ID.get(idRes.value)
    if (!spec) throw new MqttError(`Unknown property 0x${idRes.value.toString(16)}`, REASON.MALFORMED_PACKET)
    if ((spec.mask & pktMask) === 0) {
      throw new MqttError(`Property ${spec.name} not allowed on ${packetType}`, REASON.PROTOCOL_ERROR)
    }

    if (spec.id === 0x26) {
      const k = decodeUtf8(sub, pos); pos += k.bytesRead
      const v = decodeUtf8(sub, pos); pos += v.bytesRead
      ;(properties.userProperties ??= []).push([k.value, v.value])
    } else {
      const { value, bytesRead } = decodeScalar(spec.kind, sub, pos)
      pos += bytesRead
      validatePropValue(spec.id, value)
      if (spec.id === 0x0b && packetType === 'PUBLISH') {
        ;(properties.subscriptionIdentifiers ??= []).push(value)
      } else {
        if (Object.hasOwn(properties, spec.name)) {
          throw new MqttError(`Duplicate property ${spec.name}`, REASON.PROTOCOL_ERROR)
        }
        properties[spec.name] = value
      }
    }
  }

  return { properties, bytesRead: lenRes.bytesRead + lenRes.value }
}
