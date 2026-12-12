import { MqttError, REASON } from './errors.js'
import { encodeVarint, decodeVarint } from './varint.js'

const TYPES = [
  null, 'CONNECT', 'CONNACK', 'PUBLISH', 'PUBACK', 'PUBREC', 'PUBREL', 'PUBCOMP',
  'SUBSCRIBE', 'SUBACK', 'UNSUBSCRIBE', 'UNSUBACK', 'PINGREQ', 'PINGRESP', 'DISCONNECT', 'AUTH'
]
const TYPE_IDS = Object.fromEntries(TYPES.map((t, i) => [t, i]).slice(1))
const FIXED_FLAGS = { PUBREL: 0x02, SUBSCRIBE: 0x02, UNSUBSCRIBE: 0x02 }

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
  for (const p of parts) {
    out.set(p, pos)
    pos += p.byteLength
  }
  return out
}

export function parseHeader (buf) {
  if (buf.byteLength < 2) throw new MqttError('Truncated fixed header', REASON.MALFORMED_PACKET)
  const typeId = buf[0] >>> 4
  const flags = buf[0] & 0x0f
  const type = TYPES[typeId]
  if (!type) throw new MqttError(`Invalid packet type ${typeId}`, REASON.MALFORMED_PACKET)
  if (type !== 'PUBLISH') {
    const expected = FIXED_FLAGS[type] ?? 0x00
    if (flags !== expected) {
      throw new MqttError(`Invalid fixed header flags for ${type}`, REASON.MALFORMED_PACKET)
    }
  }
  const rem = decodeVarint(buf, 1)
  if (!rem || 1 + rem.bytesRead + rem.value > buf.byteLength) {
    throw new MqttError('Incomplete packet payload', REASON.MALFORMED_PACKET)
  }
  const start = 1 + rem.bytesRead
  return { type, flags, body: buf.subarray(start, start + rem.value), totalLength: start + rem.value }
}
