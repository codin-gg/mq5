import { MqttError, REASON } from './errors.js'

const MAX_VARINT = 268_435_455

export function varintLength (n) {
  if (!Number.isInteger(n) || n < 0 || n > MAX_VARINT) {
    throw new RangeError(`Variable byte integer out of range: ${n}`)
  }
  if (n < 128) return 1
  if (n < 16_384) return 2
  return n < 2_097_152 ? 3 : 4
}

export function encodeVarint (n) {
  const len = varintLength(n)
  const out = new Uint8Array(len)
  let x = n
  for (let i = 0; i < len; i++) {
    out[i] = (x & 0x7f) | (x >= 128 ? 0x80 : 0)
    x >>>= 7
  }
  return out
}

export function decodeVarint (buf, offset = 0) {
  let value = 0
  for (let i = 0; ; i++) {
    if (offset + i >= buf.byteLength) return null
    const byte = buf[offset + i]
    const shift = i * 7
    value += (byte & 0x7f) << shift
    if ((byte & 0x80) === 0) {
      if (i > 0 && value < (1 << shift)) throw new MqttError('Non-minimal variable byte integer', REASON.MALFORMED_PACKET)
      return { value, bytesRead: i + 1 }
    }
    if (i === 3) throw new MqttError('Malformed variable byte integer (>4 bytes)', REASON.MALFORMED_PACKET)
  }
}
