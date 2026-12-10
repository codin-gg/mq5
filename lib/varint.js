import { MqttError, REASON } from './errors.js'

const MAX_VARINT = 268_435_455

export function encodeVarint (n) {
  if (!Number.isInteger(n) || n < 0 || n > MAX_VARINT) {
    throw new RangeError(`Variable byte integer out of range: ${n}`)
  }

  const bytes = []
  let x = n
  do {
    let encodedByte = x & 0x7f
    x >>>= 7
    if (x > 0) encodedByte |= 0x80
    bytes.push(encodedByte)
  } while (x > 0)

  return Uint8Array.from(bytes)
}

export function decodeVarint (buf, offset = 0) {
  let value = 0
  let shift = 0

  for (let i = 0; ; i++) {
    if (offset + i >= buf.byteLength) return null
    const byte = buf[offset + i]
    value += (byte & 0x7f) << shift

    if ((byte & 0x80) === 0) {
      const bytesRead = i + 1
      if (bytesRead > 1 && value < (1 << shift)) {
        throw new MqttError('Non-minimal variable byte integer', REASON.MALFORMED_PACKET)
      }
      return { value, bytesRead }
    }

    if (i === 3) {
      throw new MqttError('Malformed variable byte integer (>4 bytes)', REASON.MALFORMED_PACKET)
    }
    shift += 7
  }
}
