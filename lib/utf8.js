import { MqttError, REASON } from './errors.js'

const encoder = new TextEncoder()
const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true })

function isNonCharacter (cp) {
  return (cp >= 0xfdd0 && cp <= 0xfdef) || (cp & 0xfffe) === 0xfffe
}

function assertValidMqttString (str) {
  if (typeof str !== 'string') {
    throw new TypeError('Expected UTF-8 string')
  }
  for (let i = 0; i < str.length; i++) {
    const code = str.charCodeAt(i)
    if (code === 0x0000) {
      throw new MqttError('Null character U+0000 forbidden in MQTT UTF-8 string', REASON.MALFORMED_PACKET)
    }
    if (code >= 0xd800 && code <= 0xdbff) {
      const next = i + 1 < str.length ? str.charCodeAt(i + 1) : 0
      if (next < 0xdc00 || next > 0xdfff) {
        throw new MqttError('Lone high surrogate forbidden in MQTT UTF-8 string', REASON.MALFORMED_PACKET)
      }
      const cp = 0x10000 + ((code - 0xd800) << 10) + (next - 0xdc00)
      if (isNonCharacter(cp)) {
        throw new MqttError('Unicode non-character forbidden in MQTT UTF-8 string', REASON.MALFORMED_PACKET)
      }
      i++
    } else if (code >= 0xdc00 && code <= 0xdfff) {
      throw new MqttError('Lone low surrogate forbidden in MQTT UTF-8 string', REASON.MALFORMED_PACKET)
    } else if (isNonCharacter(code)) {
      throw new MqttError('Unicode non-character forbidden in MQTT UTF-8 string', REASON.MALFORMED_PACKET)
    }
  }
}

function readLengthPrefixedSlice (buf, offset) {
  if (offset + 2 > buf.byteLength) {
    throw new MqttError('Truncated 2-byte length prefix', REASON.MALFORMED_PACKET)
  }
  const len = (buf[offset] << 8) | buf[offset + 1]
  if (offset + 2 + len > buf.byteLength) {
    throw new MqttError('Truncated length-prefixed data', REASON.MALFORMED_PACKET)
  }
  return buf.subarray(offset + 2, offset + 2 + len)
}

export function encodeUtf8 (str) {
  assertValidMqttString(str)
  const raw = encoder.encode(str)
  if (raw.byteLength > 65_535) {
    throw new RangeError('UTF-8 string exceeds 65535 bytes')
  }
  const out = new Uint8Array(2 + raw.byteLength)
  out[0] = (raw.byteLength >>> 8) & 0xff
  out[1] = raw.byteLength & 0xff
  out.set(raw, 2)
  return out
}

export function decodeUtf8 (buf, offset = 0) {
  const slice = readLengthPrefixedSlice(buf, offset)
  let value
  try {
    value = decoder.decode(slice)
  } catch (err) {
    throw new MqttError('Invalid UTF-8 byte sequence', REASON.MALFORMED_PACKET, { cause: err })
  }
  assertValidMqttString(value)
  return { value, bytesRead: 2 + slice.byteLength }
}

export function encodeBinary (data) {
  const raw = typeof data === 'string' ? encoder.encode(data) : data
  if (raw.byteLength > 65_535) {
    throw new RangeError('Binary data exceeds 65535 bytes')
  }
  const out = new Uint8Array(2 + raw.byteLength)
  out[0] = (raw.byteLength >>> 8) & 0xff
  out[1] = raw.byteLength & 0xff
  out.set(raw, 2)
  return out
}

export function decodeBinary (buf, offset = 0) {
  const slice = readLengthPrefixedSlice(buf, offset)
  return { value: Buffer.from(slice), bytesRead: 2 + slice.byteLength }
}
