import { MqttError, REASON } from './errors.js'

const encoder = new TextEncoder()
const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true })
const isNonChar = (cp) => (cp >= 0xfdd0 && cp <= 0xfdef) || (cp & 0xfffe) === 0xfffe
const malformed = (msg, cause) => { throw new MqttError(msg, REASON.MALFORMED_PACKET, cause ? { cause } : undefined) }

function assertValidMqttString (str) {
  if (typeof str !== 'string') throw new TypeError('Expected UTF-8 string')
  for (let i = 0; i < str.length; i++) {
    const c = str.charCodeAt(i)
    if (c === 0) malformed('Null character U+0000 forbidden in MQTT UTF-8 string')
    if (c >= 0xd800 && c <= 0xdbff) {
      const low = str.charCodeAt(++i)
      if (!(low >= 0xdc00 && low <= 0xdfff)) malformed('Lone high surrogate forbidden in MQTT UTF-8 string')
      if (isNonChar(0x10000 + ((c - 0xd800) << 10) + (low - 0xdc00))) malformed('Unicode non-character forbidden')
    } else if ((c >= 0xdc00 && c <= 0xdfff) || isNonChar(c)) {
      malformed('Invalid surrogate or non-character in MQTT UTF-8 string')
    }
  }
}

function framePrefixed (raw, label) {
  if (raw.byteLength > 65_535) throw new RangeError(`${label} exceeds 65535 bytes`)
  const out = new Uint8Array(2 + raw.byteLength)
  out[0] = (raw.byteLength >>> 8) & 0xff
  out[1] = raw.byteLength & 0xff
  out.set(raw, 2)
  return out
}

function readPrefixed (buf, offset) {
  if (offset + 2 > buf.byteLength) malformed('Truncated 2-byte length prefix')
  const len = (buf[offset] << 8) | buf[offset + 1]
  if (offset + 2 + len > buf.byteLength) malformed('Truncated length-prefixed data')
  return buf.subarray(offset + 2, offset + 2 + len)
}

export function encodeUtf8 (str) {
  assertValidMqttString(str)
  return framePrefixed(encoder.encode(str), 'UTF-8 string')
}

export function decodeUtf8 (buf, offset = 0) {
  const slice = readPrefixed(buf, offset)
  let value
  try { value = decoder.decode(slice) } catch (err) { malformed('Invalid UTF-8 byte sequence', err) }
  assertValidMqttString(value)
  return { value, bytesRead: 2 + slice.byteLength }
}

export function encodeBinary (data) {
  return framePrefixed(typeof data === 'string' ? encoder.encode(data) : data, 'Binary data')
}

export function decodeBinary (buf, offset = 0) {
  const slice = readPrefixed(buf, offset)
  return { value: Buffer.from(slice), bytesRead: 2 + slice.byteLength }
}
