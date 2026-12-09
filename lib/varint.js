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
