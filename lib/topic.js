const SLASH = 0x2f
const PLUS = 0x2b
const HASH = 0x23

function isValidTopicString (str) {
  if (typeof str !== 'string' || str.length === 0) return false
  if (Buffer.byteLength(str, 'utf8') > 65_535) return false
  for (let i = 0; i < str.length; i++) {
    const c = str.charCodeAt(i)
    if (c === 0) return false
    if (c >= 0xd800 && c <= 0xdbff) {
      const next = i + 1 < str.length ? str.charCodeAt(i + 1) : 0
      if (next < 0xdc00 || next > 0xdfff) return false
      i++
    } else if (c >= 0xdc00 && c <= 0xdfff) {
      return false
    }
  }
  return true
}

export function validateTopic (topic) {
  if (!isValidTopicString(topic)) return false
  for (let i = 0; i < topic.length; i++) {
    const c = topic.charCodeAt(i)
    if (c === PLUS || c === HASH) return false
  }
  return true
}

export function validateFilter (filter) {
  if (!isValidTopicString(filter)) return false
  const len = filter.length
  for (let i = 0; i < len; i++) {
    const c = filter.charCodeAt(i)
    if (c === HASH) {
      if (i !== len - 1 || (i > 0 && filter.charCodeAt(i - 1) !== SLASH)) return false
    } else if (c === PLUS) {
      if ((i > 0 && filter.charCodeAt(i - 1) !== SLASH) || (i + 1 < len && filter.charCodeAt(i + 1) !== SLASH)) {
        return false
      }
    }
  }
  return true
}
