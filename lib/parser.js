import { EventEmitter } from 'node:events'
import { MqttError, REASON } from './errors.js'
import { decodeVarint } from './varint.js'
import { decode } from './codec.js'

export class MqttParser {
  #chunks = []
  #byteLength = 0
  #maxPacketSize = Infinity
  #emitter = new EventEmitter()

  constructor (opts = {}) {
    if (opts.maximumPacketSize !== undefined) {
      this.#maxPacketSize = opts.maximumPacketSize
    }
  }

  get maximumPacketSize () { return this.#maxPacketSize }
  set maximumPacketSize (val) { this.#maxPacketSize = val }

  on (event, fn) { this.#emitter.on(event, fn); return this }
  once (event, fn) { this.#emitter.once(event, fn); return this }
  off (event, fn) { this.#emitter.off(event, fn); return this }

  reset () {
    this.#chunks.length = 0
    this.#byteLength = 0
  }

  #peekHeader () {
    // Up to 5 bytes: 1 fixed header byte + up to 4 remaining length varint bytes
    const need = Math.min(5, this.#byteLength)
    const first = this.#chunks[0]
    if (first.byteLength >= need) return first
    const tmp = Buffer.allocUnsafe(need)
    let pos = 0
    for (let i = 0; i < this.#chunks.length && pos < need; i++) {
      const c = this.#chunks[i]
      const copy = Math.min(c.byteLength, need - pos)
      c.copy(tmp, pos, 0, copy)
      pos += copy
    }
    return tmp
  }

  #consume (len) {
    const first = this.#chunks[0]
    if (first.byteLength === len) {
      this.#chunks.shift()
      this.#byteLength -= len
      return first
    }
    if (first.byteLength > len) {
      const frame = first.subarray(0, len)
      this.#chunks[0] = first.subarray(len)
      this.#byteLength -= len
      return frame
    }
    const frame = Buffer.allocUnsafe(len)
    let pos = 0
    while (pos < len) {
      const c = this.#chunks[0]
      const take = Math.min(c.byteLength, len - pos)
      c.copy(frame, pos, 0, take)
      pos += take
      if (take === c.byteLength) this.#chunks.shift()
      else this.#chunks[0] = c.subarray(take)
    }
    this.#byteLength -= len
    return frame
  }

  push (chunk) {
    if (!chunk || chunk.byteLength === 0) return []
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength)
    this.#chunks.push(buf)
    this.#byteLength += buf.byteLength

    const packets = []
    while (this.#byteLength >= 2) {
      let rem
      try {
        rem = decodeVarint(this.#peekHeader(), 1)
      } catch (err) {
        this.reset()
        throw err
      }
      if (!rem) break
      const frameLength = 1 + rem.bytesRead + rem.value
      if (frameLength > this.#maxPacketSize) {
        this.reset()
        throw new MqttError(`Packet size ${frameLength} exceeds maximum ${this.#maxPacketSize}`, REASON.PACKET_TOO_LARGE)
      }
      if (this.#byteLength < frameLength) break

      const frame = this.#consume(frameLength)
      let pkt
      try {
        pkt = decode(frame)
      } catch (err) {
        this.reset()
        throw err
      }
      packets.push(pkt)
      this.#emitter.emit('packet', pkt)
    }
    return packets
  }
}

export function createParser (opts) {
  return new MqttParser(opts)
}
