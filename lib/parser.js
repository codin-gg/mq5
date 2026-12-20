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
    if (opts.maximumPacketSize !== undefined) this.#maxPacketSize = opts.maximumPacketSize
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

  #read (len, consume) {
    const first = this.#chunks[0]
    if (first.byteLength >= len) {
      if (consume) {
        if (first.byteLength === len) this.#chunks.shift()
        else this.#chunks[0] = first.subarray(len)
        this.#byteLength -= len
      }
      return first.subarray(0, len)
    }
    const out = Buffer.allocUnsafe(len)
    let pos = 0
    let idx = 0
    while (pos < len) {
      const c = this.#chunks[consume ? 0 : idx++]
      const take = Math.min(c.byteLength, len - pos)
      c.copy(out, pos, 0, take)
      pos += take
      if (consume) {
        if (take === c.byteLength) this.#chunks.shift()
        else this.#chunks[0] = c.subarray(take)
      }
    }
    if (consume) this.#byteLength -= len
    return out
  }

  push (chunk) {
    if (!chunk || chunk.byteLength === 0) return []
    this.#chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength))
    this.#byteLength += chunk.byteLength
    const packets = []
    try {
      while (this.#byteLength >= 2) {
        const rem = decodeVarint(this.#read(Math.min(5, this.#byteLength), false), 1)
        if (!rem) break
        const frameLength = 1 + rem.bytesRead + rem.value
        if (frameLength > this.#maxPacketSize) throw new MqttError(`Packet size ${frameLength} exceeds maximum ${this.#maxPacketSize}`, REASON.PACKET_TOO_LARGE)
        if (this.#byteLength < frameLength) break
        const pkt = decode(this.#read(frameLength, true))
        packets.push(pkt)
        this.#emitter.emit('packet', pkt)
      }
    } catch (err) {
      this.reset()
      throw err
    }
    return packets
  }
}

export const createParser = (opts) => new MqttParser(opts)
