import { EventEmitter } from 'node:events'
import { decodeVarint } from './varint.js'
import { decode } from './codec.js'

export class MqttParser {
  #buffer = Buffer.alloc(0)
  #emitter = new EventEmitter()

  on (event, fn) { this.#emitter.on(event, fn); return this }
  once (event, fn) { this.#emitter.once(event, fn); return this }
  off (event, fn) { this.#emitter.off(event, fn); return this }

  reset () {
    this.#buffer = Buffer.alloc(0)
  }

  push (chunk) {
    if (!chunk || chunk.byteLength === 0) return []
    this.#buffer = this.#buffer.byteLength === 0
      ? Buffer.from(chunk)
      : Buffer.concat([this.#buffer, chunk])

    const packets = []
    while (this.#buffer.byteLength >= 2) {
      const rem = decodeVarint(this.#buffer, 1)
      if (!rem) break
      const frameLength = 1 + rem.bytesRead + rem.value
      if (this.#buffer.byteLength < frameLength) break

      const frame = this.#buffer.subarray(0, frameLength)
      this.#buffer = this.#buffer.subarray(frameLength)
      const pkt = decode(frame)
      packets.push(pkt)
      this.#emitter.emit('packet', pkt)
    }

    if (this.#buffer.byteLength > 0) {
      this.#buffer = Buffer.from(this.#buffer)
    }
    return packets
  }
}

export function createParser (opts) {
  return new MqttParser(opts)
}
