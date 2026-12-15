import net from 'node:net'
import tls from 'node:tls'
import { EventEmitter } from 'node:events'
import { encode } from './codec.js'
import { MqttParser } from './parser.js'

export class MqttServer {
  #opts
  #emitter = new EventEmitter()
  #server
  #clients = new Set()

  constructor (opts = {}) {
    this.#opts = opts
    const onConn = (socket) => this.handleStream(socket)
    this.#server = opts.tls ? tls.createServer(opts.tls, onConn) : net.createServer(onConn)
    this.#server.on('error', (err) => {
      if (this.#emitter.listenerCount('error') > 0) this.#emitter.emit('error', err)
    })
  }

  get port () { return this.#server.address()?.port ?? null }
  on (ev, fn) { this.#emitter.on(ev, fn); return this }
  once (ev, fn) { this.#emitter.once(ev, fn); return this }
  off (ev, fn) { this.#emitter.off(ev, fn); return this }

  handleStream (stream, meta = {}) {
    const parser = new MqttParser({ maximumPacketSize: this.#opts.maximumPacketSize })
    const session = {
      stream,
      meta,
      connected: false,
      send: (pkt) => { if (!stream.destroyed) stream.write(encode(pkt)) },
      close: () => {
        this.#clients.delete(session)
        if (!stream.destroyed) stream.destroy()
      }
    }
    this.#clients.add(session)
    stream.on('data', (chunk) => {
      try {
        for (const pkt of parser.push(chunk)) this.#onPacket(session, pkt)
      } catch {
        session.close()
      }
    })
    stream.on('error', () => session.close())
    stream.on('close', () => session.close())
    return session
  }

  #onPacket (_session, _pkt) {}

  listen (port = 0, host = '127.0.0.1') {
    const { promise, resolve, reject } = Promise.withResolvers()
    this.#server.once('error', reject)
    this.#server.listen(port, host, () => {
      this.#server.off('error', reject)
      resolve(this.#server.address().port)
    })
    return promise
  }

  async close () {
    for (const c of [...this.#clients]) c.close()
    if (!this.#server.listening) return
    await new Promise((resolve) => this.#server.close(() => resolve()))
  }

  async [Symbol.asyncDispose] () {
    await this.close()
  }
}

export function createServer (opts) {
  return new MqttServer(opts)
}
