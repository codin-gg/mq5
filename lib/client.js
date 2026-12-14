import net from 'node:net'
import tls from 'node:tls'
import { EventEmitter } from 'node:events'
import { MqttError, REASON } from './errors.js'
import { encode } from './codec.js'
import { MqttParser } from './parser.js'

export class MqttClient {
  #opts
  #emitter = new EventEmitter()
  #parser
  #stream = null
  #clientId
  #connected = false
  #closing = false
  #connectPending = null

  constructor (opts = {}) {
    this.#opts = opts
    this.#clientId = opts.clientId ?? ''
    this.#parser = new MqttParser({ maximumPacketSize: opts.maximumPacketSize })
  }

  get clientId () { return this.#clientId }
  get connected () { return this.#connected }

  on (event, fn) { this.#emitter.on(event, fn); return this }
  once (event, fn) { this.#emitter.once(event, fn); return this }
  off (event, fn) { this.#emitter.off(event, fn); return this }

  #emitError (err) {
    if (this.#emitter.listenerCount('error') > 0) this.#emitter.emit('error', err)
  }

  #openTransport () {
    if (this.#opts.connectTransport) return this.#opts.connectTransport(this.#opts)
    const host = this.#opts.host ?? '127.0.0.1'
    if (this.#opts.tls) {
      const tlsOpts = typeof this.#opts.tls === 'object' ? this.#opts.tls : {}
      return tls.connect({ host, port: this.#opts.port ?? 8883, ...tlsOpts })
    }
    return net.connect({ host, port: this.#opts.port ?? 1883 })
  }

  #write (pkt) {
    if (this.#stream && !this.#stream.destroyed) this.#stream.write(encode(pkt))
  }

  async connect () {
    if (this.#connected) return
    this.#closing = false
    this.#parser.reset()
    const { promise, resolve, reject } = Promise.withResolvers()
    this.#connectPending = { resolve, reject }

    const stream = await this.#openTransport()
    this.#stream = stream
    stream.on('data', (chunk) => {
      try {
        for (const pkt of this.#parser.push(chunk)) this.#onPacket(pkt)
      } catch (err) {
        this.#fail(err)
      }
    })
    stream.on('error', (err) => this.#fail(err))
    stream.on('close', () => this.#teardown(new MqttError('Connection closed', REASON.UNSPECIFIED_ERROR)))

    this.#write({
      type: 'CONNECT',
      clientId: this.#clientId,
      cleanStart: this.#opts.cleanStart ?? true,
      keepAlive: this.#opts.keepAlive ?? 60,
      username: this.#opts.username,
      password: this.#opts.password,
      will: this.#opts.will,
      properties: this.#opts.properties
    })
    return promise
  }

  #onPacket (pkt) {
    if (pkt.type === 'CONNACK' && this.#connectPending) {
      const pending = this.#connectPending
      this.#connectPending = null
      if (pkt.reasonCode >= 0x80) {
        const err = new MqttError(pkt.properties?.reasonString || 'Connection refused', pkt.reasonCode)
        pending.reject(err)
        this.destroy()
        return
      }
      this.#connected = true
      pending.resolve(pkt)
    }
  }

  #fail (err) {
    this.#emitError(err)
    this.#teardown(err)
    if (this.#stream && !this.#stream.destroyed) this.#stream.destroy()
  }

  #teardown (err) {
    const wasOpen = this.#connected || this.#connectPending !== null
    this.#connected = false
    if (this.#connectPending) {
      const p = this.#connectPending
      this.#connectPending = null
      p.reject(err)
    }
    if (wasOpen) this.#emitter.emit('close')
  }

  async disconnect (reasonCode = REASON.SUCCESS, properties) {
    if (this.#closing) return
    this.#closing = true
    if (this.#connected) this.#write({ type: 'DISCONNECT', reasonCode, properties })
    const s = this.#stream
    this.#teardown(new MqttError('Client disconnected', reasonCode))
    if (s && !s.destroyed) {
      await new Promise((resolve) => s.end(() => {
        if (!s.destroyed) s.destroy()
        resolve()
      }))
    }
  }

  destroy () {
    this.#closing = true
    const s = this.#stream
    this.#teardown(new MqttError('Client destroyed', REASON.UNSPECIFIED_ERROR))
    if (s && !s.destroyed) s.destroy()
  }

  async [Symbol.asyncDispose] () {
    await this.disconnect()
  }
}

export async function connect (opts) {
  const client = new MqttClient(opts)
  await client.connect()
  return client
}
