import net from 'node:net'
import tls from 'node:tls'
import crypto from 'node:crypto'
import { EventEmitter } from 'node:events'
import { REASON } from './errors.js'
import { encode } from './codec.js'
import { MqttParser } from './parser.js'
import { validateFilter } from './topic.js'

export class MqttServer {
  #opts
  #emitter = new EventEmitter()
  #server
  #clients = new Set()
  #byClientId = new Map()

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
    const c = {
      stream,
      meta,
      clientId: null,
      connected: false,
      closed: false,
      subs: new Map(),
      chain: Promise.resolve(),
      send: (pkt) => { if (!stream.destroyed && stream.writable) stream.write(encode(pkt)) },
      drop: (code) => {
        if (c.closed) return
        c.closed = true
        this.#clients.delete(c)
        if (c.clientId && this.#byClientId.get(c.clientId) === c) this.#byClientId.delete(c.clientId)
        if (code && !stream.destroyed) {
          c.send(c.connected ? { type: 'DISCONNECT', reasonCode: code } : { type: 'CONNACK', sessionPresent: false, reasonCode: code })
          stream.end()
        } else if (!stream.destroyed) {
          stream.destroy()
        }
      }
    }
    this.#clients.add(c)
    stream.on('data', (chunk) => {
      let pkts
      try {
        pkts = parser.push(chunk)
      } catch (err) {
        return c.drop(err?.reasonCode ?? REASON.MALFORMED_PACKET)
      }
      for (const pkt of pkts) {
        c.chain = c.chain.then(() => !c.closed && this.#onPacket(c, pkt)).catch((err) => c.drop(err?.reasonCode ?? REASON.MALFORMED_PACKET))
      }
    })
    stream.on('error', () => c.drop())
    stream.on('close', () => c.drop())
    return c
  }

  async #onPacket (c, pkt) {
    if (pkt.type === 'CONNECT') {
      if (c.connected) return c.drop(REASON.PROTOCOL_ERROR)
      if (this.#opts.authenticate) {
        const ok = await this.#opts.authenticate(c, pkt.username, pkt.password)
        if (!ok) return c.drop(REASON.BAD_USER_NAME_OR_PASSWORD)
      }
      const assigned = pkt.clientId === '' ? crypto.randomUUID() : undefined
      c.clientId = assigned ?? pkt.clientId
      const prev = this.#byClientId.get(c.clientId)
      if (prev && prev !== c) prev.drop(REASON.SESSION_TAKEN_OVER)
      this.#byClientId.set(c.clientId, c)
      c.connected = true
      const properties = { topicAliasMaximum: this.#opts.topicAliasMaximum ?? 16 }
      if (assigned) properties.assignedClientIdentifier = assigned
      c.send({ type: 'CONNACK', sessionPresent: false, reasonCode: REASON.SUCCESS, properties })
      this.#emitter.emit('client', c)
      return
    }
    if (!c.connected) return c.drop(REASON.PROTOCOL_ERROR)
    if (pkt.type === 'PINGREQ') return c.send({ type: 'PINGRESP' })
    if (pkt.type === 'SUBSCRIBE') return this.#onSubscribe(c, pkt)
    if (pkt.type === 'UNSUBSCRIBE') return this.#onUnsubscribe(c, pkt)
  }

  async #onSubscribe (c, pkt) {
    const subId = pkt.properties?.subscriptionIdentifier
    const reasonCodes = []
    for (const s of pkt.subscriptions) {
      if (!validateFilter(s.topicFilter)) {
        reasonCodes.push(REASON.TOPIC_FILTER_INVALID)
        continue
      }
      if (this.#opts.authorizeSubscribe && !(await this.#opts.authorizeSubscribe(c, s))) {
        reasonCodes.push(REASON.NOT_AUTHORIZED)
        continue
      }
      c.subs.set(s.topicFilter, { ...s, subId })
      reasonCodes.push(s.qos)
    }
    c.send({ type: 'SUBACK', packetId: pkt.packetId, reasonCodes })
  }

  #onUnsubscribe (c, pkt) {
    const reasonCodes = pkt.topicFilters.map((tf) => c.subs.delete(tf) ? REASON.SUCCESS : REASON.NO_SUBSCRIPTION_EXISTED)
    c.send({ type: 'UNSUBACK', packetId: pkt.packetId, reasonCodes })
  }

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
    for (const c of [...this.#clients]) c.drop()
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
