import net from 'node:net'
import tls from 'node:tls'
import crypto from 'node:crypto'
import { EventEmitter } from 'node:events'
import { REASON } from './errors.js'
import { encode } from './codec.js'
import { MqttParser } from './parser.js'
import { validateTopic, validateFilter, matchTopic } from './topic.js'
import { allocPacketId, resolveInboundAlias } from './session.js'
import { createWebSocketStream, upgradeWebSocket } from './ws.js'

function stripHopProps (props) {
  if (!props) return {}
  const { topicAlias: _ta, subscriptionIdentifiers: _si, willDelayInterval: _wd, ...rest } = props
  return rest
}

function stripProblemProps (props) {
  const { reasonString: _rs, userProperties: _up, ...rest } = props
  return rest
}

export class MqttServer {
  #opts
  #emitter = new EventEmitter()
  #server
  #clients = new Set()
  #byClientId = new Map()
  #retained = new Map()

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

  #resetIdle (c) {
    clearTimeout(c.idleTimer)
    c.idleTimer = null
    if (!c.connected || c.closed || c.keepAlive <= 0) return
    const scaleMs = this.#opts.keepAliveScaleMs ?? 1000
    c.idleTimer = setTimeout(() => c.drop(REASON.KEEP_ALIVE_TIMEOUT, true), Math.ceil(c.keepAlive * 1.5 * scaleMs))
    c.idleTimer.unref?.()
  }

  handleWebSocket (ws, meta = {}) {
    return this.handleStream(createWebSocketStream(ws), { ...meta, ws })
  }

  handleUpgrade (req, socket, head) {
    const ws = upgradeWebSocket(req, socket, head)
    return ws ? this.handleWebSocket(ws, { req }) : null
  }

  handleStream (stream, meta = {}) {
    const parser = new MqttParser({ maximumPacketSize: this.#opts.maximumPacketSize })
    const c = {
      stream,
      meta,
      clientId: null,
      will: null,
      connected: false,
      closed: false,
      keepAlive: 0,
      maxPkt: Infinity,
      problemInfo: 1,
      idleTimer: null,
      nextId: 0,
      subs: new Map(),
      inAliases: new Map(),
      inQos2: new Set(),
      outPending: new Map(),
      chain: Promise.resolve(),
      send: (pkt) => {
        if (stream.destroyed || !stream.writable) return false
        const noProb = c.problemInfo === 0 && pkt.properties && pkt.type !== 'CONNACK' && pkt.type !== 'PUBLISH' && pkt.type !== 'AUTH'
        let out = noProb ? { ...pkt, properties: stripProblemProps(pkt.properties) } : pkt
        let raw = encode(out)
        if (raw.byteLength > c.maxPkt && pkt.type !== 'PUBLISH' && (out.properties?.reasonString || out.properties?.userProperties)) {
          out = { ...out, properties: stripProblemProps(out.properties) }
          raw = encode(out)
        }
        if (raw.byteLength > c.maxPkt) return false
        stream.write(raw)
        return true
      },
      drop: (code, fireWill = true) => {
        if (c.closed) return
        c.closed = true
        clearTimeout(c.idleTimer)
        c.outPending.clear()
        c.inQos2.clear()
        c.subs.clear()
        this.#clients.delete(c)
        if (c.clientId && this.#byClientId.get(c.clientId) === c) this.#byClientId.delete(c.clientId)
        const will = fireWill ? c.will : null
        c.will = null
        if (code && !stream.destroyed) {
          try { c.send(c.connected ? { type: 'DISCONNECT', reasonCode: code } : { type: 'CONNACK', sessionPresent: false, reasonCode: code }) } catch {}
          stream.end()
        } else if (!stream.destroyed) stream.destroy()
        if (will && validateTopic(will.topic)) {
          this.#ingest(null, will.topic, will.payload, will.qos ?? 0, Boolean(will.retain), stripHopProps(will.properties))
        }
      }
    }
    this.#clients.add(c)
    stream.on('data', (chunk) => {
      let pkts
      try { pkts = parser.push(chunk) } catch (err) { return c.drop(err?.reasonCode ?? REASON.MALFORMED_PACKET, true) }
      for (const pkt of pkts) {
        c.chain = c.chain.then(() => !c.closed && this.#onPacket(c, pkt)).catch((err) => c.drop(err?.reasonCode ?? REASON.MALFORMED_PACKET, true))
      }
    })
    stream.on('error', () => c.drop(null, true))
    stream.on('close', () => c.drop(null, true))
    return c
  }

  async #onPacket (c, pkt) {
    if (pkt.type === 'CONNECT') {
      if (c.connected) return c.drop(REASON.PROTOCOL_ERROR, true)
      if (this.#opts.authenticate && !(await this.#opts.authenticate(c, pkt.username, pkt.password))) {
        return c.drop(REASON.BAD_USER_NAME_OR_PASSWORD, false)
      }
      const assigned = pkt.clientId === '' ? crypto.randomUUID() : undefined
      c.clientId = assigned ?? pkt.clientId
      c.keepAlive = pkt.keepAlive ?? 0
      c.maxPkt = pkt.properties?.maximumPacketSize ?? Infinity
      c.problemInfo = pkt.properties?.requestProblemInformation ?? 1
      c.will = pkt.will ?? null
      const prev = this.#byClientId.get(c.clientId)
      if (prev && prev !== c) prev.drop(REASON.SESSION_TAKEN_OVER, true)
      this.#byClientId.set(c.clientId, c)
      c.connected = true
      this.#resetIdle(c)
      const properties = { topicAliasMaximum: this.#opts.topicAliasMaximum ?? 16 }
      if (this.#opts.receiveMaximum) properties.receiveMaximum = this.#opts.receiveMaximum
      if (assigned) properties.assignedClientIdentifier = assigned
      c.send({ type: 'CONNACK', sessionPresent: false, reasonCode: REASON.SUCCESS, properties })
      return this.#emitter.emit('client', c)
    }
    if (!c.connected) return c.drop(REASON.PROTOCOL_ERROR, false)
    this.#resetIdle(c)
    if (pkt.type === 'PINGREQ') return c.send({ type: 'PINGRESP' })
    if (pkt.type === 'SUBSCRIBE') return this.#onSubscribe(c, pkt)
    if (pkt.type === 'UNSUBSCRIBE') return c.send({ type: 'UNSUBACK', packetId: pkt.packetId, reasonCodes: pkt.topicFilters.map((tf) => c.subs.delete(tf) ? 0 : REASON.NO_SUBSCRIPTION_EXISTED) })
    if (pkt.type === 'PUBLISH') return this.#onPublish(c, pkt)
    if (pkt.type === 'PUBREL') return c.send({ type: 'PUBCOMP', packetId: pkt.packetId, reasonCode: c.inQos2.delete(pkt.packetId) ? 0 : REASON.PACKET_IDENTIFIER_NOT_FOUND })
    if (pkt.type === 'PUBACK' || pkt.type === 'PUBCOMP') return c.outPending.delete(pkt.packetId)
    if (pkt.type === 'PUBREC') return pkt.reasonCode >= 0x80 ? c.outPending.delete(pkt.packetId) : c.send({ type: 'PUBREL', packetId: pkt.packetId, reasonCode: 0 })
    if (pkt.type === 'DISCONNECT') c.drop(null, pkt.reasonCode === REASON.DISCONNECT_WITH_WILL)
  }

  async #onPublish (c, pkt) {
    const aliasErr = resolveInboundAlias(pkt, c.inAliases, this.#opts.topicAliasMaximum ?? 16)
    if (aliasErr !== 0) return c.drop(aliasErr, true)
    if (!validateTopic(pkt.topic)) return c.drop(REASON.TOPIC_NAME_INVALID, true)
    const rxLimit = this.#opts.receiveMaximum ?? 65_535
    if (pkt.qos > 0 && !c.inQos2.has(pkt.packetId) && c.inQos2.size >= rxLimit) {
      return c.drop(REASON.RECEIVE_MAXIMUM_EXCEEDED, true)
    }
    if (this.#opts.authorizePublish && !(await this.#opts.authorizePublish(c, pkt))) {
      if (pkt.qos > 0) c.send({ type: pkt.qos === 1 ? 'PUBACK' : 'PUBREC', packetId: pkt.packetId, reasonCode: REASON.NOT_AUTHORIZED })
      return
    }
    if (pkt.qos === 1) c.send({ type: 'PUBACK', packetId: pkt.packetId, reasonCode: 0 })
    else if (pkt.qos === 2) {
      const dup = c.inQos2.has(pkt.packetId)
      c.inQos2.add(pkt.packetId)
      c.send({ type: 'PUBREC', packetId: pkt.packetId, reasonCode: 0 })
      if (dup) return
    }
    this.#ingest(c, pkt.topic, pkt.payload, pkt.qos, Boolean(pkt.retain), stripHopProps(pkt.properties))
  }

  #ingest (sender, topic, payload, qos, retain, cleanProps) {
    if (retain) {
      if (payload.byteLength === 0) this.#retained.delete(topic)
      else this.#retained.set(topic, { topic, payload, qos, properties: cleanProps, storedAt: (this.#opts.now ?? Date.now)() })
    }
    for (const target of this.#clients) {
      if (!target.connected || target.closed) continue
      const matches = [...target.subs.values()].filter((s) => !(s.noLocal && target === sender) && matchTopic(s.topicFilter, topic))
      if (matches.length === 0) continue
      const outQos = Math.min(qos, Math.max(...matches.map((m) => m.qos)))
      const outRetain = matches.some((m) => m.retainAsPublished) ? retain : false
      const subIds = matches.map((m) => m.subId).filter((id) => id !== undefined)
      const properties = subIds.length > 0 ? { ...cleanProps, subscriptionIdentifiers: subIds } : cleanProps
      this.#deliver(target, { topic, payload, qos: outQos, retain: outRetain, properties })
    }
  }

  #deliver (target, msg) {
    if (msg.qos === 0) return target.send({ type: 'PUBLISH', ...msg, dup: false })
    const packetId = allocPacketId(target, target.outPending)
    target.outPending.set(packetId, true)
    if (!target.send({ type: 'PUBLISH', ...msg, packetId, dup: false })) target.outPending.delete(packetId)
  }

  async #onSubscribe (c, pkt) {
    const subId = pkt.properties?.subscriptionIdentifier
    const reasonCodes = []
    const retainSubs = []
    for (const s of pkt.subscriptions) {
      if (!validateFilter(s.topicFilter)) { reasonCodes.push(REASON.TOPIC_FILTER_INVALID); continue }
      if (this.#opts.authorizeSubscribe && !(await this.#opts.authorizeSubscribe(c, s))) { reasonCodes.push(REASON.NOT_AUTHORIZED); continue }
      const existed = c.subs.has(s.topicFilter)
      const entry = { ...s, subId }
      c.subs.set(s.topicFilter, entry)
      reasonCodes.push(s.qos)
      if ((s.retainHandling ?? 0) === 0 || (s.retainHandling === 1 && !existed)) retainSubs.push(entry)
    }
    c.send({ type: 'SUBACK', packetId: pkt.packetId, reasonCodes })
    const nowMs = (this.#opts.now ?? Date.now)()
    for (const entry of retainSubs) {
      for (const msg of [...this.#retained.values()]) {
        if (!matchTopic(entry.topicFilter, msg.topic)) continue
        let baseProps = msg.properties
        if (baseProps.messageExpiryInterval !== undefined) {
          const rem = baseProps.messageExpiryInterval - Math.floor((nowMs - msg.storedAt) / 1000)
          if (rem <= 0) {
            this.#retained.delete(msg.topic)
            continue
          }
          baseProps = { ...baseProps, messageExpiryInterval: rem }
        }
        const properties = entry.subId !== undefined ? { ...baseProps, subscriptionIdentifiers: [entry.subId] } : baseProps
        this.#deliver(c, { topic: msg.topic, payload: msg.payload, qos: Math.min(msg.qos, entry.qos), retain: true, properties })
      }
    }
  }

  listen (port = 0, host = '127.0.0.1') {
    const { promise, resolve, reject } = Promise.withResolvers()
    this.#server.once('error', reject)
    this.#server.listen(port, host, () => { this.#server.off('error', reject); resolve(this.#server.address().port) })
    return promise
  }

  async close () {
    for (const c of [...this.#clients]) c.drop(null, false)
    if (this.#server.listening) await new Promise((resolve) => this.#server.close(() => resolve()))
  }

  async [Symbol.asyncDispose] () { await this.close() }
}

export function createServer (opts) { return new MqttServer(opts) }
