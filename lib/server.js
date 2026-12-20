import net from 'node:net'
import tls from 'node:tls'
import crypto from 'node:crypto'
import { EventEmitter } from 'node:events'
import { REASON } from './errors.js'
import { encode } from './codec.js'
import { MqttParser } from './parser.js'
import { validateTopic, validateFilter, matchTopic } from './topic.js'
import { allocPacketId, resolveInboundAlias, ackInboundPublish, ackInboundPubrel } from './session.js'
import { createWebSocketStream, upgradeWebSocket } from './ws.js'

const stripHopProps = ({ topicAlias: _ta, subscriptionIdentifiers: _si, willDelayInterval: _wd, ...rest } = {}) => rest
const stripProblemProps = ({ reasonString: _rs, userProperties: _up, ...rest }) => rest

function liveRetainedProps (msg, nowMs, subId) {
  let props = msg.properties
  if (props.messageExpiryInterval !== undefined) {
    const rem = props.messageExpiryInterval - Math.floor((nowMs - msg.storedAt) / 1000)
    if (rem <= 0) return null
    props = { ...props, messageExpiryInterval: rem }
  }
  return subId !== undefined ? { ...props, subscriptionIdentifiers: [subId] } : props
}

function resetIdle (c, scaleMs = 1000) {
  clearTimeout(c.idleTimer)
  c.idleTimer = null
  if (!c.connected || c.keepAlive <= 0) return
  c.idleTimer = setTimeout(() => c.drop(REASON.KEEP_ALIVE_TIMEOUT, true), Math.ceil(c.keepAlive * 1.5 * scaleMs))
  c.idleTimer.unref?.()
}

function sendSession (c, pkt) {
  if (c.stream.destroyed || !c.stream.writable) return false
  const noProb = c.problemInfo === 0 && pkt.properties && pkt.type !== 'CONNACK' && pkt.type !== 'PUBLISH' && pkt.type !== 'AUTH'
  const out = noProb ? { ...pkt, properties: stripProblemProps(pkt.properties) } : pkt
  let raw = encode(out)
  if (raw.byteLength > c.maxPkt && pkt.type !== 'PUBLISH' && (out.properties?.reasonString || out.properties?.userProperties)) {
    raw = encode({ ...out, properties: stripProblemProps(out.properties) })
  }
  if (raw.byteLength > c.maxPkt) return false
  c.stream.write(raw)
  return true
}

function deliverSession (c, msg) {
  if (msg.qos === 0) return sendSession(c, { type: 'PUBLISH', ...msg, dup: false })
  const packetId = allocPacketId(c, c.outPending)
  c.outPending.set(packetId, true)
  if (!sendSession(c, { type: 'PUBLISH', ...msg, packetId, dup: false })) c.outPending.delete(packetId)
}

export class MqttServer {
  #opts
  #emitter = new EventEmitter()
  #server
  #clients = new Set()
  #byClientId = new Map()
  #retained = new Map()
  #handlers

  constructor (opts = {}) {
    this.#opts = opts
    const onConn = (socket) => this.handleStream(socket)
    this.#server = opts.tls ? tls.createServer(opts.tls, onConn) : net.createServer(onConn)
    this.#server.on('error', (err) => this.#emitter.listenerCount('error') > 0 && this.#emitter.emit('error', err))
    const clearOut = (c, pkt) => c.outPending.delete(pkt.packetId)
    this.#handlers = {
      PINGREQ: (c) => c.send({ type: 'PINGRESP' }),
      SUBSCRIBE: (c, pkt) => this.#onSubscribe(c, pkt),
      UNSUBSCRIBE: (c, pkt) => c.send({ type: 'UNSUBACK', packetId: pkt.packetId, reasonCodes: pkt.topicFilters.map((tf) => c.subs.delete(tf) ? 0 : REASON.NO_SUBSCRIPTION_EXISTED) }),
      PUBLISH: (c, pkt) => this.#onPublish(c, pkt),
      PUBREL: (c, pkt) => ackInboundPubrel(pkt, c.inQos2, c.send),
      PUBACK: clearOut,
      PUBCOMP: clearOut,
      PUBREC: (c, pkt) => pkt.reasonCode >= 0x80 ? clearOut(c, pkt) : c.send({ type: 'PUBREL', packetId: pkt.packetId, reasonCode: 0 }),
      DISCONNECT: (c, pkt) => c.drop(null, pkt.reasonCode === REASON.DISCONNECT_WITH_WILL)
    }
  }

  get port () { return this.#server.address()?.port ?? null }
  on (ev, fn) { this.#emitter.on(ev, fn); return this }
  once (ev, fn) { this.#emitter.once(ev, fn); return this }
  off (ev, fn) { this.#emitter.off(ev, fn); return this }

  #dropClient (c, code, fireWill = true) {
    if (c.closed) return
    c.closed = true
    clearTimeout(c.idleTimer)
    for (const m of [c.outPending, c.inQos2, c.subs]) m.clear()
    this.#clients.delete(c)
    if (c.clientId && this.#byClientId.get(c.clientId) === c) this.#byClientId.delete(c.clientId)
    const will = fireWill ? c.will : null
    c.will = null
    if (code && !c.stream.destroyed) {
      c.send({ type: c.connected ? 'DISCONNECT' : 'CONNACK', sessionPresent: false, reasonCode: code })
      c.stream.end()
    } else if (!c.stream.destroyed) c.stream.destroy()
    if (will && validateTopic(will.topic)) this.#ingest(null, will.topic, will.payload, will.qos ?? 0, Boolean(will.retain), stripHopProps(will.properties))
  }

  handleWebSocket (ws, meta = {}) { return this.handleStream(createWebSocketStream(ws), { ...meta, ws }) }
  handleUpgrade (req, socket, head) { const ws = upgradeWebSocket(req, socket, head); return ws ? this.handleWebSocket(ws, { req }) : null }

  handleStream (stream, meta = {}) {
    const parser = new MqttParser({ maximumPacketSize: this.#opts.maximumPacketSize })
    const base = { stream, meta, clientId: null, will: null, connected: false, closed: false, keepAlive: 0, maxPkt: Infinity, problemInfo: 1, idleTimer: null, nextId: 0 }
    const maps = { subs: new Map(), inAliases: new Map(), inQos2: new Set(), outPending: new Map(), chain: Promise.resolve() }
    const c = { ...base, ...maps, send: (pkt) => sendSession(c, pkt), drop: (code, fireWill) => this.#dropClient(c, code, fireWill) }
    this.#clients.add(c)
    stream.on('data', (chunk) => {
      try {
        for (const pkt of parser.push(chunk)) {
          c.chain = c.chain.then(() => !c.closed && this.#onPacket(c, pkt)).catch((err) => c.drop(err.reasonCode ?? REASON.MALFORMED_PACKET, true))
        }
      } catch (err) { c.drop(err.reasonCode ?? REASON.MALFORMED_PACKET, true) }
    })
    stream.on('error', () => c.drop(null, true))
    stream.on('close', () => c.drop(null, true))
    return c
  }

  async #onPacket (c, pkt) {
    if (pkt.type !== 'CONNECT') {
      if (!c.connected) return c.drop(REASON.PROTOCOL_ERROR, false)
      resetIdle(c, this.#opts.keepAliveScaleMs)
      return this.#handlers[pkt.type]?.(c, pkt)
    }
    if (c.connected) return c.drop(REASON.PROTOCOL_ERROR, true)
    if (this.#opts.authenticate && !(await this.#opts.authenticate(c, pkt.username, pkt.password))) return c.drop(REASON.BAD_USER_NAME_OR_PASSWORD, false)
    const assigned = pkt.clientId === '' ? crypto.randomUUID() : undefined
    Object.assign(c, { clientId: assigned ?? pkt.clientId, keepAlive: pkt.keepAlive ?? 0, maxPkt: pkt.properties?.maximumPacketSize ?? Infinity, problemInfo: pkt.properties?.requestProblemInformation ?? 1, will: pkt.will ?? null, connected: true })
    const prev = this.#byClientId.get(c.clientId)
    if (prev && prev !== c) prev.drop(REASON.SESSION_TAKEN_OVER, true)
    this.#byClientId.set(c.clientId, c)
    resetIdle(c, this.#opts.keepAliveScaleMs)
    const properties = { topicAliasMaximum: this.#opts.topicAliasMaximum ?? 16 }
    if (this.#opts.receiveMaximum) properties.receiveMaximum = this.#opts.receiveMaximum
    if (assigned) properties.assignedClientIdentifier = assigned
    c.send({ type: 'CONNACK', sessionPresent: false, reasonCode: REASON.SUCCESS, properties })
    this.#emitter.emit('client', c)
  }

  async #onPublish (c, pkt) {
    const aliasErr = resolveInboundAlias(pkt, c.inAliases, this.#opts.topicAliasMaximum ?? 16)
    if (aliasErr !== 0 || !validateTopic(pkt.topic)) return c.drop(aliasErr || REASON.TOPIC_NAME_INVALID, true)
    if (pkt.qos > 0 && !c.inQos2.has(pkt.packetId) && c.inQos2.size >= (this.#opts.receiveMaximum ?? 65_535)) return c.drop(REASON.RECEIVE_MAXIMUM_EXCEEDED, true)
    if (this.#opts.authorizePublish && !(await this.#opts.authorizePublish(c, pkt))) {
      return pkt.qos > 0 && c.send({ type: pkt.qos === 1 ? 'PUBACK' : 'PUBREC', packetId: pkt.packetId, reasonCode: REASON.NOT_AUTHORIZED })
    }
    if (ackInboundPublish(pkt, c.inQos2, c.send)) this.#ingest(c, pkt.topic, pkt.payload, pkt.qos, Boolean(pkt.retain), stripHopProps(pkt.properties))
  }

  #ingest (sender, topic, payload, qos, retain, cleanProps) {
    if (retain) {
      if (payload.byteLength === 0) this.#retained.delete(topic)
      else this.#retained.set(topic, { topic, payload, qos, properties: cleanProps, storedAt: (this.#opts.now ?? Date.now)() })
    }
    for (const target of this.#clients) {
      const matches = target.connected ? [...target.subs.values()].filter((s) => !(s.noLocal && target === sender) && matchTopic(s.topicFilter, topic)) : []
      if (matches.length === 0) continue
      const subIds = matches.flatMap((m) => m.subId !== undefined ? [m.subId] : [])
      const properties = subIds.length > 0 ? { ...cleanProps, subscriptionIdentifiers: subIds } : cleanProps
      deliverSession(target, { topic, payload, qos: Math.min(qos, Math.max(...matches.map((m) => m.qos))), retain: matches.some((m) => m.retainAsPublished) && retain, properties })
    }
  }

  async #onSubscribe (c, pkt) {
    const subId = pkt.properties?.subscriptionIdentifier
    const reasonCodes = []
    const retainSubs = []
    for (const s of pkt.subscriptions) {
      if (!validateFilter(s.topicFilter)) reasonCodes.push(REASON.TOPIC_FILTER_INVALID)
      else if (this.#opts.authorizeSubscribe && !(await this.#opts.authorizeSubscribe(c, s))) reasonCodes.push(REASON.NOT_AUTHORIZED)
      else {
        const existed = c.subs.has(s.topicFilter)
        const entry = { ...s, subId }
        c.subs.set(s.topicFilter, entry)
        reasonCodes.push(s.qos)
        if ((s.retainHandling ?? 0) === 0 || (s.retainHandling === 1 && !existed)) retainSubs.push(entry)
      }
    }
    c.send({ type: 'SUBACK', packetId: pkt.packetId, reasonCodes })
    const nowMs = (this.#opts.now ?? Date.now)()
    for (const entry of retainSubs) {
      for (const msg of [...this.#retained.values()]) {
        if (!matchTopic(entry.topicFilter, msg.topic)) continue
        const properties = liveRetainedProps(msg, nowMs, entry.subId)
        if (!properties) this.#retained.delete(msg.topic)
        else deliverSession(c, { topic: msg.topic, payload: msg.payload, qos: Math.min(msg.qos, entry.qos), retain: true, properties })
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

export const createServer = (opts) => new MqttServer(opts)
