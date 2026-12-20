import { EventEmitter } from 'node:events'
import { MqttError, REASON } from './errors.js'
import { encode } from './codec.js'
import { validateTopic } from './topic.js'
import { Subscription, normalizeSubscriptions } from './subscription.js'
import { createClientState, resetClientState, openTransport, allocPacketId, mapOutboundAlias, resolveInboundAlias } from './session.js'

export { Subscription }

export class MqttClient {
  #opts
  #emitter = new EventEmitter()
  #st
  #handlers

  constructor (opts = {}) {
    this.#opts = opts
    this.#st = createClientState(opts)
    const settle = (pkt) => this.#settle(pkt)
    this.#handlers = {
      CONNACK: (pkt) => this.#onConnack(pkt),
      PINGRESP: () => { clearTimeout(this.#st.pingTimeout); this.#st.pingTimeout = null; this.#schedulePing() },
      PUBLISH: (pkt) => this.#onPublish(pkt),
      PUBREL: (pkt) => this.#write({ type: 'PUBCOMP', packetId: pkt.packetId, reasonCode: this.#st.inQos2.delete(pkt.packetId) ? 0 : REASON.PACKET_IDENTIFIER_NOT_FOUND }),
      DISCONNECT: (pkt) => this.#fail(new MqttError(pkt.properties?.reasonString || 'Server sent DISCONNECT', pkt.reasonCode)),
      PUBREC: (pkt) => pkt.reasonCode < 0x80 ? this.#write({ type: 'PUBREL', packetId: pkt.packetId, reasonCode: 0 }) : settle(pkt),
      PUBACK: settle,
      PUBCOMP: settle,
      SUBACK: settle,
      UNSUBACK: settle
    }
  }

  get clientId () { return this.#st.clientId }
  get connected () { return this.#st.connected }
  get keepAlive () { return this.#st.keepAlive }
  get receiveMaximum () { return this.#st.rxMax }
  get topicAliasMaximum () { return this.#st.outAliasMax }
  on (ev, fn) { this.#emitter.on(ev, fn); return this }
  once (ev, fn) { this.#emitter.once(ev, fn); return this }
  off (ev, fn) { this.#emitter.off(ev, fn); return this }

  #write (pkt) {
    const raw = encode(pkt)
    if (raw.byteLength > this.#st.maxPkt) throw new MqttError('Packet exceeds server maximumPacketSize', REASON.PACKET_TOO_LARGE)
    if (this.#st.stream && !this.#st.stream.destroyed) this.#st.stream.write(raw)
    if (this.#st.connected && pkt.type !== 'PINGREQ') this.#schedulePing()
  }

  #schedulePing () {
    const st = this.#st
    clearTimeout(st.pingTimer)
    st.pingTimer = null
    if (!st.connected || st.keepAlive <= 0 || st.pingTimeout) return
    st.pingTimer = setTimeout(() => {
      st.pingTimer = null
      this.#write({ type: 'PINGREQ' })
      st.pingTimeout = setTimeout(() => {
        st.pingTimeout = null
        this.#fail(new MqttError('Keep-alive PINGRESP timeout', REASON.KEEP_ALIVE_TIMEOUT))
      }, st.pingTimeoutMs)
      st.pingTimeout.unref?.()
    }, st.keepAlive * st.scaleMs)
    st.pingTimer.unref?.()
  }

  async connect () {
    const st = this.#st
    if (st.connected) return
    st.closing = false
    st.parser.reset()
    const { promise, resolve, reject } = Promise.withResolvers()
    st.connectPending = { resolve, reject }
    try {
      st.stream = await openTransport(this.#opts)
    } catch (err) {
      st.connectPending = null
      throw err
    }
    st.stream.on('data', (c) => {
      try {
        for (const pkt of st.parser.push(c)) {
          if (st.closing || (!st.connected && pkt.type !== 'CONNACK')) break
          this.#handlers[pkt.type]?.(pkt)
        }
      } catch (err) { this.#fail(err) }
    })
    st.stream.on('error', (err) => this.#fail(err))
    st.stream.on('close', () => this.#teardown(new MqttError('Connection closed', REASON.UNSPECIFIED_ERROR)))
    const props = { ...this.#opts.properties }
    if (st.inAliasMax > 0) props.topicAliasMaximum ??= st.inAliasMax
    if (this.#opts.receiveMaximum) props.receiveMaximum ??= this.#opts.receiveMaximum
    if (this.#opts.maximumPacketSize) props.maximumPacketSize ??= this.#opts.maximumPacketSize
    this.#write({ type: 'CONNECT', clientId: st.clientId, cleanStart: this.#opts.cleanStart ?? true, keepAlive: st.keepAlive, username: this.#opts.username, password: this.#opts.password, will: this.#opts.will, properties: props })
    return promise
  }

  #onConnack (pkt) {
    const st = this.#st
    const pending = st.connectPending
    st.connectPending = null
    if (pkt.reasonCode >= 0x80) {
      pending.reject(new MqttError(pkt.properties?.reasonString || 'Connection refused', pkt.reasonCode))
      return this.destroy()
    }
    const p = pkt.properties ?? {}
    if (p.assignedClientIdentifier) st.clientId = p.assignedClientIdentifier
    if (p.serverKeepAlive !== undefined) st.keepAlive = p.serverKeepAlive
    Object.assign(st, { rxMax: p.receiveMaximum ?? 65_535, outAliasMax: p.topicAliasMaximum ?? 0, maxPkt: p.maximumPacketSize ?? Infinity, maxQos: p.maximumQoS ?? 2, retainAvail: p.retainAvailable ?? 1, connected: true })
    this.#schedulePing()
    this.#drain()
    pending.resolve(pkt)
  }

  #settle (pkt) {
    const entry = this.#st.pending.get(pkt.packetId)
    if (!entry) return
    this.#st.pending.delete(pkt.packetId)
    if (entry.isPub) { this.#st.inFlight--; this.#drain() }
    const bad = pkt.reasonCodes ? pkt.reasonCodes.find((c) => c >= 0x80) : (pkt.reasonCode >= 0x80 ? pkt.reasonCode : undefined)
    if (bad !== undefined) entry.reject(new MqttError(pkt.properties?.reasonString || `${pkt.type} rejected`, bad))
    else entry.resolve(pkt)
  }

  #onPublish (pkt) {
    const st = this.#st
    const code = resolveInboundAlias(pkt, st.inAliases, st.inAliasMax)
    if (code !== 0) return this.#protocolError('Invalid topic or alias', code)
    if (pkt.qos > 0 && !st.inQos2.has(pkt.packetId) && st.inQos2.size >= st.inRxMax) {
      return this.#protocolError('Inbound receiveMaximum exceeded', REASON.RECEIVE_MAXIMUM_EXCEEDED)
    }
    const emit = () => { this.#emitter.emit('message', pkt); st.subs.forEach((s) => s.push(pkt)) }
    if (pkt.qos === 0) return emit()
    if (pkt.qos === 1) { this.#write({ type: 'PUBACK', packetId: pkt.packetId }); return emit() }
    const dup = st.inQos2.has(pkt.packetId)
    st.inQos2.add(pkt.packetId)
    this.#write({ type: 'PUBREC', packetId: pkt.packetId })
    if (!dup) emit()
  }

  #drain () {
    while (this.#st.connected && this.#st.inFlight < this.#st.rxMax && this.#st.pubQueue.length > 0) {
      this.#st.inFlight++
      this.#st.pubQueue.shift().send()
    }
  }

  #sendReq (pkt, isPub = false) {
    let packetId
    try {
      packetId = allocPacketId(this.#st, this.#st.pending)
      const { promise, resolve, reject } = Promise.withResolvers()
      this.#st.pending.set(packetId, { isPub, resolve, reject })
      this.#write({ ...pkt, packetId })
      return promise
    } catch (err) {
      if (packetId !== undefined) this.#st.pending.delete(packetId)
      if (isPub) { this.#st.inFlight--; this.#drain() }
      return Promise.reject(err)
    }
  }

  async publish (topic, payload, opts = {}) {
    if (!validateTopic(topic)) throw new MqttError(`Invalid topic: ${topic}`, REASON.TOPIC_NAME_INVALID)
    const st = this.#st
    const qos = opts.qos ?? 0
    if (qos > st.maxQos) throw new MqttError(`QoS ${qos} exceeds server maximumQoS ${st.maxQos}`, REASON.QOS_NOT_SUPPORTED)
    if (opts.retain && !st.retainAvail) throw new MqttError('Server does not support retained messages', REASON.RETAIN_NOT_SUPPORTED)
    if (qos === 0) {
      const out = mapOutboundAlias(topic, opts.properties, st.outAliases, st.outAliasMax)
      return this.#write({ type: 'PUBLISH', qos: 0, dup: false, retain: Boolean(opts.retain), topic: out.topic, payload, properties: out.properties })
    }
    const { promise, resolve, reject } = Promise.withResolvers()
    st.pubQueue.push({
      reject,
      send: () => {
        const out = mapOutboundAlias(topic, opts.properties, st.outAliases, st.outAliasMax)
        this.#sendReq({ type: 'PUBLISH', qos, dup: false, retain: Boolean(opts.retain), topic: out.topic, payload, properties: out.properties }, true).then(resolve, reject)
      }
    })
    this.#drain()
    return promise
  }

  async subscribe (filter, opts = {}) {
    const subscriptions = normalizeSubscriptions(filter, opts)
    const filters = subscriptions.map((s) => s.topicFilter)
    let closeLocal
    const sub = new Subscription(filters, (push, close) => {
      closeLocal = close
      const h = { push, close }
      this.#st.subs.add(h)
      return () => this.#st.subs.delete(h)
    }, (properties) => this.#st.connected ? this.unsubscribe(filters, { properties }) : Promise.resolve())
    const properties = { ...opts.properties, ...(opts.subscriptionIdentifier !== undefined ? { subscriptionIdentifier: opts.subscriptionIdentifier } : {}) }
    return this.#sendReq({ type: 'SUBSCRIBE', subscriptions, properties }).then(() => sub, (err) => { closeLocal(); throw err })
  }

  unsubscribe (filter, opts = {}) {
    return this.#sendReq({ type: 'UNSUBSCRIBE', topicFilters: Array.isArray(filter) ? filter : [filter], properties: opts.properties })
  }

  #protocolError (msg, reasonCode) {
    try { this.#write({ type: 'DISCONNECT', reasonCode }) } catch {}
    const err = new MqttError(msg, reasonCode)
    if (this.#emitter.listenerCount('error') > 0) this.#emitter.emit('error', err)
    const s = this.#st.stream
    this.#st.closing = true
    s.end(() => { this.#teardown(err); if (!s.destroyed) s.destroy() })
  }

  #fail (err) {
    if (this.#emitter.listenerCount('error') > 0) this.#emitter.emit('error', err)
    this.#teardown(err)
    if (this.#st.stream && !this.#st.stream.destroyed) this.#st.stream.destroy()
  }

  #teardown (err) {
    if (resetClientState(this.#st, err)) this.#emitter.emit('close')
  }

  async disconnect (reasonCode = REASON.SUCCESS, properties) {
    if (this.#st.closing) return
    this.#st.closing = true
    if (this.#st.connected) this.#write({ type: 'DISCONNECT', reasonCode, properties })
    const s = this.#st.stream
    this.#teardown(new MqttError('Client disconnected', reasonCode))
    if (s && !s.destroyed) await new Promise((resolve) => s.end(() => { if (!s.destroyed) s.destroy(); resolve() }))
  }

  destroy () {
    this.#st.closing = true
    const s = this.#st.stream
    this.#teardown(new MqttError('Client destroyed', REASON.UNSPECIFIED_ERROR))
    if (s && !s.destroyed) s.destroy()
  }

  async [Symbol.asyncDispose] () { await this.disconnect() }
}

export async function connect (urlOrOpts, extraOpts) {
  const client = new MqttClient(typeof urlOrOpts === 'string' ? { ...extraOpts, url: urlOrOpts } : urlOrOpts)
  await client.connect()
  return client
}
