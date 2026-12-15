import net from 'node:net'
import tls from 'node:tls'
import { EventEmitter } from 'node:events'
import { MqttError, REASON } from './errors.js'
import { encode } from './codec.js'
import { MqttParser } from './parser.js'
import { validateTopic } from './topic.js'

export class MqttClient {
  #opts
  #emitter = new EventEmitter()
  #parser
  #stream = null
  #clientId
  #keepAlive
  #keepAliveScaleMs
  #pingTimeoutMs
  #pingTimer = null
  #pingTimeout = null
  #nextPacketId = 0
  #pending = new Map()
  #inFlightPubs = 0
  #pubQueue = []
  #inboundQos2 = new Set()
  #inboundAliases = new Map()
  #outboundAliases = new Map()
  #inboundAliasMax
  #serverReceiveMax = 65_535
  #serverAliasMax = 0
  #serverMaxPacketSize = Infinity
  #connected = false
  #closing = false
  #connectPending = null

  constructor (opts = {}) {
    this.#opts = opts
    this.#clientId = opts.clientId ?? ''
    this.#keepAlive = opts.keepAlive ?? 60
    this.#keepAliveScaleMs = opts.keepAliveScaleMs ?? 1000
    this.#pingTimeoutMs = opts.pingTimeoutMs ?? 5000
    this.#inboundAliasMax = opts.topicAliasMaximum ?? 0
    this.#parser = new MqttParser({ maximumPacketSize: opts.maximumPacketSize })
  }

  get clientId () { return this.#clientId }
  get connected () { return this.#connected }
  get keepAlive () { return this.#keepAlive }
  get receiveMaximum () { return this.#serverReceiveMax }
  get topicAliasMaximum () { return this.#serverAliasMax }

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
    const raw = encode(pkt)
    if (raw.byteLength > this.#serverMaxPacketSize) {
      throw new MqttError('Packet exceeds server maximumPacketSize', REASON.PACKET_TOO_LARGE)
    }
    if (this.#stream && !this.#stream.destroyed) this.#stream.write(raw)
    if (this.#connected && pkt.type !== 'PINGREQ') this.#schedulePing()
  }

  #allocPacketId () {
    for (let i = 0; i < 65_535; i++) {
      this.#nextPacketId = (this.#nextPacketId % 65_535) + 1
      if (!this.#pending.has(this.#nextPacketId)) return this.#nextPacketId
    }
    throw new MqttError('Packet IDs exhausted', REASON.QUOTA_EXCEEDED)
  }

  #drainPubQueue () {
    while (this.#connected && this.#inFlightPubs < this.#serverReceiveMax && this.#pubQueue.length > 0) {
      const job = this.#pubQueue.shift()
      this.#inFlightPubs++
      job.send()
    }
  }

  #releasePubSlot (packetId) {
    const entry = this.#pending.get(packetId)
    if (!entry) return null
    this.#pending.delete(packetId)
    if (entry.isPub) {
      this.#inFlightPubs--
      this.#drainPubQueue()
    }
    return entry
  }

  #clearTimers () {
    clearTimeout(this.#pingTimer); this.#pingTimer = null
    clearTimeout(this.#pingTimeout); this.#pingTimeout = null
  }

  #schedulePing () {
    clearTimeout(this.#pingTimer); this.#pingTimer = null
    if (!this.#connected || this.#keepAlive <= 0 || this.#pingTimeout) return
    this.#pingTimer = setTimeout(() => {
      this.#pingTimer = null
      this.#write({ type: 'PINGREQ' })
      this.#pingTimeout = setTimeout(() => {
        this.#pingTimeout = null
        this.#fail(new MqttError('Keep-alive PINGRESP timeout', REASON.KEEP_ALIVE_TIMEOUT))
      }, this.#pingTimeoutMs)
    }, this.#keepAlive * this.#keepAliveScaleMs)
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

    const props = { ...this.#opts.properties }
    if (this.#inboundAliasMax > 0 && props.topicAliasMaximum === undefined) props.topicAliasMaximum = this.#inboundAliasMax
    if (this.#opts.receiveMaximum && props.receiveMaximum === undefined) props.receiveMaximum = this.#opts.receiveMaximum
    if (this.#opts.maximumPacketSize && props.maximumPacketSize === undefined) props.maximumPacketSize = this.#opts.maximumPacketSize

    this.#write({
      type: 'CONNECT',
      clientId: this.#clientId,
      cleanStart: this.#opts.cleanStart ?? true,
      keepAlive: this.#keepAlive,
      username: this.#opts.username,
      password: this.#opts.password,
      will: this.#opts.will,
      properties: props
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
      const p = pkt.properties ?? {}
      if (p.assignedClientIdentifier) this.#clientId = p.assignedClientIdentifier
      if (p.serverKeepAlive !== undefined) this.#keepAlive = p.serverKeepAlive
      this.#serverReceiveMax = p.receiveMaximum ?? 65_535
      this.#serverAliasMax = p.topicAliasMaximum ?? 0
      this.#serverMaxPacketSize = p.maximumPacketSize ?? Infinity
      this.#connected = true
      this.#schedulePing()
      this.#drainPubQueue()
      pending.resolve(pkt)
      return
    }
    if (pkt.type === 'PINGRESP') {
      clearTimeout(this.#pingTimeout)
      this.#pingTimeout = null
      this.#schedulePing()
    }
    if (pkt.type === 'PUBACK' || pkt.type === 'PUBCOMP') {
      const entry = this.#releasePubSlot(pkt.packetId)
      if (!entry) return
      if (pkt.reasonCode >= 0x80) entry.reject(new MqttError(pkt.properties?.reasonString || `${pkt.type} rejected`, pkt.reasonCode))
      else entry.resolve(pkt)
    } else if (pkt.type === 'PUBREC') {
      if (pkt.reasonCode >= 0x80) {
        const entry = this.#releasePubSlot(pkt.packetId)
        entry?.reject(new MqttError(pkt.properties?.reasonString || 'PUBREC rejected', pkt.reasonCode))
        return
      }
      const entry = this.#pending.get(pkt.packetId)
      if (entry) entry.stage = 'PUBCOMP'
      this.#write({ type: 'PUBREL', packetId: pkt.packetId, reasonCode: REASON.SUCCESS })
    } else if (pkt.type === 'PUBLISH') {
      this.#handleInboundPublish(pkt)
    } else if (pkt.type === 'PUBREL') {
      const ok = this.#inboundQos2.delete(pkt.packetId)
      this.#write({ type: 'PUBCOMP', packetId: pkt.packetId, reasonCode: ok ? REASON.SUCCESS : REASON.PACKET_IDENTIFIER_NOT_FOUND })
    } else if (pkt.type === 'DISCONNECT') {
      this.#fail(new MqttError(pkt.properties?.reasonString || 'Server sent DISCONNECT', pkt.reasonCode))
    }
  }

  #prepareOutbound (topic, props) {
    if (this.#serverAliasMax === 0 || props?.topicAlias !== undefined) return { topic, properties: props }
    const existing = this.#outboundAliases.get(topic)
    if (existing) return { topic: '', properties: { ...props, topicAlias: existing } }
    if (this.#outboundAliases.size < this.#serverAliasMax) {
      const alias = this.#outboundAliases.size + 1
      this.#outboundAliases.set(topic, alias)
      return { topic, properties: { ...props, topicAlias: alias } }
    }
    return { topic, properties: props }
  }

  #handleInboundPublish (pkt) {
    const alias = pkt.properties?.topicAlias
    if (alias !== undefined) {
      if (alias === 0 || alias > this.#inboundAliasMax) {
        this.#write({ type: 'DISCONNECT', reasonCode: REASON.TOPIC_ALIAS_INVALID })
        return this.#fail(new MqttError('Invalid topic alias', REASON.TOPIC_ALIAS_INVALID))
      }
      if (pkt.topic.length > 0) {
        this.#inboundAliases.set(alias, pkt.topic)
      } else {
        const resolved = this.#inboundAliases.get(alias)
        if (!resolved) {
          this.#write({ type: 'DISCONNECT', reasonCode: REASON.PROTOCOL_ERROR })
          return this.#fail(new MqttError('Unknown topic alias', REASON.PROTOCOL_ERROR))
        }
        pkt.topic = resolved
      }
    } else if (pkt.topic.length === 0) {
      this.#write({ type: 'DISCONNECT', reasonCode: REASON.PROTOCOL_ERROR })
      return this.#fail(new MqttError('Empty topic without alias', REASON.PROTOCOL_ERROR))
    }

    if (pkt.qos === 0) {
      this.#deliver(pkt)
    } else if (pkt.qos === 1) {
      this.#write({ type: 'PUBACK', packetId: pkt.packetId })
      this.#deliver(pkt)
    } else if (pkt.qos === 2) {
      const dup = this.#inboundQos2.has(pkt.packetId)
      this.#inboundQos2.add(pkt.packetId)
      this.#write({ type: 'PUBREC', packetId: pkt.packetId })
      if (!dup) this.#deliver(pkt)
    }
  }

  #deliver (pkt) {
    this.#emitter.emit('message', pkt)
  }

  publish (topic, payload, opts = {}) {
    if (!validateTopic(topic)) {
      return Promise.reject(new MqttError(`Invalid topic: ${topic}`, REASON.TOPIC_NAME_INVALID))
    }
    const qos = opts.qos ?? 0
    if (qos === 0) {
      try {
        const out = this.#prepareOutbound(topic, opts.properties)
        this.#write({ type: 'PUBLISH', qos: 0, dup: false, retain: Boolean(opts.retain), topic: out.topic, payload, properties: out.properties })
        return Promise.resolve()
      } catch (err) {
        return Promise.reject(err)
      }
    }
    const { promise, resolve, reject } = Promise.withResolvers()
    this.#pubQueue.push({
      reject,
      send: () => {
        try {
          const packetId = this.#allocPacketId()
          const out = this.#prepareOutbound(topic, opts.properties)
          this.#pending.set(packetId, { isPub: true, stage: qos === 1 ? 'PUBACK' : 'PUBREC', resolve, reject })
          this.#write({ type: 'PUBLISH', qos, dup: false, retain: Boolean(opts.retain), packetId, topic: out.topic, payload, properties: out.properties })
        } catch (err) {
          this.#inFlightPubs--
          reject(err)
        }
      }
    })
    this.#drainPubQueue()
    return promise
  }

  #fail (err) {
    this.#emitError(err)
    this.#teardown(err)
    if (this.#stream && !this.#stream.destroyed) this.#stream.destroy()
  }

  #teardown (err) {
    this.#clearTimers()
    const wasOpen = this.#connected || this.#connectPending !== null
    this.#connected = false
    if (this.#connectPending) {
      const p = this.#connectPending
      this.#connectPending = null
      p.reject(err)
    }
    for (const entry of this.#pending.values()) entry.reject(err)
    this.#pending.clear()
    for (const job of this.#pubQueue.splice(0)) job.reject(err)
    this.#inFlightPubs = 0
    this.#inboundQos2.clear()
    this.#inboundAliases.clear()
    this.#outboundAliases.clear()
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
