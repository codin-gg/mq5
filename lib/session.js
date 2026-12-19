import net from 'node:net'
import tls from 'node:tls'
import { MqttError, REASON } from './errors.js'
import { MqttParser } from './parser.js'
import { connectWebSocket } from './ws.js'

export function createClientState (opts) {
  const io = { parser: new MqttParser({ maximumPacketSize: opts.maximumPacketSize }), stream: null, connectPending: null, pingTimer: null, pingTimeout: null }
  const maps = { pending: new Map(), pubQueue: [], inQos2: new Set(), inAliases: new Map(), outAliases: new Map(), subs: new Set() }
  const cfg = { clientId: opts.clientId ?? '', keepAlive: opts.keepAlive ?? 60, scaleMs: opts.keepAliveScaleMs ?? 1000, pingTimeoutMs: opts.pingTimeoutMs ?? 5000, inAliasMax: opts.topicAliasMaximum ?? 0, inRxMax: opts.receiveMaximum ?? 65_535 }
  const lim = { rxMax: 65_535, outAliasMax: 0, maxPkt: Infinity, maxQos: 2, retainAvail: 1, nextId: 0, inFlight: 0, connected: false, closing: false }
  return { ...io, ...maps, ...cfg, ...lim }
}

export function resetClientState (st, err) {
  clearTimeout(st.pingTimer)
  clearTimeout(st.pingTimeout)
  const wasOpen = st.connected || st.connectPending !== null
  const pendingConnect = st.connectPending
  Object.assign(st, { pingTimer: null, pingTimeout: null, connected: false, connectPending: null, inFlight: 0 })
  pendingConnect?.reject(err)
  st.pending.forEach((e) => e.reject(err))
  st.pending.clear()
  st.pubQueue.splice(0).forEach((j) => j.reject(err))
  st.inQos2.clear()
  st.inAliases.clear()
  st.outAliases.clear()
  ;[...st.subs].forEach((s) => s.close())
  return wasOpen
}

export function buildConnectPacket (opts, st) {
  const props = { ...opts.properties }
  if (st.inAliasMax > 0) props.topicAliasMaximum ??= st.inAliasMax
  if (opts.receiveMaximum) props.receiveMaximum ??= opts.receiveMaximum
  if (opts.maximumPacketSize) props.maximumPacketSize ??= opts.maximumPacketSize
  return {
    type: 'CONNECT',
    clientId: st.clientId,
    cleanStart: opts.cleanStart ?? true,
    keepAlive: st.keepAlive,
    username: opts.username,
    password: opts.password,
    will: opts.will,
    properties: props
  }
}

export function applyConnack (st, pkt) {
  const p = pkt.properties ?? {}
  if (p.assignedClientIdentifier) st.clientId = p.assignedClientIdentifier
  if (p.serverKeepAlive !== undefined) st.keepAlive = p.serverKeepAlive
  Object.assign(st, {
    rxMax: p.receiveMaximum ?? 65_535,
    outAliasMax: p.topicAliasMaximum ?? 0,
    maxPkt: p.maximumPacketSize ?? Infinity,
    maxQos: p.maximumQoS ?? 2,
    retainAvail: p.retainAvailable ?? 1,
    connected: true
  })
}

export function openTransport (opts) {
  if (opts.connectTransport) return opts.connectTransport(opts)
  if (opts.url) {
    const u = new URL(opts.url)
    if (u.protocol === 'ws:' || u.protocol === 'wss:') return connectWebSocket(opts.url, opts.WebSocket)
    const host = u.hostname || '127.0.0.1'
    if (u.protocol === 'mqtts:') {
      return tls.connect({ host, port: Number(u.port || 8883), ...(typeof opts.tls === 'object' ? opts.tls : {}) })
    }
    return net.connect({ host, port: Number(u.port || 1883) })
  }
  const host = opts.host ?? '127.0.0.1'
  if (opts.tls) {
    return tls.connect({ host, port: opts.port ?? 8883, ...(typeof opts.tls === 'object' ? opts.tls : {}) })
  }
  return net.connect({ host, port: opts.port ?? 1883 })
}

export function settlePending (st, pkt, onSlotFreed) {
  const entry = st.pending.get(pkt.packetId)
  if (!entry) return
  st.pending.delete(pkt.packetId)
  if (entry.isPub) {
    st.inFlight--
    onSlotFreed?.()
  }
  const bad = pkt.reasonCodes ? pkt.reasonCodes.find((c) => c >= 0x80) : (pkt.reasonCode >= 0x80 ? pkt.reasonCode : undefined)
  if (bad !== undefined) entry.reject(new MqttError(pkt.properties?.reasonString || `${pkt.type} rejected`, bad))
  else entry.resolve(pkt)
}

export function allocPacketId (holder, inUseMap) {
  for (let i = 0; i < 65_535; i++) {
    holder.nextId = (holder.nextId % 65_535) + 1
    if (!inUseMap.has(holder.nextId)) return holder.nextId
  }
  throw new MqttError('Packet IDs exhausted', REASON.QUOTA_EXCEEDED)
}

export function mapOutboundAlias (topic, props, aliases, max) {
  if (max === 0 || props?.topicAlias !== undefined) return { topic, properties: props }
  if (aliases.has(topic)) return { topic: '', properties: { ...props, topicAlias: aliases.get(topic) } }
  if (aliases.size >= max) return { topic, properties: props }
  const alias = aliases.size + 1
  aliases.set(topic, alias)
  return { topic, properties: { ...props, topicAlias: alias } }
}

export function resolveInboundAlias (pkt, aliases, max) {
  const alias = pkt.properties?.topicAlias
  if (alias !== undefined) {
    if (alias === 0 || alias > max) return REASON.TOPIC_ALIAS_INVALID
    if (pkt.topic.length > 0) {
      aliases.set(alias, pkt.topic)
      return 0
    }
    if (!aliases.has(alias)) return REASON.PROTOCOL_ERROR
    pkt.topic = aliases.get(alias)
    return 0
  }
  return pkt.topic.length === 0 ? REASON.PROTOCOL_ERROR : 0
}
