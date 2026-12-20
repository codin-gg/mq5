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

export function openTransport (opts) {
  if (opts.connectTransport) return opts.connectTransport(opts)
  const tlsOpts = typeof opts.tls === 'object' ? opts.tls : {}
  if (opts.url) {
    const u = new URL(opts.url)
    if (u.protocol === 'ws:' || u.protocol === 'wss:') return connectWebSocket(opts.url, opts.WebSocket)
    const isTls = u.protocol === 'mqtts:'
    const port = Number(u.port || (isTls ? 8883 : 1883))
    return isTls ? tls.connect({ host: u.hostname, port, ...tlsOpts }) : net.connect({ host: u.hostname, port })
  }
  const host = opts.host ?? '127.0.0.1'
  return opts.tls ? tls.connect({ host, port: opts.port ?? 8883, ...tlsOpts }) : net.connect({ host, port: opts.port ?? 1883 })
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
  if (alias === undefined) return pkt.topic.length === 0 ? REASON.PROTOCOL_ERROR : 0
  if (alias === 0 || alias > max) return REASON.TOPIC_ALIAS_INVALID
  if (pkt.topic.length > 0) {
    aliases.set(alias, pkt.topic)
    return 0
  }
  if (!aliases.has(alias)) return REASON.PROTOCOL_ERROR
  pkt.topic = aliases.get(alias)
  return 0
}
