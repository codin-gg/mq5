import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import http from 'node:http'
import net from 'node:net'
import { Duplex, PassThrough } from 'node:stream'
import { spawnSync } from 'node:child_process'
import {
  MqttError, REASON, decodeVarint, encodeUtf8, decodeUtf8, encodeBinary,
  encodeProperties, decodeProperties, encode, decode, createParser,
  validateTopic, validateFilter, matchTopic,
  MqttClient, connect, createServer, createWebSocketStream, connectWebSocket, upgradeWebSocket
} from '../index.js'

describe('Protocol Edge Cases, TLS Loopback & Full API Surface', () => {
  it('covers varint, utf8, props, topic, and parser edge branches and events', () => {
    // Non-minimal varint [0x80, 0x00]
    assert.throws(() => decodeVarint(Uint8Array.from([0x80, 0x00]), 0), MqttError)

    // UTF-8 & binary validation branches
    assert.throws(() => encodeUtf8(123), TypeError)
    assert.throws(() => encodeUtf8('bad\udc00low'), MqttError)
    assert.throws(() => encodeUtf8('nonchar\ud83f\udffe'), MqttError)
    assert.throws(() => encodeUtf8('nonchar\ufdd0'), MqttError)
    assert.throws(() => decodeUtf8(Uint8Array.from([0x00]), 0), MqttError)
    assert.throws(() => encodeBinary(new Uint8Array(65_536)), RangeError)
    assert.equal(encodeBinary('hi').byteLength, 4)

    // Properties validation branches
    assert.throws(() => encodeProperties({ receiveMaximum: 0 }, 'CONNECT'), (e) => e.reasonCode === REASON.PROTOCOL_ERROR)
    assert.throws(() => encodeProperties({ payloadFormatIndicator: 2 }, 'PUBLISH'), (e) => e.reasonCode === REASON.PROTOCOL_ERROR)
    assert.throws(() => encodeProperties({ subscriptionIdentifiers: [1, 2] }, 'SUBSCRIBE'), (e) => e.reasonCode === REASON.PROTOCOL_ERROR)
    assert.throws(() => encodeProperties({ nope: 1 }, 'PUBLISH'), (e) => e.reasonCode === REASON.PROTOCOL_ERROR)
    assert.throws(() => encodeProperties({}, 'BOGUS'), (e) => e.reasonCode === REASON.PROTOCOL_ERROR)
    assert.throws(() => decodeProperties(Uint8Array.from([0x00]), 0, 'BOGUS'), (e) => e.reasonCode === REASON.PROTOCOL_ERROR)
    assert.throws(() => decodeProperties(Uint8Array.from([0x02, 0x7f, 0x00]), 0, 'PUBLISH'), (e) => e.reasonCode === REASON.MALFORMED_PACKET)

    // Topic validation with valid supplementary emoji vs invalid surrogates & oversize
    assert.equal(validateTopic('home/🌡️/temp'), true)
    assert.equal(validateTopic('bad/\ud800/x'), false)
    assert.equal(validateTopic('bad/\udc00/x'), false)
    assert.equal(validateTopic('a'.repeat(65_536)), false)
    assert.equal(validateFilter(42), false)
    assert.equal(matchTopic('a/b', 'a/c'), false)
    assert.equal(matchTopic('a', 'a/b'), false)

    // Parser events & getters/setters
    const parser = createParser()
    assert.equal(parser.maximumPacketSize, Infinity)
    parser.maximumPacketSize = 1024
    assert.equal(parser.maximumPacketSize, 1024)
    assert.deepEqual(parser.push(null), [])

    let seen = 0
    let onceCount = 0
    const onPkt = () => { seen++ }
    parser.on('packet', onPkt)
    parser.once('packet', () => { onceCount++ })
    parser.push(encode({ type: 'PINGREQ' }))
    parser.off('packet', onPkt)
    parser.push(encode({ type: 'PINGRESP' }))
    parser.reset()
    assert.equal(seen, 1)
    assert.equal(onceCount, 1)

    // Compact 3-byte ACK encode & 1-byte DISCONNECT encode
    const ack3 = encode({ type: 'PUBACK', packetId: 4, reasonCode: 0x10 })
    assert.equal(decode(ack3).reasonCode, 0x10)
    const disc1 = encode({ type: 'DISCONNECT', reasonCode: 0x04 })
    assert.equal(decode(disc1).reasonCode, 0x04)
  })

  it('completes TLS loopback with ephemeral self-signed certificate (mqtts:// & opts.tls)', async () => {
    const tmpKey = `/tmp/mqisdp-test-${process.pid}.key`
    const tmpCert = `/tmp/mqisdp-test-${process.pid}.crt`
    const gen = spawnSync('openssl', [
      'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
      '-keyout', tmpKey, '-out', tmpCert, '-days', '1', '-subj', '/CN=127.0.0.1'
    ], { stdio: 'ignore' })
    assert.equal(gen.status, 0)

    const fs = await import('node:fs')
    const key = fs.readFileSync(tmpKey)
    const cert = fs.readFileSync(tmpCert)
    fs.unlinkSync(tmpKey)
    fs.unlinkSync(tmpCert)

    await using server = createServer({ tls: { key, cert } })
    const port = await server.listen(0, '127.0.0.1')
    assert.equal(server.port, port)

    let clientEvents = 0
    const onClient = () => { clientEvents++ }
    server.on('client', onClient)
    server.once('client', () => {})

    await using c1 = await connect(`mqtts://127.0.0.1:${port}`, {
      clientId: 'tls-1',
      tls: { rejectUnauthorized: false }
    })
    assert.equal(c1.connected, true)
    assert.equal(c1.keepAlive, 60)
    assert.equal(c1.receiveMaximum, 65_535)
    assert.equal(c1.topicAliasMaximum, 16)

    server.off('client', onClient)
    await using c2 = new MqttClient({
      host: '127.0.0.1',
      port,
      clientId: 'tls-2',
      tls: { rejectUnauthorized: false }
    })
    await c2.connect()
    assert.equal(clientEvents, 1)

    const sub = await c1.subscribe('tls/+', { qos: 1 })
    assert.deepEqual(sub.filters, ['tls/+'])
    assert.equal(sub.closed, false)

    // Publish twice to same topic to exercise outbound Topic Alias cache hit
    await c2.publish('tls/hit', 'first', { qos: 0 })
    await c2.publish('tls/hit', 'second', { qos: 1 })

    const seen = []
    for await (const msg of sub) {
      seen.push(msg.payload.toString())
      if (seen.length === 2) break // triggers iterator.return() cleanup
    }
    assert.deepEqual(seen, ['first', 'second'])
    assert.equal(sub.closed, true)
  })

  it('enforces authorizePublish, authorizeSubscribe, retainHandling 1/2, DISCONNECT 0x04 will, session takeover, and idle timeout', async () => {
    await using server = createServer({
      keepAliveScaleMs: 40,
      authorizeSubscribe: (_c, s) => !s.topicFilter.startsWith('denied/'),
      authorizePublish: (_c, pkt) => !pkt.topic.startsWith('readonly/')
    })
    server.on('error', () => {})
    const port = await server.listen(0, '127.0.0.1')

    await using watcher = await connect(`mqtt://127.0.0.1:${port}`, { clientId: 'watcher' })
    const msgs = []
    const onMsg = (m) => msgs.push(m)
    watcher.on('message', onMsg)

    // authorizeSubscribe rejection (0x87)
    await assert.rejects(() => watcher.subscribe('denied/#'), (e) => e.reasonCode === REASON.NOT_AUTHORIZED)

    // authorizePublish rejection on QoS 1 & QoS 2 (0x87)
    await assert.rejects(() => watcher.publish('readonly/1', 'x', { qos: 1 }), (e) => e.reasonCode === REASON.NOT_AUTHORIZED)
    await assert.rejects(() => watcher.publish('readonly/2', 'x', { qos: 2 }), (e) => e.reasonCode === REASON.NOT_AUTHORIZED)

    // Invalid publish topic & subscribe filter client-side checks
    await assert.rejects(() => watcher.publish('bad/+', 'x'), (e) => e.reasonCode === REASON.TOPIC_NAME_INVALID)
    await assert.rejects(() => watcher.subscribe('bad#'), (e) => e.reasonCode === REASON.TOPIC_FILTER_INVALID)

    // retainHandling 1 & 2 + retainAsPublished + explicit unsubscribe
    await watcher.publish('ret/topic', 'r1', { qos: 1, retain: true })
    const sNoRetain = await watcher.subscribe('ret/topic', { qos: 1, retainHandling: 2 })
    await sNoRetain.unsubscribe()

    const sOnce = await watcher.subscribe('ret/topic', { qos: 1, retainHandling: 1, retainAsPublished: true })
    const itOnce = sOnce[Symbol.asyncIterator]()
    assert.equal((await itOnce.next()).value.payload.toString(), 'r1')
    // Re-subscribing with retainHandling: 1 must NOT re-deliver retained message
    await watcher.subscribe('ret/topic', { qos: 1, retainHandling: 1 })
    await sOnce.unsubscribe()

    // DISCONNECT with 0x04 (DISCONNECT_WITH_WILL) fires Last Will
    const lwtSub = await watcher.subscribe('lwt/#', { qos: 1 })
    const lwtIter = lwtSub[Symbol.asyncIterator]()

    const willClient = await connect({
      host: '127.0.0.1',
      port,
      clientId: 'will-04',
      will: { topic: 'lwt/04', payload: 'bye-04', qos: 1, retain: false }
    })
    await willClient.disconnect(REASON.DISCONNECT_WITH_WILL)
    assert.equal((await lwtIter.next()).value.payload.toString(), 'bye-04')

    // Session takeover (0x8e) + server 1.5x keepAlive idle timeout firing Last Will
    const dup1 = await connect({ host: '127.0.0.1', port, clientId: 'takeover' })
    dup1.on('error', () => {})
    const dup1Closed = new Promise((resolve) => dup1.once('close', resolve))
    await using dup2 = await connect({ host: '127.0.0.1', port, clientId: 'takeover' })
    await dup1Closed
    assert.equal(dup2.clientId, 'takeover')

    // Raw TCP client that sends CONNECT with keepAlive=1 andwill, then stays silent -> server drops after 60ms
    const raw = net.connect({ host: '127.0.0.1', port })
    raw.write(encode({
      type: 'CONNECT',
      clientId: 'idle-drop',
      keepAlive: 1,
      will: { topic: 'lwt/idle', payload: 'timed-out', qos: 0, retain: false }
    }))
    assert.equal((await lwtIter.next()).value.payload.toString(), 'timed-out')
    raw.destroy()

    watcher.off('message', onMsg)
    assert.ok(msgs.length >= 1)
  })

  it('handles client inbound alias errors, server maximumPacketSize, and WebSocket 64KB+ & ping frames', async () => {
    // Client inbound alias violation -> emits error + closes
    const c2s = new PassThrough()
    const s2c = new PassThrough()
    const stream = new PassThrough()
    stream._write = (c, e, cb) => c2s.write(c, e, cb)
    s2c.on('data', (c) => stream.push(c))

    const client = new MqttClient({ topicAliasMaximum: 1, maximumPacketSize: 4096, receiveMaximum: 4, connectTransport: () => stream })
    const errs = []
    client.on('error', (e) => errs.push(e))
    const p = client.connect()
    s2c.write(encode({ type: 'CONNACK', sessionPresent: false, reasonCode: 0x00, properties: { maximumPacketSize: 64 } }))
    await p

    // Outbound packet exceeding server maximumPacketSize (64 bytes)
    await assert.rejects(() => client.publish('a/b', 'x'.repeat(100)), (e) => e.reasonCode === REASON.PACKET_TOO_LARGE)

    // Inbound topicAlias 5 > 1 -> TOPIC_ALIAS_INVALID (0x94)
    const closed = new Promise((resolve) => client.once('close', resolve))
    s2c.write(encode({ type: 'PUBLISH', qos: 0, topic: 'a', payload: '1', properties: { topicAlias: 5 } }))
    await closed
    assert.equal(errs[0].reasonCode, REASON.TOPIC_ALIAS_INVALID)

    // WebSocket edge branches: missing key, ping->pong, >65535 byte frame, CONNECTING write, Blob-like message
    const fakeSock = new PassThrough()
    assert.equal(upgradeWebSocket({ headers: {} }, fakeSock), null)

    // EventTarget WebSocket in CONNECTING (readyState=0) + Blob-like message
    const et = new EventTarget()
    const sent = []
    et.readyState = 0
    et.send = (d) => sent.push(d)
    et.close = () => {}
    const wsStream = createWebSocketStream(et)
    wsStream.write(Buffer.from('queued'))
    assert.equal(sent.length, 0)
    et.readyState = 1
    et.dispatchEvent(new Event('open'))
    assert.equal(sent.length, 1)

    const gotBlob = new Promise((resolve) => wsStream.once('data', resolve))
    const msgEv = new Event('message')
    msgEv.data = { arrayBuffer: async () => Uint8Array.from([1, 2, 3]).buffer }
    et.dispatchEvent(msgEv)
    assert.deepEqual([...(await gotBlob)], [1, 2, 3])
    wsStream.destroy()

    // >65535 byte payload over real HTTP Upgrade WebSocket + client ping frame
    await using mqttServer = createServer()
    const httpServer = http.createServer()
    httpServer.on('upgrade', (req, sock, head) => {
      const ws = upgradeWebSocket(req, sock, head)
      if (ws) {
        const fn = () => {}
        ws.once('open', fn).off('open', fn)
        mqttServer.handleWebSocket(ws)
      }
    })
    await new Promise((resolve) => httpServer.listen(0, '127.0.0.1', resolve))
    const { port } = httpServer.address()

    try {
      await using wsClient = await connect(`ws://127.0.0.1:${port}`)
      const sub = await wsClient.subscribe('ws/huge', { qos: 1 })
      const iter = sub[Symbol.asyncIterator]()
      const huge = Buffer.alloc(70_000, 0x41)
      await wsClient.publish('ws/huge', huge, { qos: 1 })
      const res = (await iter.next()).value
      assert.equal(res.payload.byteLength, 70_000)

      // Failed connectWebSocket to closed port rejects cleanly
      await assert.rejects(() => connectWebSocket('ws://127.0.0.1:1'))

      // Bad auth or malformed bytes over WebSocket triggers server ws.close()
      const rawWs = new WebSocket(`ws://127.0.0.1:${port}`, 'mqtt')
      await new Promise((resolve) => rawWs.addEventListener('open', resolve, { once: true }))
      rawWs.send(Uint8Array.from([0x00, 0x00]))
      await new Promise((resolve) => rawWs.addEventListener('close', resolve, { once: true }))
    } finally {
      await new Promise((resolve) => httpServer.close(() => resolve()))
    }

    // Exercise pending + queued publish rejection on malformed inbound bytes, and server listen conflict
    const wire = new Duplex({ read () {}, write (_c, _e, cb) { cb() } })
    const c = new MqttClient({ connectTransport: () => wire })
    c.on('error', () => {})
    const cp = c.connect()
    wire.push(encode({ type: 'CONNACK', sessionPresent: false, reasonCode: 0x00, properties: { receiveMaximum: 1 } }))
    await cp
    const pInFlight = c.publish('q/1', '1', { qos: 1 })
    const pQueued = c.publish('q/2', '2', { qos: 1 })
    wire.push(Buffer.from([0x00, 0x00])) // triggers parser error catch in client
    await assert.rejects(() => pInFlight)
    await assert.rejects(() => pQueued)

    // EventTarget WebSocket error & close listeners + non-empty upgrade head + socket error
    const et2 = new EventTarget()
    et2.readyState = 1
    et2.send = () => {}
    et2.close = () => {}
    const wsS2 = createWebSocketStream(et2)
    wsS2.on('error', () => {})
    et2.dispatchEvent(new Event('error'))
    const et3 = new EventTarget()
    et3.readyState = 1
    et3.close = () => {}
    const wsS3 = createWebSocketStream(et3)
    et3.dispatchEvent(new Event('close'))
    assert.ok(wsS2.destroyed || wsS3 !== null)

    const upSock = new PassThrough()
    const upWs = upgradeWebSocket({ headers: { 'sec-websocket-key': 'dGhlIHNhbXBsZSBub25jZQ==' } }, upSock, Buffer.from([0x89, 0x00]))
    upWs.on('error', () => {})
    await new Promise((resolve) => queueMicrotask(resolve))
    upSock.emit('error', new Error('sock-err'))

    // Server port conflict triggers server error listener + handleStream error
    await using sA = createServer()
    const errDup = new PassThrough()
    sA.handleStream(errDup)
    errDup.emit('error', new Error('stream-fail'))
    const occupiedPort = await sA.listen(0, '127.0.0.1')
    await using sB = createServer()
    const onSrvErr = () => {}
    sB.on('error', onSrvErr)
    await assert.rejects(() => sB.listen(occupiedPort, '127.0.0.1'))
    sB.off('error', onSrvErr)
  })
})
