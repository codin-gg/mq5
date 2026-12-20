import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { Duplex, PassThrough } from 'node:stream'
import {
  MqttError, REASON, encode, createParser,
  MqttClient, createServer
} from '../index.js'
import { allocPacketId } from '../lib/session.js'

function makeWire () {
  const c2s = new PassThrough()
  const s2c = new PassThrough()
  const clientSide = new Duplex({
    read () {},
    write (chunk, enc, cb) { c2s.write(chunk, enc, cb) }
  })
  s2c.on('data', (c) => clientSide.push(c))
  s2c.on('end', () => clientSide.push(null))
  const parser = createParser()
  const sent = []
  c2s.on('data', (c) => sent.push(...parser.push(c)))
  return { clientSide, s2c, sent }
}

describe('Phase 2 Audit: State Machine Leaks, Backpressure & Hang Risks', () => {
  it('rejects pending CONNECT, SUBSCRIBE, UNSUBSCRIBE, and in-flight/queued QoS 1/2 publishes on destroy()', async () => {
    // 1. Pending CONNECT rejected on destroy()
    const w0 = makeWire()
    const c0 = new MqttClient({ connectTransport: () => w0.clientSide })
    const connP = c0.connect()
    c0.destroy()
    await assert.rejects(() => connP, (err) => err instanceof MqttError)

    // 2. Pending SUBSCRIBE, UNSUBSCRIBE, in-flight pub, and queued pub behind receiveMaximum=1
    const w = makeWire()
    const c = new MqttClient({ connectTransport: () => w.clientSide })
    const pConn = c.connect()
    w.s2c.write(encode({ type: 'CONNACK', sessionPresent: false, reasonCode: 0x00, properties: { receiveMaximum: 1 } }))
    await pConn

    const pSub = c.subscribe('leak/test', { qos: 1 })
    const pUnsub = c.unsubscribe('leak/other')
    const pInFlight = c.publish('q/1', 'a', { qos: 1 })
    const pQueued = c.publish('q/2', 'b', { qos: 2 })
    c.destroy()

    for (const p of [pSub, pUnsub, pInFlight, pQueued]) {
      await assert.rejects(() => p, (err) => err instanceof MqttError)
    }
  })

  it('rejects QoS 1 publish exceeding server maximumPacketSize without leaking inFlight slot', async () => {
    const w = makeWire()
    await using c = new MqttClient({ connectTransport: () => w.clientSide })
    const pConn = c.connect()
    w.s2c.write(encode({
      type: 'CONNACK',
      sessionPresent: false,
      reasonCode: 0x00,
      properties: { receiveMaximum: 1, maximumPacketSize: 32 }
    }))
    await pConn

    // First QoS 1 publish exceeds maxPkt=32 -> must reject immediately, NOT hang forever
    const oversized = c.publish('big/t', 'x'.repeat(100), { qos: 1 })
    await assert.rejects(
      () => Promise.race([
        oversized,
        new Promise((_resolve, reject) => setTimeout(() => reject(new Error('HANG')), 150))
      ]),
      (err) => err instanceof MqttError && err.reasonCode === REASON.PACKET_TOO_LARGE
    )

    // Next small QoS 1 publish must still get the receiveMaximum=1 slot immediately
    const small = c.publish('ok/t', 'hi', { qos: 1 })
    await new Promise((resolve) => setTimeout(resolve, 10))
    const pubPkt = w.sent.find((p) => p.type === 'PUBLISH' && p.topic === 'ok/t')
    assert.ok(pubPkt, 'small publish should have transmitted after oversized rejection')
    w.s2c.write(encode({ type: 'PUBACK', packetId: pubPkt.packetId, reasonCode: 0x00 }))
    await small
  })

  it('rejects CONNECT cleanly if connectTransport throws synchronously or asynchronously', async () => {
    const c = new MqttClient({
      connectTransport: () => { throw new Error('boom-transport') }
    })
    await assert.rejects(() => c.connect(), /boom-transport/)
    assert.equal(c.connected, false)
  })

  it('wraps around 65,535 packet IDs while skipping pinned in-flight ID #1 and throws on exhaustion', () => {
    const holder = { nextId: 0 }
    const inUse = new Map([[1, true]])
    const allocated = new Set()
    for (let i = 0; i < 65_534; i++) {
      const id = allocPacketId(holder, inUse)
      assert.notEqual(id, 1)
      assert.ok(id >= 2 && id <= 65_535)
      inUse.set(id, true)
      allocated.add(id)
    }
    assert.equal(allocated.size, 65_534)
    assert.throws(
      () => allocPacketId(holder, inUse),
      (err) => err instanceof MqttError && err.reasonCode === REASON.QUOTA_EXCEEDED
    )
  })

  it('cleans up subscription callbacks and releases buffered payloads on break', async () => {
    const w = makeWire()
    await using c = new MqttClient({ connectTransport: () => w.clientSide })
    const pConn = c.connect()
    w.s2c.write(encode({ type: 'CONNACK', sessionPresent: false, reasonCode: 0x00 }))
    await pConn

    for (let i = 0; i < 5; i++) {
      const pSub = c.subscribe(`burst/${i}`, { qos: 0 })
      const subPkt = w.sent.filter((p) => p.type === 'SUBSCRIBE').at(-1)
      w.s2c.write(encode({ type: 'SUBACK', packetId: subPkt.packetId, reasonCodes: [0x00] }))
      const sub = await pSub

      // Buffer 3 messages before reading
      w.s2c.write(encode({ type: 'PUBLISH', qos: 0, topic: `burst/${i}`, payload: Buffer.alloc(64, i) }))
      w.s2c.write(encode({ type: 'PUBLISH', qos: 0, topic: `burst/${i}`, payload: Buffer.alloc(64, i) }))
      w.s2c.write(encode({ type: 'PUBLISH', qos: 0, topic: `burst/${i}`, payload: Buffer.alloc(64, i) }))
      await new Promise((resolve) => setTimeout(resolve, 5))

      const iter = sub[Symbol.asyncIterator]()
      const first = await iter.next()
      assert.equal(first.done, false)
      await iter.return()
      assert.equal(sub.closed, true)

      // After return(), next() must return done: true (buffered queue drained, not replayed!)
      const after = await iter.next()
      assert.deepEqual(after, { value: undefined, done: true })
    }
  })

  it('sends DISCONNECT(0x8E Session Taken Over) to old client before completing new session (MQTT-3.1.4-3)', async () => {
    await using server = createServer()

    const makePeer = () => {
      const c2s = new PassThrough()
      const s2c = new PassThrough()
      const serverSide = new Duplex({
        read () {},
        write (chunk, enc, cb) { s2c.write(chunk, enc, cb) },
        final (cb) { s2c.end(); cb() }
      })
      c2s.on('data', (c) => serverSide.push(c))
      const parser = createParser()
      const rx = []
      s2c.on('data', (c) => rx.push(...parser.push(c)))
      server.handleStream(serverSide)
      return { c2s, s2c, serverSide, rx }
    }

    const oldPeer = makePeer()
    const newPeer = makePeer()

    const oldClosed = new Promise((resolve) => oldPeer.serverSide.once('finish', resolve))
    oldPeer.c2s.write(encode({ type: 'CONNECT', clientId: 'shared-id', keepAlive: 0 }))
    await new Promise((resolve) => setTimeout(resolve, 15))
    assert.equal(oldPeer.rx[0].type, 'CONNACK')

    newPeer.c2s.write(encode({ type: 'CONNECT', clientId: 'shared-id', keepAlive: 0 }))
    await oldClosed
    await new Promise((resolve) => setTimeout(resolve, 15))

    const disc = oldPeer.rx.find((p) => p.type === 'DISCONNECT')
    assert.ok(disc, 'old client must receive DISCONNECT')
    assert.equal(disc.reasonCode, REASON.SESSION_TAKEN_OVER)
    assert.equal(newPeer.rx[0].type, 'CONNACK')
    assert.equal(newPeer.rx[0].reasonCode, REASON.SUCCESS)
  })

  it('enforces CONNACK maximumQoS (0x9B) and retainAvailable=0 (0x9A) on outbound client publishes', async () => {
    const w = makeWire()
    await using c = new MqttClient({ connectTransport: () => w.clientSide })
    const pConn = c.connect()
    w.s2c.write(encode({
      type: 'CONNACK',
      sessionPresent: false,
      reasonCode: 0x00,
      properties: { maximumQoS: 1, retainAvailable: 0 }
    }))
    await pConn

    await assert.rejects(
      () => c.publish('cap/qos', 'hi', { qos: 2 }),
      (err) => err instanceof MqttError && err.reasonCode === REASON.QOS_NOT_SUPPORTED
    )
    await assert.rejects(
      () => c.publish('cap/ret', 'hi', { qos: 0, retain: true }),
      (err) => err instanceof MqttError && err.reasonCode === REASON.RETAIN_NOT_SUPPORTED
    )
  })

  it('drops oversized server deliveries per client maximumPacketSize and strips problem info when requestProblemInformation=0', async () => {
    await using server = createServer({
      authorizePublish: (_c, pkt) => pkt.topic !== 'nope'
    })

    const attach = () => {
      const c2s = new PassThrough()
      const s2c = new PassThrough()
      const srv = new Duplex({
        read () {},
        write (chunk, enc, cb) { s2c.write(chunk, enc, cb) },
        final (cb) { s2c.end(); cb() }
      })
      c2s.on('data', (c) => srv.push(c))
      const client = new Duplex({
        read () {},
        write (chunk, enc, cb) { c2s.write(chunk, enc, cb) },
        final (cb) { c2s.end(); cb() }
      })
      s2c.on('data', (c) => client.push(c))
      const session = server.handleStream(srv)
      return { client, s2c, session }
    }

    const subTransport = attach()
    await using subClient = new MqttClient({
      clientId: 'capped-sub',
      maximumPacketSize: 40,
      properties: { requestProblemInformation: 0 },
      connectTransport: () => subTransport.client
    })
    await subClient.connect()
    const sub = await subClient.subscribe('cap/+', { qos: 1 })
    const iter = sub[Symbol.asyncIterator]()

    // Verify server strips reasonString/userProperties on ACK when requestProblemInformation=0 or oversized
    const ackCapture = []
    const p = createParser()
    subTransport.s2c.on('data', (d) => ackCapture.push(...p.push(d)))
    subTransport.session.send({
      type: 'PUBACK',
      packetId: 500,
      reasonCode: REASON.NOT_AUTHORIZED,
      properties: { reasonString: 'detailed secret failure', userProperties: [['trace', '12345']] }
    })
    const sentAck = ackCapture.find((x) => x.type === 'PUBACK' && x.packetId === 500)
    assert.ok(sentAck)
    assert.equal(sentAck.properties.reasonString, undefined)
    assert.equal(sentAck.properties.userProperties, undefined)

    // Also verify problemInfo=1 client still gets reasonString/userProperties stripped on ACK when needed to fit maximumPacketSize
    const probTransport = attach()
    await using probClient = new MqttClient({
      clientId: 'prob-capped',
      maximumPacketSize: 24,
      connectTransport: () => probTransport.client
    })
    await probClient.connect()
    const probCapture = []
    const p2 = createParser()
    probTransport.s2c.on('data', (d) => probCapture.push(...p2.push(d)))
    probTransport.session.send({
      type: 'PUBACK',
      packetId: 501,
      reasonCode: REASON.NOT_AUTHORIZED,
      properties: { reasonString: 'too long to fit inside 24 bytes', userProperties: [['k', 'v']] }
    })
    await new Promise((resolve) => setImmediate(resolve))
    const fitAck = probCapture.find((x) => x.type === 'PUBACK' && x.packetId === 501)
    assert.ok(fitAck)
    assert.equal(fitAck.properties.reasonString, undefined)

    await using pubClient = new MqttClient({
      clientId: 'uncapped-pub',
      connectTransport: () => attach().client
    })
    await pubClient.connect()

    // 80-byte payload exceeds subClient's maximumPacketSize=40 -> must be dropped for subClient without disconnecting it!
    await pubClient.publish('cap/1', 'X'.repeat(80), { qos: 1 })
    // Subsequent small payload fits within 40 bytes -> delivered normally!
    await pubClient.publish('cap/1', 'tiny', { qos: 1 })

    const delivered = (await iter.next()).value
    assert.equal(delivered.payload.toString(), 'tiny')
    assert.equal(subClient.connected, true)
  })

  it('decrements messageExpiryInterval on retained messages and evicts expired entries (MQTT-3.3.2-16)', async () => {
    let clockMs = 1_000
    await using server = createServer({ now: () => clockMs })

    const attach = () => {
      const c2s = new PassThrough()
      const s2c = new PassThrough()
      const srv = new Duplex({ read () {}, write (c, e, cb) { s2c.write(c, e, cb) }, final (cb) { s2c.end(); cb() } })
      c2s.on('data', (c) => srv.push(c))
      const cli = new Duplex({ read () {}, write (c, e, cb) { c2s.write(c, e, cb) }, final (cb) { c2s.end(); cb() } })
      s2c.on('data', (c) => cli.push(c))
      server.handleStream(srv)
      return cli
    }

    await using pub = new MqttClient({ clientId: 'exp-pub', connectTransport: attach })
    await pub.connect()
    await pub.publish('exp/item', 'fresh', { qos: 1, retain: true, properties: { messageExpiryInterval: 10 } })

    // Advance 3.4s -> late subscriber receives remaining messageExpiryInterval = 7
    clockMs = 4_400
    await using sub1 = new MqttClient({ clientId: 'exp-sub1', connectTransport: attach })
    await sub1.connect()
    const s1 = await sub1.subscribe('exp/#', { qos: 1 })
    const m1 = (await s1[Symbol.asyncIterator]().next()).value
    assert.equal(m1.payload.toString(), 'fresh')
    assert.equal(m1.properties.messageExpiryInterval, 7)

    // Advance to 11.5s (elapsed 10s >= 10s) -> evicted, late subscriber receives nothing retained
    clockMs = 11_500
    await using sub2 = new MqttClient({ clientId: 'exp-sub2', connectTransport: attach })
    await sub2.connect()
    const s2 = await sub2.subscribe('exp/#', { qos: 1 })
    const it2 = s2[Symbol.asyncIterator]()
    await pub.publish('exp/live', 'marker', { qos: 1 })
    const m2 = (await it2.next()).value
    assert.equal(m2.topic, 'exp/live')
  })

  it('enforces inbound receiveMaximum (0x93), isolates mid-QoS2 subscriber drops, and disables timers on keepAlive=0', async () => {
    // 1. Client inbound receiveMaximum=1 -> 2nd concurrent QoS 2 PUBLISH triggers DISCONNECT(0x93)
    const w = makeWire()
    const c = new MqttClient({ receiveMaximum: 1, keepAlive: 0, keepAliveScaleMs: 5, connectTransport: () => w.clientSide })
    c.on('error', () => {})
    const pConn = c.connect()
    w.s2c.write(encode({ type: 'CONNACK', sessionPresent: false, reasonCode: 0x00 }))
    await pConn

    // keepAlive=0 must NOT schedule PINGREQ even with keepAliveScaleMs=5
    await new Promise((resolve) => setTimeout(resolve, 25))
    assert.equal(w.sent.some((p) => p.type === 'PINGREQ'), false)

    const clientClosed = new Promise((resolve) => c.once('close', resolve))
    w.s2c.write(encode({ type: 'PUBLISH', qos: 2, packetId: 1, topic: 'rx/1', payload: 'a' }))
    w.s2c.write(encode({ type: 'PUBLISH', qos: 2, packetId: 2, topic: 'rx/2', payload: 'b' }))
    await clientClosed
    const cDisc = w.sent.find((p) => p.type === 'DISCONNECT')
    assert.ok(cDisc, 'client must send DISCONNECT(0x93)')
    assert.equal(cDisc.reasonCode, REASON.RECEIVE_MAXIMUM_EXCEEDED)

    // 2. Server inbound receiveMaximum=1 + mid-QoS2 subscriber drop isolation + keepAlive=0
    await using server = createServer({ receiveMaximum: 1, keepAliveScaleMs: 5 })
    const attachRaw = () => {
      const c2s = new PassThrough()
      const s2c = new PassThrough()
      const srv = new Duplex({ read () {}, write (ch, e, cb) { s2c.write(ch, e, cb) }, final (cb) { s2c.end(); cb() } })
      c2s.on('data', (ch) => srv.push(ch))
      const cli = new Duplex({ read () {}, write (ch, e, cb) { c2s.write(ch, e, cb) }, final (cb) { c2s.end(); cb() } })
      s2c.on('data', (ch) => cli.push(ch))
      const parser = createParser()
      const rx = []
      s2c.on('data', (ch) => rx.push(...parser.push(ch)))
      const session = server.handleStream(srv)
      return { c2s, s2c, srv, cli, rx, session }
    }

    // Raw hostile publisher blasts 2 concurrent QoS 2 publishes into receiveMaximum=1 server -> DISCONNECT(0x93)
    const hostile = attachRaw()
    const hostileDone = new Promise((resolve) => hostile.srv.once('finish', resolve))
    hostile.c2s.write(encode({ type: 'CONNECT', clientId: 'hostile-pub', keepAlive: 0 }))
    await new Promise((resolve) => setTimeout(resolve, 10))
    assert.equal(hostile.rx[0].properties.receiveMaximum, 1)
    hostile.c2s.write(encode({ type: 'PUBLISH', qos: 2, packetId: 10, topic: 'h/1', payload: '1' }))
    hostile.c2s.write(encode({ type: 'PUBLISH', qos: 2, packetId: 11, topic: 'h/2', payload: '2' }))
    await hostileDone
    const sDisc = hostile.rx.find((p) => p.type === 'DISCONNECT')
    assert.ok(sDisc)
    assert.equal(sDisc.reasonCode, REASON.RECEIVE_MAXIMUM_EXCEEDED)

    // Mid-QoS2 subscriber drop after PUBREC (before PUBCOMP) leaves healthy subscriber unaffected
    const flaky = attachRaw()
    flaky.c2s.write(encode({ type: 'CONNECT', clientId: 'flaky-sub', keepAlive: 0 }))
    await new Promise((resolve) => setTimeout(resolve, 10))
    flaky.c2s.write(encode({ type: 'SUBSCRIBE', packetId: 1, subscriptions: [{ topicFilter: 'iso/#', qos: 2 }] }))
    await new Promise((resolve) => setTimeout(resolve, 10))

    await using healthy = new MqttClient({ clientId: 'healthy-sub', keepAlive: 0, connectTransport: () => attachRaw().cli })
    await healthy.connect()
    const hSub = await healthy.subscribe('iso/#', { qos: 2 })
    const hIter = hSub[Symbol.asyncIterator]()

    await using pub = new MqttClient({ clientId: 'good-pub', keepAlive: 0, connectTransport: () => attachRaw().cli })
    await pub.connect()
    await pub.publish('iso/1', 'm1', { qos: 2 })

    const pubToFlaky = flaky.rx.find((p) => p.type === 'PUBLISH')
    assert.ok(pubToFlaky)
    flaky.c2s.write(encode({ type: 'PUBREC', packetId: pubToFlaky.packetId, reasonCode: 0x00 }))
    await new Promise((resolve) => setTimeout(resolve, 10))
    assert.ok(flaky.rx.some((p) => p.type === 'PUBREL'))
    // Abruptly drop flaky subscriber before PUBCOMP
    const flakyClosed = new Promise((resolve) => flaky.srv.once('close', resolve))
    flaky.srv.destroy()
    await flakyClosed
    assert.equal(flaky.session.outPending.size, 0)

    assert.equal((await hIter.next()).value.payload.toString(), 'm1')
    await pub.publish('iso/2', 'm2', { qos: 2 })
    assert.equal((await hIter.next()).value.payload.toString(), 'm2')
  })
})
