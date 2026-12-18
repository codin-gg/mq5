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
})
