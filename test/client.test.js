import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { PassThrough } from 'node:stream'
import { MqttClient, encode, createParser } from '../index.js'

function createWirePair () {
  const c2s = new PassThrough()
  const s2c = new PassThrough()

  const clientSide = new PassThrough()
  clientSide._write = (chunk, enc, cb) => c2s.write(chunk, enc, cb)
  s2c.on('data', (c) => clientSide.push(c))
  s2c.on('end', () => clientSide.push(null))

  const serverSide = new PassThrough()
  serverSide._write = (chunk, enc, cb) => s2c.write(chunk, enc, cb)
  c2s.on('data', (c) => serverSide.push(c))
  c2s.on('end', () => serverSide.push(null))

  const parser = createParser()
  const queue = []
  let waiter = null
  serverSide.on('data', (chunk) => {
    for (const pkt of parser.push(chunk)) {
      if (waiter) {
        const resolve = waiter
        waiter = null
        resolve(pkt)
      } else {
        queue.push(pkt)
      }
    }
  })

  const nextFromClient = () => queue.length > 0
    ? Promise.resolve(queue.shift())
    : new Promise((resolve) => { waiter = resolve })

  return { clientSide, serverSide, nextFromClient }
}

describe('MqttClient State Machine', () => {
  it('exposes clean public surface without underscore pseudo-private leaks', () => {
    const client = new MqttClient({ connectTransport: () => new PassThrough() })
    const leaked = Object.keys(client).filter((k) => k.startsWith('_'))
    assert.deepEqual(leaked, [])
  })

  it('enforces receiveMaximum backpressure, deduplicates inbound QoS 2, and resolves Topic Aliases', async () => {
    const { clientSide, serverSide, nextFromClient } = createWirePair()

    await using client = new MqttClient({
      clientId: '',
      topicAliasMaximum: 4,
      connectTransport: () => clientSide
    })

    const connecting = client.connect()
    const connectPkt = await nextFromClient()
    assert.equal(connectPkt.type, 'CONNECT')

    serverSide.write(encode({
      type: 'CONNACK',
      sessionPresent: false,
      reasonCode: 0x00,
      properties: {
        assignedClientIdentifier: 'gen-42',
        receiveMaximum: 2,
        topicAliasMaximum: 2,
        serverKeepAlive: 30
      }
    }))
    await connecting
    assert.equal(client.clientId, 'gen-42')

    // Subscribe & verify AsyncIterable
    const subAsking = client.subscribe('solar/+/w', { qos: 2 })
    const subPkt = await nextFromClient()
    serverSide.write(encode({ type: 'SUBACK', packetId: subPkt.packetId, reasonCodes: [0x02] }))
    const sub = await subAsking
    const iter = sub[Symbol.asyncIterator]()

    // Inbound QoS 2 + Topic Alias 1 + duplicate PUBLISH suppression
    serverSide.write(encode({
      type: 'PUBLISH',
      qos: 2,
      packetId: 55,
      topic: 'solar/east/w',
      payload: Buffer.from('1200'),
      properties: { topicAlias: 1 }
    }))
    assert.equal((await nextFromClient()).type, 'PUBREC')

    // Retransmitted PUBLISH (DUP=1) before PUBREL -> must PUBREC again, NOT emit twice
    serverSide.write(encode({
      type: 'PUBLISH',
      qos: 2,
      dup: true,
      packetId: 55,
      topic: 'solar/east/w',
      payload: Buffer.from('1200')
    }))
    assert.equal((await nextFromClient()).type, 'PUBREC')

    serverSide.write(Buffer.from([0x62, 0x02, 0x00, 55])) // compact PUBREL
    assert.equal((await nextFromClient()).type, 'PUBCOMP')

    // Second message uses empty topic '' + topicAlias: 1
    serverSide.write(encode({
      type: 'PUBLISH',
      qos: 0,
      topic: '',
      payload: Buffer.from('1250'),
      properties: { topicAlias: 1 }
    }))

    const m1 = await iter.next()
    const m2 = await iter.next()
    assert.equal(m1.value.topic, 'solar/east/w')
    assert.equal(m1.value.payload.toString(), '1200')
    assert.equal(m2.value.topic, 'solar/east/w')
    assert.equal(m2.value.payload.toString(), '1250')

    // Outbound receiveMaximum=2 gate
    const p1 = client.publish('x/1', '1', { qos: 1 })
    const p2 = client.publish('x/2', '2', { qos: 1 })
    const p3 = client.publish('x/3', '3', { qos: 1 })

    const out1 = await nextFromClient()
    const out2 = await nextFromClient()
    assert.equal(out1.type, 'PUBLISH')
    assert.equal(out2.type, 'PUBLISH')

    // Release 1 slot -> p3 immediately transmits
    serverSide.write(encode({ type: 'PUBACK', packetId: out1.packetId, reasonCode: 0x00 }))
    await p1
    const out3 = await nextFromClient()
    assert.equal(out3.topic, 'x/3')

    serverSide.write(encode({ type: 'PUBACK', packetId: out2.packetId, reasonCode: 0x00 }))
    serverSide.write(encode({ type: 'PUBACK', packetId: out3.packetId, reasonCode: 0x00 }))
    await Promise.all([p2, p3])
  })

  it('sends PINGREQ within keepAlive window and errors if PINGRESP times out', async () => {
    const { clientSide, serverSide, nextFromClient } = createWirePair()

    const client = new MqttClient({
      clientId: 'ping-test',
      keepAlive: 1,
      pingTimeoutMs: 80,
      keepAliveScaleMs: 60, // test hook: 1 keepAlive unit = 60ms instead of 1000ms
      connectTransport: () => clientSide
    })

    const c = client.connect()
    await nextFromClient()
    serverSide.write(encode({ type: 'CONNACK', sessionPresent: false, reasonCode: 0x00 }))
    await c

    const ping = await nextFromClient()
    assert.equal(ping.type, 'PINGREQ')
    serverSide.write(encode({ type: 'PINGRESP' }))

    // Second ping: do NOT reply -> client must emit close/error on timeout
    const ping2 = await nextFromClient()
    assert.equal(ping2.type, 'PINGREQ')

    await new Promise((resolve) => client.once('close', resolve))
  })
})
