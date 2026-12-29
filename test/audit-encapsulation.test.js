import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import fs from 'node:fs'
import http from 'node:http'
import { PassThrough } from 'node:stream'
import {
  MqttError, MqttParser, MqttClient, Subscription, MqttServer,
  createServer, connect, encode, decode, createParser
} from '../index.js'

describe('Phase 4 Audit: Encapsulation, Packaging & README Smoke Test', () => {
  it('exposes zero _underscore own properties on any public class instance', () => {
    const instances = [
      new MqttError('e', 0x81),
      new MqttParser(),
      new MqttClient({ connectTransport: () => new PassThrough() }),
      new Subscription(['a'], () => () => {}, async () => {}),
      new MqttServer()
    ]
    for (const inst of instances) {
      const leaked = Object.getOwnPropertyNames(inst).filter((k) => k.startsWith('_'))
      assert.deepEqual(leaked, [], `${inst.constructor.name} leaked underscore properties: ${leaked}`)
    }
  })

  it('declares clean npm packaging metadata with zero runtime dependencies', () => {
    const pkg = JSON.parse(fs.readFileSync(new URL('../package.json', import.meta.url), 'utf8'))
    assert.deepEqual(pkg.dependencies, {})
    assert.equal(pkg.type, 'module')
    assert.equal(pkg.license, 'MIT')
    assert.deepEqual(pkg.files, ['index.js', 'lib/'])
    assert.deepEqual(pkg.exports, { '.': './index.js' })
    assert.equal(pkg.engines.node, '>=24')
  })

  it('executes README.md quick-start TCP, WebSocket, and codec examples end-to-end', async () => {
    // TCP example
    await using server = createServer({
      authenticate: (_info, username, password) =>
        username === 'sensor' && Buffer.from(password ?? '').toString() === 'secret'
    })
    const port = await server.listen(0, '127.0.0.1')

    await using client = await connect(`mqtt://127.0.0.1:${port}`, {
      clientId: '',
      username: 'sensor',
      password: 'secret',
      topicAliasMaximum: 8
    })

    await using sub = await client.subscribe('telemetry/+/watts', {
      qos: 2,
      subscriptionIdentifier: 7
    })

    await client.publish('telemetry/east/watts', '1420', {
      qos: 2,
      retain: true,
      properties: { userProperties: [['unit', 'W']] }
    })

    let count = 0
    for await (const msg of sub) {
      assert.equal(msg.topic, 'telemetry/east/watts')
      assert.equal(msg.payload.toString(), '1420')
      assert.deepEqual(msg.properties.userProperties, [['unit', 'W']])
      if (++count === 1) break
    }
    assert.equal(count, 1)

    // WebSocket example
    await using broker = createServer()
    const httpServer = http.createServer()
    httpServer.on('upgrade', (req, socket, head) => broker.handleUpgrade(req, socket, head))
    await new Promise((resolve) => httpServer.listen(0, '127.0.0.1', resolve))
    try {
      const wsPort = httpServer.address().port
      await using wsClient = await connect(`ws://127.0.0.1:${wsPort}`, { clientId: 'browser-peer' })
      await wsClient.publish('ui/events', JSON.stringify({ ok: true }), { qos: 1 })
    } finally {
      await new Promise((resolve) => httpServer.close(() => resolve()))
    }

    // Codec example
    const wire = encode({
      type: 'PUBLISH',
      qos: 1,
      packetId: 42,
      topic: 'sensors/temp',
      payload: '22.4',
      properties: { contentType: 'text/plain' }
    })
    const pkt = decode(wire)
    assert.equal(pkt.topic, 'sensors/temp')

    const parser = createParser({ maximumPacketSize: 65_536 })
    const frames = parser.push(wire)
    assert.equal(frames.length, 1)
    assert.equal(frames[0].type, 'PUBLISH')
  })
})
