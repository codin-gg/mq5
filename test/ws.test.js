import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import http from 'node:http'
import { EventEmitter } from 'node:events'
import { createServer, connect, createWebSocketStream, MqttClient } from '../index.js'

function createMockWsPair () {
  const a = new EventEmitter()
  const b = new EventEmitter()
  a.readyState = 1
  b.readyState = 1
  a.send = (data, cb) => { queueMicrotask(() => b.emit('message', Buffer.from(data))); cb?.() }
  b.send = (data, cb) => { queueMicrotask(() => a.emit('message', Buffer.from(data))); cb?.() }
  a.close = () => { if (a.readyState === 3) return; a.readyState = 3; b.readyState = 3; queueMicrotask(() => { a.emit('close'); b.emit('close') }) }
  b.close = () => a.close()
  return [a, b]
}

describe('MQTT 5.0 over WebSocket (handleWebSocket & ws:// URL)', () => {
  it('routes MQTT 5.0 packets over EventEmitter WebSocket via server.handleWebSocket(ws)', async () => {
    await using server = createServer()
    const [clientWs, serverWs] = createMockWsPair()
    server.handleWebSocket(serverWs)

    await using client = new MqttClient({
      clientId: 'ws-mock',
      connectTransport: () => createWebSocketStream(clientWs)
    })
    await client.connect()

    await using sub = await client.subscribe('ws/mock/+', { qos: 1 })
    const iter = sub[Symbol.asyncIterator]()
    await client.publish('ws/mock/ping', 'pong', { qos: 1 })

    const msg = (await iter.next()).value
    assert.equal(msg.topic, 'ws/mock/ping')
    assert.equal(msg.payload.toString(), 'pong')
  })

  it('negotiates OASIS mqtt subprotocol with native WebSocket over HTTP Upgrade (ws://)', async () => {
    await using mqttServer = createServer()
    const httpServer = http.createServer()
    httpServer.on('upgrade', (req, socket, head) => {
      mqttServer.handleUpgrade(req, socket, head)
    })

    await new Promise((resolve) => httpServer.listen(0, '127.0.0.1', resolve))
    const { port } = httpServer.address()

    try {
      await using pub = await connect(`ws://127.0.0.1:${port}`, { clientId: 'ws-pub', topicAliasMaximum: 4 })
      await using subClient = await connect(`ws://127.0.0.1:${port}`, { clientId: 'ws-sub' })

      const sub = await subClient.subscribe('ws/native/#', { qos: 2 })
      const iter = sub[Symbol.asyncIterator]()

      const largePayload = Buffer.alloc(20_000, 0x6d)
      await pub.publish('ws/native/large', largePayload, {
        qos: 2,
        properties: { userProperties: [['transport', 'websocket']] }
      })

      const received = (await iter.next()).value
      assert.equal(received.topic, 'ws/native/large')
      assert.equal(received.payload.byteLength, 20_000)
      assert.deepEqual(received.properties.userProperties, [['transport', 'websocket']])
    } finally {
      await new Promise((resolve) => httpServer.close(() => resolve()))
    }
  })
})
