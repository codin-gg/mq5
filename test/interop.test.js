import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { spawnSync, spawn } from 'node:child_process'
import { createServer, MqttClient } from '../index.js'

const hasMosquittoCli = spawnSync('mosquitto_pub', ['--help'], { stdio: 'ignore' }).status === 0
const hasMosquittoBroker = spawnSync('mosquitto', ['-h'], { stdio: 'ignore' }).status !== null &&
  spawnSync('which', ['mosquitto'], { stdio: 'ignore' }).status === 0

describe('External MQTT 5.0 Reference Interop (Eclipse Mosquitto)', () => {
  it('accepts QoS 2 publish with user-properties from native mosquitto_pub -V mqttv5 into MqttServer', { skip: !hasMosquittoCli }, async () => {
    await using server = createServer()
    const port = await server.listen(0, '127.0.0.1')

    await using obs = new MqttClient({ host: '127.0.0.1', port })
    await obs.connect()
    const sub = await obs.subscribe('interop/#', { qos: 2 })
    const iter = sub[Symbol.asyncIterator]()

    const proc = spawn('mosquitto_pub', [
      '-h', '127.0.0.1',
      '-p', String(port),
      '-V', 'mqttv5',
      '-q', '2',
      '-t', 'interop/c-client',
      '-m', 'hello-from-c',
      '-D', 'publish', 'user-property', 'lang', 'c'
    ])

    const [exitCode] = await new Promise((resolve) => proc.on('close', (code) => resolve([code])))
    assert.equal(exitCode, 0)

    const msg = (await iter.next()).value
    assert.equal(msg.topic, 'interop/c-client')
    assert.equal(msg.payload.toString(), 'hello-from-c')
    assert.deepEqual(msg.properties.userProperties, [['lang', 'c']])
  })

  it('connects MqttClient to native mosquitto broker with MQTT 5.0 QoS 2 & Topic Aliases', { skip: !hasMosquittoBroker }, async () => {
    // Ephemeral port discovery via temporary server or fixed high port
    const port = 18830 + Math.floor(Math.random() * 1000)
    const broker = spawn('mosquitto', ['-p', String(port)])

    await new Promise((resolve) => setTimeout(resolve, 250))

    try {
      await using client = new MqttClient({ host: '127.0.0.1', port, topicAliasMaximum: 4 })
      await client.connect()

      const sub = await client.subscribe('native/test', { qos: 2 })
      const iter = sub[Symbol.asyncIterator]()

      await client.publish('native/test', 'roundtrip-ok', { qos: 2 })
      const msg = (await iter.next()).value
      assert.equal(msg.payload.toString(), 'roundtrip-ok')
    } finally {
      broker.kill('SIGTERM')
    }
  })
})
