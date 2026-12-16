import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { spawnSync, spawn } from 'node:child_process'
import { createServer, MqttClient } from '../index.js'

const hasMosquittoCli = spawnSync('mosquitto_pub', ['--help'], { stdio: 'ignore' }).status !== null
const mosquittoBin = ['mosquitto', '/opt/homebrew/sbin/mosquitto', '/usr/local/sbin/mosquitto', '/usr/sbin/mosquitto']
  .find((bin) => spawnSync(bin, ['-h'], { stdio: 'ignore' }).status !== null)
const hasMosquittoBroker = Boolean(mosquittoBin)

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

  it('delivers retained QoS 2 publish from MqttServer to native mosquitto_sub -V mqttv5', { skip: !hasMosquittoCli }, async () => {
    await using server = createServer()
    const port = await server.listen(0, '127.0.0.1')

    await using pub = new MqttClient({ host: '127.0.0.1', port })
    await pub.connect()
    await pub.publish('interop/node-server', 'hello-from-node', { qos: 2, retain: true })

    const proc = spawn('mosquitto_sub', [
      '-h', '127.0.0.1',
      '-p', String(port),
      '-V', 'mqttv5',
      '-q', '2',
      '-C', '1',
      '-t', 'interop/node-server'
    ])

    let out = ''
    proc.stdout.on('data', (d) => { out += d.toString() })
    const [exitCode] = await new Promise((resolve) => proc.on('close', (code) => resolve([code])))
    assert.equal(exitCode, 0)
    assert.equal(out.trim(), 'hello-from-node')
  })

  it('connects MqttClient to native mosquitto broker with MQTT 5.0 QoS 2 & Topic Aliases', { skip: !hasMosquittoBroker }, async () => {
    // Ephemeral port discovery via temporary server or fixed high port
    const port = 18830 + Math.floor(Math.random() * 1000)
    const broker = spawn(mosquittoBin, ['-p', String(port)])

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
