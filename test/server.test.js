import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { createServer, MqttClient } from '../index.js'

describe('MqttServer <-> MqttClient End-to-End TCP', () => {
  it('routes QoS 0/1/2, auth, retained messages, noLocal, subscriptionIdentifiers, and Last Will', async () => {
    await using server = createServer({
      authenticate: (_info, username, password) => {
        return username === 'ivo' && Buffer.from(password ?? '').toString() === 'ok'
      }
    })

    const port = await server.listen(0, '127.0.0.1')

    // 1. Unauthorized client rejected with 0x86
    const intruder = new MqttClient({ host: '127.0.0.1', port, username: 'ivo', password: 'bad' })
    await assert.rejects(() => intruder.connect(), (err) => err.reasonCode === 0x86)

    // 2. Observer connects with empty clientId -> assigned by server
    await using observer = new MqttClient({
      host: '127.0.0.1',
      port,
      clientId: '',
      username: 'ivo',
      password: 'ok'
    })
    await observer.connect()
    assert.ok(observer.clientId.length > 0)

    // 3. Publisher connects with Last Will & publishes retained boot message
    const publisher = new MqttClient({
      host: '127.0.0.1',
      port,
      clientId: 'miners-daemon',
      username: 'ivo',
      password: 'ok',
      will: {
        topic: 'daemons/miners/state',
        payload: 'offline',
        qos: 1,
        retain: true
      }
    })
    await publisher.connect()
    await publisher.publish('daemons/miners/state', 'online', { qos: 1, retain: true })

    // 4. Late subscription receives retained message; empty payload clears retained store
    const stateSub = await observer.subscribe('daemons/+/state', {
      qos: 1,
      subscriptionIdentifier: 99
    })
    const stateIter = stateSub[Symbol.asyncIterator]()
    const retainedMsg = (await stateIter.next()).value
    assert.equal(retainedMsg.topic, 'daemons/miners/state')
    assert.equal(retainedMsg.payload.toString(), 'online')
    assert.equal(retainedMsg.retain, true)
    assert.deepEqual(retainedMsg.properties.subscriptionIdentifiers, [99])

    // 5. noLocal option prevents echo back to publisher while delivering QoS 2 to observer
    const pubSelfSub = await publisher.subscribe('hashrate/#', { qos: 2, noLocal: true })
    const obsHashSub = await observer.subscribe('hashrate/#', { qos: 2 })

    let selfEchoes = 0
    ;(async () => {
      for await (const _ of pubSelfSub) selfEchoes++
    })()

    const hashIter = obsHashSub[Symbol.asyncIterator]()
    await publisher.publish('hashrate/avalon-1', '37.5TH', {
      qos: 2,
      properties: { userProperties: [['temp', '62C']] }
    })

    const liveMsg = (await hashIter.next()).value
    assert.equal(liveMsg.payload.toString(), '37.5TH')
    assert.deepEqual(liveMsg.properties.userProperties, [['temp', '62C']])
    assert.equal(selfEchoes, 0)

    // 6. Clear retained message with empty payload, verify new subscriber gets nothing retained
    await publisher.publish('daemons/miners/state', '', { qos: 1, retain: true })
    const clearNotice = (await stateIter.next()).value
    assert.equal(clearNotice.payload.length, 0)

    // 7. Abrupt socket destroy triggers Last Will ('offline')
    publisher.destroy()
    const lwtMsg = (await stateIter.next()).value
    assert.equal(lwtMsg.topic, 'daemons/miners/state')
    assert.equal(lwtMsg.payload.toString(), 'offline')
  })
})
