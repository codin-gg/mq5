import { performance } from 'node:perf_hooks'
import { encode, decode, matchTopic, createServer, connect } from '../index.js'

const samplePkt = {
  type: 'PUBLISH',
  qos: 1,
  packetId: 42,
  topic: 'sensors/rack-3/node-12/temp',
  payload: Buffer.from('{"c":41.2,"fan":3200}'),
  properties: { contentType: 'application/json', userProperties: [['zone', 'eu-west']] }
}

const fmt = (n) => Math.round(n).toLocaleString('en-US')

// 1. encode + decode throughput
const codecIters = 100_000
const t0 = performance.now()
for (let i = 0; i < codecIters; i++) {
  decode(encode(samplePkt))
}
const codecDt = (performance.now() - t0) / 1000
console.log(`encode+decode : ${fmt(codecIters / codecDt)} ops/sec (${(codecDt * 1000).toFixed(1)} ms for ${fmt(codecIters)} iters)`)

// 2. matchTopic throughput (zero-regex, zero-split)
const topicIters = 500_000
const t1 = performance.now()
let hits = 0
for (let i = 0; i < topicIters; i++) {
  if (matchTopic('sensors/+/+/temp', 'sensors/rack-3/node-12/temp')) hits++
}
const topicDt = (performance.now() - t1) / 1000
console.log(`matchTopic    : ${fmt(topicIters / topicDt)} ops/sec (${(topicDt * 1000).toFixed(1)} ms for ${fmt(topicIters)} iters, hits=${hits})`)

// 3. Full TCP loopback MqttClient <-> MqttServer QoS 0 throughput
await using server = createServer()
const port = await server.listen(0, '127.0.0.1')
await using subClient = await connect(`mqtt://127.0.0.1:${port}`, { clientId: 'bench-sub' })
await using pubClient = await connect(`mqtt://127.0.0.1:${port}`, { clientId: 'bench-pub' })

const sub = await subClient.subscribe('bench/+', { qos: 0 })
const msgCount = 10_000
const payload = Buffer.from('ok')

const done = (async () => {
  let seen = 0
  for await (const _msg of sub) {
    if (++seen === msgCount) break
  }
})()

const t2 = performance.now()
for (let i = 0; i < msgCount; i++) {
  pubClient.publish('bench/1', payload, { qos: 0 })
}
await done
const loopDt = (performance.now() - t2) / 1000
console.log(`tcp loopback  : ${fmt(msgCount / loopDt)} msg/sec (${(loopDt * 1000).toFixed(1)} ms for ${fmt(msgCount)} QoS 0 msgs)`)
