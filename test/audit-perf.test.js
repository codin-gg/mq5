import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { encode, createParser, MqttError, REASON, matchTopic } from '../index.js'

describe('Phase 3 Audit: Zero-Copy Framing & Hot-Path Allocations', () => {
  it('reassembles a 2MB payload delivered in 512-byte chunks without quadratic stalls', () => {
    const payload = Buffer.alloc(2 * 1024 * 1024, 0x5a)
    const wire = encode({ type: 'PUBLISH', qos: 1, packetId: 1, topic: 'perf/big', payload })
    const parser = createParser()
    const out = []

    const start = performance.now()
    for (let i = 0; i < wire.byteLength; i += 512) {
      out.push(...parser.push(wire.subarray(i, Math.min(i + 512, wire.byteLength))))
    }
    const elapsedMs = performance.now() - start

    assert.equal(out.length, 1)
    assert.equal(out[0].payload.byteLength, payload.byteLength)
    assert.equal(out[0].payload[0], 0x5a)
    assert.equal(out[0].payload[payload.byteLength - 1], 0x5a)
    assert.ok(elapsedMs < 250, `Expected <250ms, took ${elapsedMs.toFixed(1)}ms`)
  })

  it('resets parser state cleanly after malformed frame inside multi-chunk header', () => {
    const parser = createParser()
    // 5 continuation bytes split across two chunks -> MALFORMED_PACKET (0x81)
    assert.deepEqual(parser.push(Uint8Array.from([0x30, 0x80, 0x80])), [])
    assert.throws(
      () => parser.push(Uint8Array.from([0x80, 0x80, 0x01])),
      (err) => err instanceof MqttError && err.reasonCode === REASON.MALFORMED_PACKET
    )
    // Parser must be cleanly reset and decode the next valid packet
    const ok = parser.push(encode({ type: 'PINGREQ' }))
    assert.equal(ok.length, 1)
    assert.equal(ok[0].type, 'PINGREQ')
  })

  it('handles exact-length single chunk and multi-packet single chunk with zero trailing state', () => {
    const parser = createParser()
    const combined = Buffer.concat([
      encode({ type: 'PINGREQ' }),
      encode({ type: 'PINGRESP' }),
      encode({ type: 'PUBLISH', qos: 0, topic: 't', payload: 'hi' })
    ])
    const pkts = parser.push(combined)
    assert.equal(pkts.length, 3)
    assert.equal(matchTopic('a/+/c/#', 'a/b/c/d/e'), true)
  })
})
