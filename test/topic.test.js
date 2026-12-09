import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { validateTopic, validateFilter, matchTopic } from '../index.js'

describe('Topic Validation & Wildcard Matching', () => {
  it('validates publish topic names strictly (non-empty, no wildcards, no null char, <=65535 bytes)', () => {
    assert.equal(validateTopic('home/solar/east'), true)
    assert.equal(validateTopic('/leading/slash'), true)
    assert.equal(validateTopic('a//b'), true)
    assert.equal(validateTopic(''), false)
    assert.equal(validateTopic('home/+/east'), false)
    assert.equal(validateTopic('home/#'), false)
    assert.equal(validateTopic('home/\u0000/x'), false)
  })

  it('validates subscription topic filters according to MQTT-4.7.1', () => {
    assert.equal(validateFilter('#'), true)
    assert.equal(validateFilter('+'), true)
    assert.equal(validateFilter('+/+/#'), true)
    assert.equal(validateFilter('sport/tennis/#'), true)
    assert.equal(validateFilter(''), false)
    assert.equal(validateFilter('sport/tennis#'), false)
    assert.equal(validateFilter('sport/tennis/#/ranking'), false)
    assert.equal(validateFilter('sport+'), false)
    assert.equal(validateFilter('sport/+1/score'), false)
  })

  it('matches wildcards, empty levels, parent #, and isolates $-prefixed topics', () => {
    assert.equal(matchTopic('sport/tennis/player1/#', 'sport/tennis/player1'), true)
    assert.equal(matchTopic('sport/tennis/player1/#', 'sport/tennis/player1/ranking'), true)
    assert.equal(matchTopic('sport/tennis/player1/#', 'sport/tennis/player1/score/wimbledon'), true)
    assert.equal(matchTopic('sport/+/player1', 'sport/tennis/player1'), true)
    assert.equal(matchTopic('sport/+/player1', 'sport//player1'), true)
    assert.equal(matchTopic('+/+', '/finance'), true)
    assert.equal(matchTopic('/+', '/finance'), true)
    assert.equal(matchTopic('+', '/finance'), false)

    // $-topics (Section 4.7.2)
    assert.equal(matchTopic('#', '$SYS/monitor/Clients'), false)
    assert.equal(matchTopic('+/monitor/Clients', '$SYS/monitor/Clients'), false)
    assert.equal(matchTopic('$SYS/#', '$SYS/monitor/Clients'), true)
    assert.equal(matchTopic('$SYS/monitor/+', '$SYS/monitor/Clients'), true)
  })
})
