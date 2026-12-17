import { MqttError, REASON } from './errors.js'
import { validateFilter, matchTopic } from './topic.js'

export function normalizeSubscriptions (filter, opts = {}) {
  const list = (Array.isArray(filter) ? filter : [filter]).map((item) => typeof item === 'string'
    ? { topicFilter: item, qos: opts.qos ?? 0, noLocal: Boolean(opts.noLocal), retainAsPublished: Boolean(opts.retainAsPublished), retainHandling: opts.retainHandling ?? 0 }
    : item)
  for (const s of list) {
    if (!validateFilter(s.topicFilter)) throw new MqttError(`Invalid filter: ${s.topicFilter}`, REASON.TOPIC_FILTER_INVALID)
  }
  return list
}

export class Subscription {
  #filters
  #detach
  #unsub
  #queue = []
  #waiters = []
  #closed = false

  constructor (filters, register, unsub) {
    this.#filters = filters
    this.#unsub = unsub
    this.#detach = register((pkt) => this.#push(pkt), () => this.#close())
  }

  get filters () { return [...this.#filters] }
  get closed () { return this.#closed }

  #push (pkt) {
    if (this.#closed || !this.#filters.some((f) => matchTopic(f, pkt.topic))) return
    if (this.#waiters.length > 0) this.#waiters.shift()({ value: pkt, done: false })
    else this.#queue.push(pkt)
  }

  #close () {
    if (this.#closed) return
    this.#closed = true
    this.#queue.length = 0
    this.#detach()
    for (const resolve of this.#waiters.splice(0)) resolve({ value: undefined, done: true })
  }

  [Symbol.asyncIterator] () {
    return {
      next: () => {
        if (this.#queue.length > 0) return Promise.resolve({ value: this.#queue.shift(), done: false })
        if (this.#closed) return Promise.resolve({ value: undefined, done: true })
        const { promise, resolve } = Promise.withResolvers()
        this.#waiters.push(resolve)
        return promise
      },
      return: async () => { this.#close(); return { value: undefined, done: true } }
    }
  }

  async unsubscribe (properties) {
    const wasOpen = !this.#closed
    this.#close()
    if (wasOpen) await this.#unsub(properties)
  }

  async [Symbol.asyncDispose] () {
    await this.unsubscribe()
  }
}
