import crypto from 'node:crypto'
import { EventEmitter } from 'node:events'
import { Duplex } from 'node:stream'

const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11'

function toBuffer (data) {
  if (Buffer.isBuffer(data)) return data
  if (ArrayBuffer.isView(data)) return Buffer.from(data.buffer, data.byteOffset, data.byteLength)
  return Buffer.from(data)
}

export function createWebSocketStream (ws) {
  const isET = typeof ws.addEventListener === 'function' && typeof ws.on !== 'function'
  if (isET) ws.binaryType = 'arraybuffer'
  const on = (ev, fn) => isET ? ws.addEventListener(ev, fn) : ws.on(ev, fn)
  const off = (ev, fn) => isET ? ws.removeEventListener(ev, fn) : ws.off?.(ev, fn)
  const closeWs = () => {
    if (ws.readyState === undefined || ws.readyState <= 1) ws.close()
  }

  const stream = new Duplex({
    read () {},
    write (chunk, _enc, cb) {
      const sendNow = () => {
        if (!isET && ws.send.length >= 2) ws.send(chunk, cb)
        else { ws.send(chunk); cb() }
      }
      if (ws.readyState === 0) {
        const done = (err) => { off('open', onOpen); off('error', onErr); err ? cb(err) : sendNow() }
        const onOpen = () => done(null)
        const onErr = (e) => done(e?.error ?? new Error('WebSocket failed'))
        on('open', onOpen)
        on('error', onErr)
        return
      }
      if (ws.readyState > 1) return cb(new Error('WebSocket is closed'))
      sendNow()
    },
    final (cb) { closeWs(); cb() },
    destroy (err, cb) { closeWs(); cb(err) }
  })

  on('message', (arg) => {
    const data = isET ? arg.data : arg
    if (data && typeof data.arrayBuffer === 'function') {
      data.arrayBuffer().then((ab) => !stream.destroyed && stream.push(Buffer.from(ab)))
    } else if (!stream.destroyed) stream.push(toBuffer(data))
  })
  on('close', () => { if (!stream.destroyed) { stream.push(null); stream.destroy() } })
  on('error', (e) => { if (!stream.destroyed) stream.destroy((isET ? e?.error : e) ?? new Error('WebSocket error')) })
  return stream
}

export function connectWebSocket (url, WebSocketImpl = globalThis.WebSocket) {
  const ws = new WebSocketImpl(url, 'mqtt')
  ws.binaryType = 'arraybuffer'
  const { promise, resolve, reject } = Promise.withResolvers()
  const onOpen = () => { ws.removeEventListener('error', onErr); resolve(createWebSocketStream(ws)) }
  const onErr = (ev) => { ws.removeEventListener('open', onOpen); reject(ev?.error ?? new Error(`WebSocket connect failed: ${url}`)) }
  ws.addEventListener('open', onOpen, { once: true })
  ws.addEventListener('error', onErr, { once: true })
  return promise
}

function encodeWsFrame (opcode, payload) {
  const len = payload.byteLength
  let header
  if (len < 126) header = Buffer.from([0x80 | opcode, len])
  else if (len < 65_536) header = Buffer.from([0x80 | opcode, 126, (len >>> 8) & 0xff, len & 0xff])
  else {
    header = Buffer.alloc(10)
    header[0] = 0x80 | opcode
    header[1] = 127
    header.writeBigUInt64BE(BigInt(len), 2)
  }
  return len > 0 ? Buffer.concat([header, payload]) : header
}

export function upgradeWebSocket (req, socket, head) {
  const key = req.headers['sec-websocket-key']
  if (!key) { socket.destroy(); return null }
  const hasMqtt = (req.headers['sec-websocket-protocol'] ?? '').split(',').some((s) => s.trim() === 'mqtt')
  const protoLine = hasMqtt ? 'Sec-WebSocket-Protocol: mqtt\r\n' : ''
  const accept = crypto.createHash('sha1').update(key + WS_GUID).digest('base64')
  socket.write(`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n${protoLine}\r\n`)

  const emitter = new EventEmitter()
  let buf = head?.byteLength ? Buffer.from(head) : Buffer.alloc(0)
  let readyState = 1
  const ws = {
    get readyState () { return readyState },
    protocol: hasMqtt ? 'mqtt' : '',
    on: (ev, fn) => { emitter.on(ev, fn); return ws },
    once: (ev, fn) => { emitter.once(ev, fn); return ws },
    off: (ev, fn) => { emitter.off(ev, fn); return ws },
    send (chunk, cb) {
      if (readyState === 1 && !socket.destroyed) socket.write(encodeWsFrame(0x02, Buffer.from(chunk)), cb)
    },
    close () {
      if (readyState > 1) return
      readyState = 3
      if (!socket.destroyed) socket.end(encodeWsFrame(0x08, Buffer.alloc(0)))
    }
  }

  const onChunk = (chunk) => {
    buf = buf.byteLength === 0 ? Buffer.from(chunk) : Buffer.concat([buf, chunk])
    while (buf.byteLength >= 2) {
      const opcode = buf[0] & 0x0f
      const masked = (buf[1] & 0x80) !== 0
      let len = buf[1] & 0x7f
      let offset = 2
      if (len === 126) {
        if (buf.byteLength < 4) break
        len = buf.readUInt16BE(2); offset = 4
      } else if (len === 127) {
        if (buf.byteLength < 10) break
        len = Number(buf.readBigUInt64BE(2)); offset = 10
      }
      const maskOffset = offset
      if (masked) offset += 4
      if (buf.byteLength < offset + len) break
      const payload = Buffer.from(buf.subarray(offset, offset + len))
      if (masked) for (let i = 0; i < len; i++) payload[i] ^= buf[maskOffset + (i & 3)]
      buf = buf.subarray(offset + len)
      if (opcode === 0x08) { ws.close(); emitter.emit('close'); return }
      if (opcode === 0x09) { if (!socket.destroyed) socket.write(encodeWsFrame(0x0a, payload)); continue }
      if (opcode <= 0x02) emitter.emit('message', payload)
    }
  }

  if (buf.byteLength > 0) queueMicrotask(() => onChunk(Buffer.alloc(0)))
  socket.on('data', onChunk)
  socket.on('error', (err) => { readyState = 3; emitter.emit('error', err) })
  socket.on('close', () => { readyState = 3; emitter.emit('close') })
  return ws
}
