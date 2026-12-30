import { test } from 'node:test'
import assert from 'node:assert/strict'
import { Readable } from 'node:stream'
import { EventEmitter } from 'node:events'
import type { IncomingMessage } from 'node:http'
import { publicAddress, publicReader, readPublic } from '../src/public/network.js'
import { DailyLimit } from '../src/query/limits.js'

test('each HTTPS hop must resolve to a public address before connecting', async () => {
  for (const ip of ['::1', '::ffff:127.0.0.1', 'fd01::1', '10.2.3.4', '169.254.169.254', '192.168.0.1', '100.64.0.1'])
    assert.equal(publicAddress(ip), false)
  for (const ip of ['2606:4700::1', '1.1.1.1']) assert.equal(publicAddress(ip), true)
  await assert.rejects(readPublic(new URL('https://127.1'), 1), /non-public/)
  await assert.rejects(readPublic(new URL('http://example.org'), 1), /invalid/)
  let calls = 0
  const read = publicReader(
    (async (host: string) => ({ address: host === 'example.org' ? '1.1.1.1' : '127.0.0.1', family: 4 })) as never,
    ((_url: URL, _options: unknown, respond: (res: IncomingMessage) => void) => {
      calls++
      respond(Object.assign(Readable.from([]), { statusCode: 302, headers: { location: 'https://internal.test' } }) as unknown as IncomingMessage)
      return new EventEmitter()
    }) as never,
  )
  await assert.rejects(read(new URL('https://example.org'), 1), /non-public/)
  assert.equal(calls, 1)
})

test('public files and JSON share UTC daily limits and log once per threshold', () => {
  let now = 86_399_999
  const alerts: string[] = []
  const limit = new DailyLimit(100, message => alerts.push(message), () => now)
  assert.ok(limit.allow(false, 20))
  assert.ok(limit.allow(true, 60))
  assert.equal(limit.allow(true), false)
  assert.ok(limit.allow(false, 20))
  assert.equal(limit.allow(false), false)
  assert.equal(alerts.length, 2)
  now++
  assert.ok(limit.allow(true))
  assert.ok(limit.allow(false))
})

test('the public reader limits concurrent requests, size and time', async () => {
  let current = 0, high = 0
  const read = publicReader(
    (async () => ({ address: '1.1.1.1', family: 4 })) as never,
    ((_url: URL, _options: unknown, respond: (res: IncomingMessage) => void) => {
      high = Math.max(high, ++current)
      setTimeout(() => {
        current--
        respond(Object.assign(Readable.from([Buffer.from('ok')]), { statusCode: 200, headers: {} }) as unknown as IncomingMessage)
      }, 10)
      return new EventEmitter()
    }) as never,
  )
  const url = new URL('https://example.test')
  await Promise.all(Array.from({ length: 12 }, () => read(url, 2)))
  assert.equal(high, 5)
  await assert.rejects(read(url, 1), /too large/)
  await assert.rejects(read(url, 2, 1), { name: 'TimeoutError' })
})
