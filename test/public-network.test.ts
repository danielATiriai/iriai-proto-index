import { test, type TestContext } from 'node:test'
import assert from 'node:assert/strict'
import { Readable } from 'node:stream'
import { EventEmitter } from 'node:events'
import { get, type IncomingMessage } from 'node:http'
import type { AddressInfo } from 'node:net'
import { CID } from 'multiformats/cid'
import { sha256 } from 'multiformats/hashes/sha2'
import { createQueryServer } from '../src/query/server.js'
import { FileCache } from '../src/query/files.js'
import type { PublicItems } from '../src/query/public.js'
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

test('a failed file read returns its reservation only within the same UTC day', () => {
  let now = 86_399_999
  const daily = new DailyLimit(100, () => {}, () => now)
  const refund = daily.reserveFile(70)!
  assert.equal(daily.reserveFile(11), undefined)
  refund()
  const yesterday = daily.reserveFile(80)!
  now++
  assert.ok(daily.allow(false, 80))
  yesterday()
  assert.equal(daily.allow(true), false)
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

async function fileServer(t: TestContext, cache: FileCache, blob: () => Promise<Response>) {
  const publicItems = { file: async () => ({ blob }) } as unknown as PublicItems
  const daily = new DailyLimit(200_000_000, () => {})
  const server = createQueryServer({
    db: undefined as never, search: undefined as never, serviceId: 'test', cursorKey: Buffer.alloc(32),
    rateLimitPerMinute: 120, pagingSessionsPerHour: 60, itemMode: 'public', publicItems, cache, daily,
  })
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve))
  t.after(() => {
    server.close()
    server.closeAllConnections()
    cache.close()
  })
  const base = 'http://127.0.0.1:' + (server.address() as AddressInfo).port + '/files/'
  return { base, server, daily }
}

test('one caller can open ten uncached pictures at once', async t => {
  const bytes = Buffer.from('small picture')
  const cid = CID.createV1(0x55, await sha256.digest(bytes)).toString()
  let active = 0, peak = 0, downloads = 0
  const { base } = await fileServer(t, new FileCache(), async () => {
    downloads++
    peak = Math.max(peak, ++active)
    await new Promise(resolve => setTimeout(resolve, 20))
    active--
    return new Response(bytes, { headers: { 'content-type': 'image/png' } })
  })
  await Promise.all(Array.from({ length: 10 }, async (_, i) => {
    const response = await fetch(base + 'did:plc:writer' + i + '/' + cid)
    assert.equal(response.status, 200)
    assert.deepEqual(Buffer.from(await response.arrayBuffer()), bytes)
  }))
  assert.equal(downloads, 10)
  assert.equal(peak, 2)
})

test('viewers share a running download and an expired wait returns Retry-After', async t => {
  const bytes = Buffer.from('picture')
  const cid = CID.createV1(0x55, await sha256.digest(bytes)).toString()
  let downloads = 0
  let resume!: () => void
  let ready!: () => void
  const gate = new Promise<void>(resolve => { resume = resolve })
  const started = new Promise<void>(resolve => { ready = resolve })
  const { base } = await fileServer(t, new FileCache(undefined, 250), async () => {
    if (++downloads === 2) ready()
    await gate
    return new Response(bytes)
  })
  t.after(resume)
  const url = base + 'did:plc:alice/' + cid
  const warm = [url, base + 'did:plc:bob/' + cid].map(path => fetch(path))
  await started
  const viewers = Array.from({ length: 5 }, () => fetch(url, { headers: { range: 'bytes=1-2' } }))
  const busy = await fetch(base + 'did:plc:carol/' + cid)
  assert.equal(busy.status, 503)
  assert.equal(busy.headers.get('retry-after'), '1')
  assert.equal(downloads, 2)
  resume()
  for (const response of await Promise.all(warm)) assert.equal(await response.text(), 'picture')
  for (const response of await Promise.all(viewers)) {
    assert.equal(response.status, 206)
    assert.equal(await response.text(), 'ic')
  }
  assert.equal(downloads, 2)
})

test('stalled public files time out, freeing space for queued reads while cached HEADs still work', async t => {
  const bytes = Buffer.alloc(25_000_000)
  const cid = CID.createV1(0x55, await sha256.digest(bytes)).toString()
  let downloads = 0
  const { base, server, daily } = await fileServer(t, new FileCache(undefined, 5000, 1000), async () => {
    downloads++
    return new Response(bytes, { headers: { 'content-type': 'video/mp4' } })
  })
  const url = base + 'did:plc:alice/' + cid
  // The first request must release the unused part of its 50 MB reservation
  // and copy the range out of the 25 MB blob for all five to fit.
  let dropped = 0
  const closed = new Promise<void>(resolve => {
    server.prependListener('request', (req, res) => {
      if (req.method === 'GET') res.once('close', () => {
        if (!res.writableFinished && ++dropped === 5) resolve()
      })
    })
  })
  const stall = () => new Promise<IncomingMessage>((resolve, reject) => {
    get(url, { agent: false, headers: { range: 'bytes=0-19999999' } }, resolve).on('error', reject)
  })
  const first = await stall()
  const stalled = [first, ...await Promise.all(Array.from({ length: 4 }, stall))]
  t.after(() => { for (const response of stalled) response.destroy() })
  assert.ok(stalled.every(response => response.statusCode === 206))
  assert.equal(dropped, 0)
  const queued = fetch(url, { headers: { range: 'bytes=0-0' } }).then(async response => {
    assert.ok(dropped > 0)
    assert.equal(response.status, 206)
    assert.equal((await response.arrayBuffer()).byteLength, 1)
  })
  const heads = await Promise.all(Array.from({ length: 20 }, () =>
    fetch(url, { method: 'HEAD', headers: { range: 'bytes=1-' } })))
  for (const response of heads) {
    assert.equal(response.status, 206)
    assert.equal(response.headers.get('content-length'), '24999999')
    assert.equal(response.headers.get('content-range'), 'bytes 1-24999999/25000000')
  }
  assert.equal(downloads, 1)
  await Promise.all([closed, queued])
  assert.ok(daily.allow(false, 59_999_998))
  assert.equal((await fetch(url)).status, 503)
  const last = await fetch(url, { headers: { range: 'bytes=0-0' } })
  assert.equal(last.status, 206)
  assert.equal((await last.arrayBuffer()).byteLength, 1)
  assert.equal((await fetch(url, { method: 'HEAD' })).status, 503)
})

test('request 601 on the public item routes leaves the keyed quota available', async t => {
  const now = Date.now()
  t.mock.method(Date, 'now', () => now)
  const list = () => ({ items: [], checkedAt: new Date(now).toISOString() })
  const server = createQueryServer({
    db: undefined as never, search: undefined as never, serviceId: 'test', cursorKey: Buffer.alloc(32),
    rateLimitPerMinute: 120, pagingSessionsPerHour: 60, itemMode: 'public',
    publicItems: { list } as unknown as PublicItems,
    spaces: [{ config: { key: 'test' }, check: () => list().checkedAt, items: new Map(), table: [] } as never],
  })
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve))
  t.after(() => { server.close() })
  const base = 'http://127.0.0.1:' + (server.address() as AddressInfo).port + '/xrpc/app.iriai.proto.'
  const url = base + 'queryItems?author=did:plc:alice'
  for (let i = 0; i < 600; i++) {
    const response = await fetch(url)
    assert.equal(response.status, 200)
    await response.text()
  }
  const limited = await fetch(base + 'getItem?uri=at://did:plc:alice/app.iriai.proto.post/a')
  assert.equal(limited.status, 429)
  assert.ok(limited.headers.get('retry-after'))
  assert.equal((await fetch(url, { headers: { authorization: 'Bearer test' } })).status, 200)
})
