import { test, type TestContext } from 'node:test'
import assert from 'node:assert/strict'
import { type AddressInfo } from 'node:net'
import { CID } from 'multiformats/cid'
import { sha256 } from 'multiformats/hashes/sha2'
import { P256Keypair } from '@atproto/crypto'
import { Space } from '../src/space/index.js'
import { SpaceGone, accountServer, type Reader } from '../src/space/client.js'
import { types, type Row } from '../src/space/records.js'
import { getItem, queryItems } from '../src/query/items.js'
import { createQueryServer } from '../src/query/server.js'
import { FileCache } from '../src/query/files.js'
import { itemSettings } from '../src/settings.js'

const owner = 'did:plc:publisher'
const other = 'did:plc:another'
const config = { owner, space: 'fixture', key: 'fixture-key', accounts: [owner] }
const post = 'app.iriai.proto.post'
const place = 'app.iriai.proto.place'
const event = 'community.lexicon.calendar.event'
const location = 'app.iriai.proto.location'
const createdAt = '2026-12-28T00:00:00Z'
const bytes = Buffer.from('fixture video')
const cid = CID.createV1(0x55, await sha256.digest(bytes)).toString()
const picture = CID.createV1(0x55, await sha256.digest(Buffer.from('photo'))).toString()
const blob = (id: string, size = 5, mimeType = 'image/jpeg') => ({ $type: 'blob', ref: { $link: id }, size, mimeType })
const image = { $type: 'app.iriai.proto.defs#image', image: blob(picture), captionExtension: 'kept' }
const video = { $type: 'app.iriai.proto.defs#video', video: blob(cid, bytes.length, 'video/mp4'), poster: blob(picture) }
const file = '/files/' + owner + '/' + cid
const geo = (longitude: string) => ({ $type: 'community.lexicon.location.geo', latitude: '0', longitude })
const uri = (collection: string, key: string) => 'at://' + owner + '/' + collection + '/' + key
const row = (collection: string, rkey: string, fields: object): Row => ({
  collection, rkey, cid: JSON.stringify(fields), value: { $type: collection, ...fields },
})
const pin = (collection: string, key: string, lon: string) =>
  row(location, key, { subject: uri(collection, key), location: geo(lon) })
const params = (s: string) => new URLSearchParams(s)
const author = 'author=' + owner
const area = 'west=178&east=-178&south=-1&north=1'
const point = 'latitude=0&longitude=179'
const nearby = point + '&radiusMeters=300000'
const list = (space: Space, q = author) => queryItems(space, params(q))
const one = (space: Space, address: string) => getItem(space, new URLSearchParams({ uri: address }))

function fixture(rows: Row[] = []) {
  const logs: string[] = []
  const state = { now: 0, rows, gone: false, downloads: 0 }
  const reader: Reader = {
    writers: new Map([[owner, true], [other, true]]),
    records: async repo => {
      assert.equal(repo, owner)
      return state.rows
    },
    blob: async (_, id) => {
      state.downloads++
      return new Response(id === cid ? bytes : Buffer.from('photo'))
    },
  }
  const open = async () => {
    if (state.gone) throw new SpaceGone()
    return reader
  }
  const space = new Space(config, open, s => logs.push(s), () => state.now, [...types])
  return { state, reader, logs, space, open }
}

async function signedStandIn(rows: Row[], pageSize: number) {
  const kem = (await P256Keypair.create()).did().slice('did:key:'.length)
  const byKey = new Map(rows.map(r => [r.collection + '/' + r.rkey, r]))
  const state = { denied: false, brokenPage: false }
  const calls: string[] = []
  const keys = new Set<string>()
  const open = accountServer('https://pds.example', 'https://plc.example', 'reader', 'test-password', async (input, init) => {
    const url = new URL(String(input))
    const method = url.pathname.split('.').pop()!
    const q = url.searchParams
    const headers = new Headers(init?.headers)
    calls.push(method)
    if (url.hostname === 'plc.example') return Response.json({
      verificationMethod: [{ id: owner + '#atproto_kem', publicKeyMultibase: kem }],
    })
    if (method === 'createSession') return Response.json({ accessJwt: 'jwt' })
    if (method === 'getDelegationToken') {
      assert.equal(headers.get('authorization'), 'Bearer jwt')
      return Response.json({ token: 'token' })
    }
    if (method === 'authorizeSpaceSync') {
      assert.equal(headers.has('authorization'), false)
      const body = JSON.parse(String(init?.body))
      assert.equal(body.delegationToken, 'token')
      keys.add(body.credentialKey)
      return state.denied ? Response.json({ error: 'SpaceNotFound' }, { status: 400 }) : Response.json({ credential: 'credential' })
    }
    assert.equal(headers.get('authorization'), 'Atproto-Space-Credential credential')
    assert.equal(headers.get('atproto-space-audience'), owner)
    assert.ok(headers.has('signature'))
    if (method === 'listWriters') {
      const repo = q.has('cursor') ? owner : other
      return Response.json({ repos: [{ $type: 'com.atproto.space.defs#repoWrite', repo }], ...(repo === other && { cursor: 'next' }) })
    }
    assert.equal(q.get('repo'), owner)
    if (method === 'getBlob') return new Response(bytes)
    assert.ok(headers.has('accept-signature'))
    if (method === 'listRecords') {
      const offset = Number(q.get('cursor'))
      assert.equal(q.get('limit'), '100')
      if (state.brokenPage && offset) return Response.json({ records: null })
      const records = rows.slice(offset, offset + pageSize).map(({ collection, rkey, cid }) => ({ collection, rkey, cid }))
      return Response.json({ records, ...(offset + pageSize < rows.length && { cursor: String(offset + pageSize) }) })
    }
    assert.equal(method, 'getRecord')
    const r = byKey.get(q.get('collection') + '/' + q.get('rkey'))!
    return Response.json({ ...r, uri: 'at://' + owner + '/fixture/' + r.collection + '/' + r.rkey })
  })
  const logs: string[] = []
  const space = new Space(config, open, s => logs.push(s))
  return { space, open, calls, keys, logs, state }
}

test('signed stand-in paginates writers and rows and ignores the space in getRecord URIs', async () => {
  const rows = [
    row(post, 'a', { createdAt }), pin(post, 'a', '1'),
    row(post, 'b', { createdAt }), row(location, 'b', { subject: 'at://' + owner + '/fixture/' + post + '/b' }),
  ]
  const { space, open, calls, keys, logs, state } = await signedStandIn(rows, 2)
  await space.refresh()
  assert.equal(calls.filter(c => c === 'getRecord').length, 4)
  assert.equal(one(space, uri(post, 'a')).location?.uri, uri(location, 'a'))
  assert.equal(one(space, uri(post, 'b')).location, undefined)
  assert.throws(() => one(space, 'at://' + owner + '/fixture/' + post + '/a'), { error: 'InvalidRequest' })
  assert.match(logs.join(), /Location/)
  assert.doesNotMatch(logs.join(), /fixture|password|at:\/\//)
  assert.equal(await (await (await open(config)).blob(owner, cid)).text(), bytes.toString())
  state.brokenPage = true
  rows[0].value.text = 'incomplete refresh'
  await space.refresh()
  assert.equal(one(space, uri(post, 'a')).value.text, undefined)
  state.denied = true
  await space.refresh()
  assert.equal(keys.size, 4)
  assert.throws(() => list(space, area), { error: 'AccountNotServed' })
})

test('whole records, media and translations survive mixed area searches, edits and deletions', async () => {
  const iriaiProtoTranslations = { es: 'hola', fr: 'salut' }
  const second = CID.createV1(0x55, await sha256.digest(Buffer.from('second'))).toString()
  const rows = [
    row(post, 'p', { createdAt, media: [image, { ...image, image: blob(second) }], iriaiProtoTranslations }),
    row(place, 'b', { name: 'Cafe', hours: { text: 'daily' }, media: [image] }),
    row(event, 'e', { name: 'Meet', createdAt, media: [{ role: 'flyer', content: blob(picture) }], iriaiProtoTranslations }),
    pin(post, 'p', '-179'), pin(place, 'b', '179'), pin(event, 'e', '179.1'),
    row(place, 'unplaced', { name: 'Street', address: { street: '1 Street', country: 'US' } }),
    row(post, 'far', { createdAt }), pin(post, 'far', '20'),
    row('app.bsky.feed.post', 'ignored', { createdAt }),
  ]
  const { space, state } = fixture(rows)
  await space.refresh()
  const result = list(space, area).items
  assert.equal(result.length, 3)
  assert.deepEqual(list(space, nearby).items, result)
  assert.deepEqual(list(space, nearby + '&' + area + '&sort=distance').items.map(i => i.kind), ['place', 'event', 'post'])
  for (const r of rows.slice(0, 3)) {
    const item = result.find(i => i.uri === uri(r.collection, r.rkey))!
    assert.deepEqual(item.value, r.value)
    assert.ok(item.location)
    assert.equal('facets' in item, false)
    assert.equal(item.files.length, item.kind === 'post' ? 2 : 1)
    for (const f of item.files) assert.ok(space.file(owner, f.cid))
  }
  assert.deepEqual(list(space, area + '&kind=place').items.map(i => i.kind), ['place'])
  for (const q of [point, 'kind=post', 'radiusMeters=5', author + '&sort=distance', author + '&kind=wrong'])
    assert.throws(() => list(space, q), { error: 'InvalidRequest' })
  rows[1] = row(place, 'b', { name: 'Cafe', hours: { text: 'closed' } })
  rows[2] = row(event, 'e', { name: 'Later', createdAt, startsAt: createdAt })
  await space.refresh()
  assert.equal(list(space, area).items.length, 3)
  rows[4] = pin(place, 'b', '0')
  await space.refresh()
  assert.equal(list(space, area).items.length, 2)
  assert.equal(list(space, 'latitude=0&longitude=0&radiusMeters=1').items.length, 1)
  rows[4] = row(location, 'b', { subject: uri(place, 'b') })
  await space.refresh()
  assert.ok(one(space, uri(place, 'b')).location)
  const ordered = list(space, author + '&' + point + '&sort=distance').items
  assert.equal(ordered[ordered.length - 2].uri, uri(place, 'b'))
  assert.equal(ordered.at(-1)?.uri, uri(place, 'unplaced'))
  rows.splice(4, 1)
  await space.refresh()
  assert.equal(one(space, uri(place, 'b')).location, undefined)
  state.rows = [row(post, 'p', { createdAt, text: 'changed', media: [image] }), rows[3]]
  await space.refresh()
  assert.equal(list(space).items.length, 1)
  assert.equal(one(space, uri(post, 'p')).value.text, 'changed')
  assert.throws(() => one(space, uri(place, 'b')), { error: 'ItemNotFound' })
  assert.throws(() => space.file(owner, second), { status: 404 })
  state.rows = [row(post, 'p', {})]
  await space.refresh()
  assert.equal(list(space).items.length, 0)
})

test('wrong writer, subject, key and format cannot attach, and a new type needs only its mapping', async () => {
  const extra = 'org.example.fixture'
  const { space } = fixture([
    ...['a', 'b', 'c', 'd'].map(k => row(post, k, { createdAt })),
    row(location, 'a', { subject: uri(post, 'a').replace(owner, other) }),
    row(location, 'b', { subject: uri(place, 'b') }),
    row(location, 'x', { subject: uri(post, 'c') }),
    row(location, 'd', { subject: uri(post, 'd'), location: 'bad' }),
    row(extra, 'new', {}), pin(extra, 'new', '179'),
  ])
  space.table.push({ collection: extra, kind: 'fixture', time: 'date' })
  await space.refresh()
  assert.equal(list(space).items.filter(i => !i.location).length, 4)
  assert.deepEqual(list(space, area).items.map(i => i.kind), ['fixture'])
})

test('120 records page once, undated last, stable on reread and expired on edit or restart', async () => {
  const rows = Array.from({ length: 120 }, (_, i) => row(place, String(i).padStart(3, '0'),
    { name: String(i), ...(i % 2 && { createdAt }) }))
  const { space } = fixture(rows)
  await space.refresh()
  const a = list(space)
  const page = author + '&cursor=' + a.cursor
  await space.refresh()
  const b = list(space, page)
  const c = list(space, author + '&cursor=' + b.cursor)
  assert.deepEqual([...a.items, ...b.items, ...c.items].map(i => i.uri),
    rows.map(r => uri(place, r.rkey)).sort((a, b) => Number(b.slice(-1)) % 2 - Number(a.slice(-1)) % 2))
  assert.equal(c.cursor, undefined)
  rows.pop()
  await space.refresh()
  assert.throws(() => list(space, page), { error: 'CursorExpired' })
  const restart = fixture(rows).space
  await restart.refresh()
  assert.throws(() => list(restart, page), { error: 'CursorExpired' })
})

test('endingAfter uses end, then start, and leaves unscheduled events and other kinds', async () => {
  const before = '2026-12-25T00:00:00Z'
  const after = '2026-12-31T00:00:00Z'
  const { space } = fixture([
    ...[{ startsAt: before, endsAt: before }, { startsAt: before, endsAt: after }, { startsAt: after }, {}]
      .map((v, i) => row(event, String(i), { name: String(i), createdAt, ...v })),
    row(post, 'p', { createdAt }),
  ])
  await space.refresh()
  const q = author + '&endingAfter=' + createdAt
  assert.deepEqual(list(space, q + '&kind=event').items.map(i => i.value.name), ['1', '2', '3'])
  assert.equal(list(space, q).items.length, 4)
})

async function server(t: TestContext, spaces: Space[]) {
  const cache = new FileCache()
  const http = createQueryServer({
    db: undefined as never, search: undefined as never, serviceId: 'test', cursorKey: Buffer.alloc(32),
    rateLimitPerMinute: 120, pagingSessionsPerHour: 60, spaces, cache,
  })
  await new Promise<void>(resolve => http.listen(0, '127.0.0.1', resolve))
  t.after(() => { http.close(); cache.close() })
  const base = 'http://127.0.0.1:' + (http.address() as AddressInfo).port
  const get = (url: string, key = config.key, range?: string) => fetch(base + url, {
    headers: { ...(key && { authorization: 'Bearer ' + key }), ...(range && { range }) },
  })
  return { cache, get }
}

const query = '/xrpc/app.iriai.proto.queryItems?' + author
const address = '/xrpc/app.iriai.proto.getItem?uri=' + uri(post, 'p')
const movie = row(post, 'p', { createdAt, media: [video] })

test('private routes require an enabled key and keep identical addresses in different spaces separate', async t => {
  assert.equal(itemSettings({}), undefined)
  const disabled = await server(t, [])
  const { space, logs } = fixture([movie])
  const second = fixture([row(post, 'p', { createdAt, text: 'other' })])
  const testSpace = new Space({ ...config, space: 'test', key: 'other-key' }, second.open, () => {}, () => second.state.now)
  const { get } = await server(t, [space, testSpace])
  for (const url of [query, address, file]) {
    for (const r of [await disabled.get(url), await get(url, ''), await get(url, 'wrong')]) {
      assert.equal(r.status, 401)
      assert.equal((await r.json()).error, 'AuthRequired')
      assert.equal(r.headers.get('cache-control'), 'private, no-store')
    }
    assert.equal((await get(url)).status, 503)
    assert.equal((await get(url.replace(owner, other))).status, 403)
  }
  await space.refresh()
  await testSpace.refresh()
  assert.equal((await (await get(address, 'other-key')).json()).value.text, 'other')
  assert.equal((await (await get(query, 'other-key')).json()).items[0].files.length, 0)
  assert.equal((await get(file, 'other-key')).status, 404)
  assert.equal((await get(file)).status, 200)
  assert.equal((await get(query)).status, 200)
  second.state.now = 3_600_000
  assert.equal((await get(query, 'other-key')).status, 503)
  assert.equal((await get(query)).status, 200)
  assert.doesNotMatch(logs.join(), /fixture-key|other-key|wrong/)
})

test('per-space clock, last good read, stale cached bytes, recovery, silent and removed writers', async t => {
  const { space, state, reader, logs } = fixture([movie])
  const { get } = await server(t, [space])
  const records = reader.records
  await space.refresh()
  assert.equal((await get(file)).status, 200)
  for (const error of [new DOMException('timeout', 'TimeoutError'), new SyntaxError(), new Error('page 2')]) {
    reader.records = async () => { throw error }
    state.now += 200_000
    await space.refresh()
    assert.equal(list(space).items.length, 1)
    assert.equal(space.checkedAt, 0)
  }
  const health = await (await get('/xrpc/_health')).json()
  assert.equal(health.spaces[0].alert, true)
  assert.doesNotMatch(JSON.stringify(health), /fixture-key|publisher/)
  assert.equal(logs.filter(s => s.includes('alert')).length, 1)
  state.now = 3_600_000
  for (const url of [query, address, file]) assert.equal((await get(url)).status, 503)
  reader.records = records
  await space.refresh()
  assert.equal(space.health().alert, false)
  assert.equal((await get(file)).status, 200)
  reader.writers.set(owner, false)
  await space.refresh()
  for (const url of [query, address, file]) assert.equal((await get(url)).status, 403)
  reader.writers.delete(owner)
  await space.refresh()
  assert.equal(list(space).items.length, 0)
  assert.match(logs.join(), /absent/)
  reader.writers.set(owner, true)
  await space.refresh()
  assert.equal(list(space).items.length, 1)
  const withdrawn = new Space({ ...config, accounts: [] }, async () => { throw Error() }, () => {})
  assert.throws(() => list(withdrawn, area), { status: 403 })
  assert.throws(() => withdrawn.file(owner, cid), { status: 403 })
})

test('ranges, shared files, disk eviction on removal, and invalid or oversized files', async t => {
  const huge = { ...image, image: blob(picture, 50_000_001) }
  const { space, reader, state } = fixture([movie, row(post, 's', { createdAt, media: [video] })])
  const { get, cache } = await server(t, [space])
  await space.refresh()
  const part = await get(file, config.key, 'bytes=2-4')
  assert.equal(part.status, 206)
  assert.equal(part.headers.get('content-range'), 'bytes 2-4/' + bytes.length)
  assert.equal(part.headers.get('cache-control'), 'private, no-store')
  assert.equal(await part.text(), 'xtu')
  assert.equal(await (await get(file, config.key, 'bytes=-5')).text(), 'video')
  assert.equal((await get(file, config.key, 'bytes=999-')).status, 416)
  state.rows.pop()
  await space.refresh()
  cache.prune()
  assert.equal((await get(file)).status, 200)
  assert.equal(state.downloads, 1)
  state.rows = [row(post, 'big', { createdAt, media: [huge] })]
  await space.refresh()
  cache.prune()
  assert.deepEqual(list(space).items[0].files, [])
  assert.equal((await get(file)).status, 404)
  assert.equal((await get(file.replace(cid, picture))).status, 404)
  state.rows = [movie]
  await space.refresh()
  reader.blob = async () => new Response('wrong')
  assert.equal((await get(file)).status, 502)
  reader.blob = async () => new Response(bytes)
  assert.equal((await get(file)).status, 200)
})

test('withdrawal during a file fetch prevents serving or caching the bytes', async t => {
  const { space, reader, state } = fixture([movie])
  const cache = new FileCache()
  t.after(() => cache.close())
  await space.refresh()
  let finish!: (response: Response) => void
  const pending = new Promise<Response>(resolve => { finish = resolve })
  reader.blob = () => pending
  const read = cache.read(space, file)
  state.rows = []
  await space.refresh()
  finish(new Response(bytes))
  await assert.rejects(read, { status: 404 })
})

test('measure a signed read of 1,000 publications with Locations', async t => {
  const rows: Row[] = []
  for (let i = 0; i < 1000; i++) {
    rows.push(row(post, String(i), { createdAt, text: 'Test publication ' + i, media: [image] }),
      pin(post, String(i), '1'))
  }
  const { space, calls } = await signedStandIn(rows, 100)
  const memory = process.memoryUsage().rss
  const start = performance.now()
  await space.refresh()
  const elapsed = performance.now() - start
  const rssChange = process.memoryUsage().rss - memory

  assert.equal(calls.filter(c => c === 'listRecords').length, 20)
  assert.equal(calls.filter(c => c === 'getRecord').length, 2000)
  assert.equal(space.items.size, 1000)
  for (let i = 0; i < 1000; i++) {
    assert.equal(space.items.get(uri(post, String(i)))?.location?.uri, uri(location, String(i)))
  }
  t.diagnostic(`1000 items with Locations in ${elapsed.toFixed(1)} ms, ${calls.length} requests, ` +
    `RSS change ${rssChange} bytes. Real network latency is not included.`)
})

test('a small disk budget evicts the older file and downloads it again', async t => {
  const { space, state } = fixture([movie])
  const cache = new FileCache(bytes.length)
  t.after(() => cache.close())
  await space.refresh()
  await cache.read(space, file)
  await cache.read(space, file.replace(cid, picture))
  await cache.read(space, file)
  assert.equal(state.downloads, 3)
})

test('settings isolate keys and permit withdrawal without a reader login', () => {
  const env = { ITEM_TEST_OWNER: owner, ITEM_TEST_SPACE: 'test', ITEM_TEST_KEY: 'example' }
  assert.deepEqual(itemSettings(env)?.spaces[0].accounts, [])
  assert.throws(() => itemSettings({ ...env, ITEM_TEST_ACCOUNTS: owner }), /ITEM_READER/)
  assert.throws(() => itemSettings({
    ...env, ITEM_REAL_KEY: 'example', ITEM_REAL_SPACE: 'real', ITEM_REAL_OWNER: other,
  }), /invalid item settings/)
})
