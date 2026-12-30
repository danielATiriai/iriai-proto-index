import assert from 'node:assert/strict'
import { test } from 'node:test'
import type { AddressInfo } from 'node:net'
import { Secp256k1Keypair } from '@atproto/crypto'
import { MemoryBlockstore, Repo, WriteOpAction, getRecords, getFullRepo, readCarWithRoot, type RecordCreateOp, type RecordWriteOp } from '@atproto/repo'
import { cidForLex } from '@atproto/lex-cbor'
import { CID } from 'multiformats/cid'
import { sha256 } from 'multiformats/hashes/sha2'
import { SIDECAR, geo, sidecarValue } from './fixtures.js'
import { databaseUrl, freshDb, switchableDb } from './support.js'
import { Inactive, PublicPds, type Path } from '../src/public/pds.js'
import { PublicListener } from '../src/public/listener.js'
import { PublicItems } from '../src/query/public.js'
import { DailyLimit } from '../src/query/limits.js'
import { createQueryServer } from '../src/query/server.js'
import { FileCache } from '../src/query/files.js'
import { Space } from '../src/space/index.js'
import { types } from '../src/space/records.js'
import { locationNsid } from '../src/contracts/items/contracts.js'
import { Ingester, type Socket } from '../src/ingest/ingester.js'
import { Projector } from '../src/ingest/projector.js'
import { loadSettings, publicSettings } from '../src/settings.js'

const [post, place, event] = types.map(t => t.collection)
const createdAt = '2026-12-20T12:00:00Z'
const svg = Buffer.from('<svg/>')
const ref = CID.createV1(0x55, await sha256.digest(svg))
const blob = { $type: 'blob', ref, size: svg.length, mimeType: 'image/jpeg' }
const image = { $type: 'app.iriai.proto.defs#image', image: blob }
const fields = { createdAt, text: 'original', media: [image], iriaiProtoTranslations: { es: 'hola' } }
const area = 'latitude=1&longitude=2&radiusMeters=1000'
const params = (query: string) => new URLSearchParams(query)
const address = (did: string, collection: string, rkey = 'a') => 'at://' + did + '/' + collection + '/' + rkey
const alice = 'did:plc:alice'
const bob = 'did:plc:bob'
const carol = 'did:plc:carol'
const path = { collection: post, rkey: 'a' }
const uri = address(alice, post)
const hint = { did: alice, time_us: 1, kind: 'commit', commit: { ...path, rev: 'ignored', operation: 'delete' } } as const

async function publisher(did: string, collection: string, value: object) {
  const key = await Secp256k1Keypair.create()
  const storage = new MemoryBlockstore()
  const records = new Map<string, RecordCreateOp['record']>()
  function create(collection: string, record: object, rkey = 'a') {
    const op = { action: WriteOpAction.Create, collection, rkey, record: { $type: collection, ...record } } as RecordCreateOp
    records.set(collection + '/' + rkey, op.record)
    return op
  }
  const repo = await Repo.create(storage, did, key, [
    create(collection, value),
    create(locationNsid, { subject: address(did, collection),
      location: { $type: 'community.lexicon.location.geo', latitude: '1', longitude: '2' } }),
  ])
  const state = {
    did, repo, key, records, server: 'https://' + did.slice(8) + '.example',
    paused: false, head: '', override: undefined as Buffer | undefined,
    async write(value?: object, rkey = 'a', target = collection) {
      const name = target + '/' + rkey
      const action = !value ? WriteOpAction.Delete : records.has(name) ? WriteOpAction.Update : WriteOpAction.Create
      const op = value ? { ...create(target, value, rkey), action } : { action, collection: target, rkey }
      if (!value) records.delete(name)
      state.repo = await state.repo.applyWrites([op as RecordWriteOp], state.key)
    },
    async backup() {
      const copy = new Map(records)
      const chunks = []
      for await (const chunk of getFullRepo(state.repo.storage, state.repo.cid)) chunks.push(chunk)
      const { root, blocks } = await readCarWithRoot(Buffer.concat(chunks))
      return async () => {
        state.repo = await Repo.load(new MemoryBlockstore(blocks), root)
        records.clear()
        for (const [k, v] of copy) records.set(k, v)
      }
    },
    async car(p: Path) {
      const chunks = []
      for await (const chunk of getRecords(state.repo.storage, state.repo.cid, [p])) chunks.push(chunk)
      return Buffer.concat(chunks)
    },
  }
  return state
}

function network(...servers: Awaited<ReturnType<typeof publisher>>[]) {
  return new PublicPds('https://plc.example', async url => {
    const q = url.searchParams
    if (url.hostname === 'bsky.network')
      return Response.json({ repos: servers.map(({ did }) => ({ did })) })
    const s = servers.find(s => s.did === (q.get('did') ?? q.get('repo') ?? url.pathname.slice(1)))!
    if (s.paused) throw new Error('timeout')
    if (url.hostname === 'plc.example') return Response.json({
      id: s.did,
      service: [{ id: '#atproto_pds', type: 'AtprotoPersonalDataServer', serviceEndpoint: s.server }],
      verificationMethod: [{ id: s.did + '#atproto', publicKeyMultibase: s.key.did().slice(8) }],
    })
    assert.equal(url.origin, s.server)
    const collection = q.get('collection')!
    const rkey = q.get('rkey')!
    if (url.pathname.endsWith('.getLatestCommit')) return Response.json({ rev: s.head || s.repo.commit.rev })
    if (url.pathname.endsWith('.getBlob')) return new Response(svg, { headers: { 'content-type': 'image/svg+xml' } })
    if (url.pathname.endsWith('.getRecord')) return new Response(new Uint8Array(s.override ?? await s.car({ collection, rkey })))
    assert.ok(url.pathname.endsWith('.listRecords'))
    const records = []
    for (const [key, record] of s.records) if (key.startsWith(collection + '/'))
      records.push({ uri: 'at://' + s.did + '/' + key, cid: (await cidForLex(record)).toString() })
    return Response.json({ records })
  })
}

test('only a signed proof for the requested account and path can show or remove a record', async () => {
  const s = await publisher(alice, post, fields)
  const pds = network(s)
  const id = await pds.identity(alice)
  const row = await pds.proof(id, alice, path)
  assert.equal(row.value?.text, 'original')
  assert.equal(row.rev, s.repo.commit.rev)
  await assert.rejects(pds.proof({ ...id, key: (await Secp256k1Keypair.create()).did() }, alice, path))
  s.override = await (await publisher(bob, post, fields)).car(path)
  await assert.rejects(pds.proof(id, alice, path))
  s.override = (await s.car(path)).subarray(0, 15)
  await assert.rejects(pds.proof(id, alice, path))
  s.override = undefined
  await s.write()
  assert.equal((await pds.proof(id, alice, path)).cid, null)
  s.paused = true
  await assert.rejects(pds.proof(id, alice, path))
})

test('mode defaults and operator settings', () => {
  assert.deepEqual(publicSettings({}), { itemMode: undefined, hidden: [], dailyBytes: 5e9 })
  assert.deepEqual(publicSettings({ ITEM_MODE: 'public', ITEM_HIDDEN: alice + ', ' + uri, ITEM_GB_PER_DAY: '1' }),
    { itemMode: 'public', hidden: [alice, uri], dailyBytes: 1e9 })
  assert.throws(() => publicSettings({ ITEM_MODE: 'unknown' }))
})

test('signed discovery, hints, missing reports, account moves, deletion and restore', { skip: !databaseUrl }, async t => {
  const db = await freshDb('public_sync')
  t.after(() => db.end())
  let now = Date.now()
  const clock = () => now
  const s = await publisher(alice, post, fields)
  const original = await s.car(path)
  const pds = network(s, await publisher(bob, place, { name: 'Cafe', hours: { text: 'daily' } }),
    await publisher(carol, event, { name: 'Meet', createdAt, media: [{ role: 'flyer', content: blob }] }))
  const start = () => new PublicListener(db, pds, () => {}, clock)
  let listener = start()
  const api = new PublicItems(db, pds, [], clock)
  const one = () => api.get(new URLSearchParams({ uri }))
  const list = async () => (await api.list(params('author=' + alice))).items
  await assert.rejects(one(), { status: 503 })
  await listener.round()
  const first = await api.list(params(area))
  assert.deepEqual(first.items.map(i => i.kind).sort(), ['event', 'place', 'post'])
  assert.ok(first.items.every(i => i.location))
  assert.deepEqual((await one()).value.iriaiProtoTranslations, { es: 'hola' })
  assert.equal(first.items.find(i => i.kind === 'event')?.files.length, 1)
  const cache = new FileCache()
  t.after(() => cache.close())
  const file = (await one()).files[0].url
  const data = await cache.read(api, file, 'bytes=1-2')
  assert.ok(data.bytes)
  assert.equal(data.type, 'application/octet-stream')
  assert.equal(data.bytes.toString(), 'sv')
  for (const hidden of [uri, alice]) {
    const filtered = new PublicItems(db, pds, [hidden], clock)
    assert.equal((await filtered.list(params(area))).items.length, 2)
    await assert.rejects(filtered.get(new URLSearchParams({ uri })), { status: hidden === uri ? 404 : 403 })
    await assert.rejects(cache.read(filtered, file))
  }
  await listener.handle(hint)
  assert.equal((await one()).value.text, 'original')
  await s.write({ ...fields, text: 'edit' })
  s.override = original.subarray(0, 10)
  await listener.handle(hint)
  assert.equal((await one()).value.text, 'original')
  s.override = undefined
  await listener.handle(hint)
  await listener.handle(hint)
  assert.equal((await one()).value.text, 'edit')
  await s.write()
  await listener.handle(hint)
  await assert.rejects(one(), { status: 404 })
  await assert.rejects(cache.read(api, file), { status: 404 })
  assert.deepEqual(await list(), [])
  listener = start()
  s.override = original
  await listener.round()
  await listener.handle(hint)
  assert.deepEqual(await list(), [])
  s.override = undefined
  await s.write(fields)
  now += 300_000
  await listener.round()
  assert.equal((await one()).location, undefined)
  const previous = s.repo.commit.rev
  await s.write({ ...fields, text: 'missed' })
  now += 300_000
  await listener.round()
  assert.equal((await one()).value.text, 'missed')
  s.head = s.repo.commit.rev
  assert.notEqual(s.head, previous)
  await s.write({ ...fields, text: 'daily' })
  await listener.round()
  assert.equal((await one()).value.text, 'missed')
  now += 86_400_000
  await listener.round()
  assert.equal((await one()).value.text, 'daily')
  s.head = ''
  await listener.handle({ kind: 'account', time_us: 2, did: alice, account: { did: alice, active: false } })
  await assert.rejects(one(), { status: 403 })
  const mixed = await new PublicItems(db, pds, [bob], clock).list(params([alice, bob, carol].map(d => 'author=' + d).join('&')))
  assert.deepEqual(mixed.items.map(i => i.owner), [carol])
  s.server = 'https://moved.example'
  s.key = await Secp256k1Keypair.create()
  await s.write({ ...fields, text: 'moved' })
  await listener.handle({ kind: 'account', time_us: 3, did: alice, account: { did: alice, active: true } })
  assert.equal((await one()).value.text, 'moved')
  s.paused = true
  now += 86_400_000
  await listener.round()
  assert.deepEqual(await list(), [])
  assert.equal((await api.list(params(area))).items.length, 2)
  s.paused = false
  await listener.round()
  assert.equal((await list()).length, 1)
  await s.write()
  await listener.round()
  assert.deepEqual(await list(), [])
})

test('only verified deletions break Location continuity across missed reports', { skip: !databaseUrl }, async t => {
  const db = await freshDb('public_continuity')
  t.after(() => db.end())
  const s = await publisher(alice, post, fields)
  const pds = network(s)
  const listener = new PublicListener(db, pds, () => {})
  const api = new PublicItems(db, pds, [])
  const one = () => api.get(params('uri=' + uri))
  await listener.round()
  const location = (await one()).location!
  const edited = { ...fields, createdAt: '2026-12-21T12:00:00Z' }
  await s.write(edited)
  await listener.round()
  assert.equal((await one()).location?.cid, location.cid)

  // Both stream reports are lost. A comparison observes the gap.
  await s.write()
  await listener.round()
  await assert.rejects(one(), { status: 404 })
  await s.write({ ...fields, createdAt: '2026-12-22T12:00:00Z' })
  await listener.round()
  assert.equal((await one()).location, undefined)

  // Removing the Location itself ends the block, even for identical bytes.
  await s.write()
  await s.write(undefined, 'a', locationNsid)
  await listener.round()
  await s.write(fields)
  await s.write(location.value, 'a', locationNsid)
  await listener.round()
  assert.equal((await one()).location?.cid, location.cid)
  assert.equal((await api.list(params(area))).items.length, 1)

  // If neither source saw the gap, the current pair looks like an edit.
  await s.write()
  await s.write(edited)
  await listener.round()
  assert.equal((await one()).location?.cid, location.cid)
})

test('a valid older sidecar keeps community events visible without Locations', { skip: !databaseUrl }, async t => {
  const db = await freshDb('public_witness')
  t.after(() => db.end())
  const s = await publisher(alice, event, { name: 'First', createdAt })
  await s.write(undefined, 'a', locationNsid)
  await s.write({ name: 'Second', createdAt }, 'b')
  const sidecar = (key: string) => sidecarValue(alice, key, geo('1', '2'))
  // The stand-in lists sidecars in insertion order, newest key first here.
  await s.write({ ...sidecar('b'), eventUri: 'invalid' }, 'b', SIDECAR)
  await s.write(sidecar('a'), 'a', SIDECAR)
  const pds = network(s)
  const listener = new PublicListener(db, pds, () => {})
  const api = new PublicItems(db, pds, [])
  const events = async () => (await api.list(params('author=' + alice))).items.map(i => i.uri).sort()
  await listener.round()
  assert.deepEqual(await events(), [address(alice, event), address(alice, event, 'b')])

  // Start with b as the only retained witness, then delete it and its event.
  await s.write(undefined, 'a', SIDECAR)
  await s.write(sidecar('b'), 'b', SIDECAR)
  await listener.round()
  assert.deepEqual((await db.query("select rkey from records where collection=$1 and not deleted",
    ['item:' + SIDECAR])).rows, [{ rkey: 'b' }])
  await s.write(sidecar('a'), 'a', SIDECAR)
  await s.write(undefined, 'b', event)
  await s.write(undefined, 'b', SIDECAR)
  await listener.handle({ ...hint, commit: { ...hint.commit, collection: SIDECAR, rkey: 'b' } })
  assert.deepEqual(await events(), [address(alice, event)])
  assert.equal((await api.get(params('uri=' + address(alice, event)))).value.name, 'First')

  // An invalid edit to the retained sidecar also needs a replacement.
  await s.write({ name: 'Third', createdAt }, 'c')
  await s.write(sidecar('c'), 'c', SIDECAR)
  await s.write({ ...sidecar('a'), eventUri: 'invalid' }, 'a', SIDECAR)
  await listener.handle({ ...hint, commit: { ...hint.commit, collection: SIDECAR } })
  assert.deepEqual(await events(), [address(alice, event), address(alice, event, 'c')])

  // A missing listing alone does not undo the signed witness.
  s.records.delete(SIDECAR + '/c')
  await listener.round(true)
  assert.deepEqual(await events(), [address(alice, event), address(alice, event, 'c')])
})

test('withdrawn public files leave disk on rejection and on periodic pruning', { skip: !databaseUrl }, async t => {
  const db = switchableDb(await freshDb('public_cache'))
  const cache = new FileCache()
  t.after(async () => { cache.close(); await db.end() })
  const s = await publisher(alice, post, fields)
  const pds = network(s)
  const listener = new PublicListener(db, pds, () => {})
  const api = new PublicItems(db, pds, [])
  await listener.round()
  const file = (await api.get(params('uri=' + uri))).files[0].url
  const downloads = t.mock.method(pds, 'blob')
  await cache.read(api, file)
  db.down = true
  await cache.prune()
  await assert.rejects(cache.read(api, file), { status: 503 })
  db.down = false
  await cache.read(api, file)
  assert.equal(downloads.mock.callCount(), 1)
  for (const prune of [true, false]) {
    await s.write()
    await listener.round()
    if (prune) await cache.prune()
    else await assert.rejects(cache.read(api, file), { status: 404 })
    await s.write(fields)
    await listener.round()
    await cache.read(api, file)
  }
  assert.equal(downloads.mock.callCount(), 3)
})

test('key selects a separate source for lists, addresses and cached files', { skip: !databaseUrl }, async t => {
  const db = await freshDb('public_routes')
  t.after(() => db.end())
  let now = Date.now()
  const clock = () => now
  const pds = network(await publisher(alice, post, fields))
  const listener = new PublicListener(db, pds, () => {}, clock)
  await listener.round()
  const key = 'private-key'
  const space = new Space({ key, space: 'fixture', owner: alice, accounts: [alice] }, async () => ({
    writers: new Map([[alice, true]]),
    records: async () => [{ ...path, rkey: 'private', cid: 'private', value: {
      $type: post, text: 'private', createdAt, media: [{ ...image, image: { ...blob, ref: { $link: ref.toString() } } }],
    } }],
    blob: async () => new Response(svg, { headers: { 'content-type': 'image/jpeg' } }),
  }), () => {}, clock)
  await space.refresh()
  const cache = new FileCache()
  const daily = new DailyLimit(100_000, () => {}, clock)
  const deps = {
    db, search: undefined as never, serviceId: 'test', cursorKey: Buffer.alloc(32),
    rateLimitPerMinute: 120, pagingSessionsPerHour: 60, spaces: [space], cache,
    itemMode: 'public' as 'public' | 'off' | undefined, publicItems: new PublicItems(db, pds, [], clock), daily,
  }
  const server = createQueryServer(deps)
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve))
  t.after(() => { server.close(); cache.close() })
  const base = 'http://127.0.0.1:' + (server.address() as AddressInfo).port
  const get = (url: string, token?: string) => fetch(base + url, {
    headers: token ? { authorization: 'Bearer ' + token } : {},
  })
  const list = '/xrpc/app.iriai.proto.queryItems?author=' + alice
  const byUri = '/xrpc/app.iriai.proto.getItem?uri='
  const file = '/files/' + alice + '/' + ref
  for (const route of [list, byUri + uri, file]) assert.equal((await get(route, 'wrong')).status, 401)
  assert.equal((await (await get(list)).json()).items[0].value.text, 'original')
  assert.equal((await (await get(list, key)).json()).items[0].value.text, 'private')
  assert.equal((await get(byUri + uri, key)).status, 404)
  assert.equal((await get(byUri + address(alice, post, 'private'))).status, 404)
  assert.equal((await get(file)).headers.get('content-disposition'), 'attachment')
  assert.equal((await get(file, key)).headers.get('content-type'), 'image/jpeg')
  const listBytes = Buffer.byteLength(JSON.stringify(await deps.publicItems.list(params('author=' + alice))))
  assert.ok(daily.allow(false, 80_000 - listBytes - svg.length))
  assert.equal((await get(file)).status, 503)
  assert.equal((await get(list)).status, 200)
  assert.ok(daily.allow(false, 20_000 - listBytes))
  assert.equal((await get(list)).status, 503)
  assert.equal((await get(list, key)).status, 200)
  assert.equal((await get(file, key)).status, 200)
  now += 86_400_000
  await listener.round()
  assert.equal((await get(list, key)).status, 503)
  assert.equal((await get(list)).status, 200)
  assert.equal((await get(file)).status, 200)
  await space.refresh()
  await db.query("delete from checkpoints where name='items-initial'")
  assert.equal((await get(list)).status, 503)
  assert.equal((await get(list, key)).status, 200)
  deps.itemMode = 'off'
  for (const route of [list, byUri + uri, file]) {
    assert.equal((await get(route)).status, 503)
    assert.equal((await get(route, key)).status, 503)
  }
  deps.itemMode = undefined
  assert.equal((await get(list)).status, 401)
  assert.equal((await get(list, key)).status, 200)
})

test('public cursor survives other publications, including ties', { skip: !databaseUrl }, async t => {
  const db = await freshDb('public_pages')
  t.after(() => db.end())
  const s = await publisher(alice, post, fields)
  await s.write(fields, 'b')
  await s.write(fields, 'c')
  const pds = network(s)
  const listener = new PublicListener(db, pds, () => {})
  await listener.round()
  const api = new PublicItems(db, pds, [])
  const q = params('author=' + alice + '&limit=1')
  const seen = []
  for (const key of ['0', '1', '2']) {
    const page = await api.list(q)
    seen.push(page.items[0].uri)
    await s.write(fields, key)
    await listener.round()
    if (page.cursor) q.set('cursor', page.cursor)
  }
  assert.deepEqual(seen, ['a', 'b', 'c'].map(key => address(alice, post, key)))
})

test('an explicit RepoNotFound hides an account, a generic failure does not', async () => {
  const missing = new PublicPds('', async () => Response.json({ error: 'RepoNotFound' }, { status: 404 }))
  await assert.rejects(missing.head('https://example.test', alice), Inactive)
  const broken = new PublicPds('', async () => Response.json({}, { status: 404 }))
  await assert.rejects(broken.head('https://example.test', alice), /account lookup failed/)
})

test('a fresh cursor on an empty page ends the listing', async () => {
  let count = 0
  const pds = new PublicPds('', async () => Response.json({ records: [], cursor: String(++count) }))
  for await (const _row of pds.list('https://example.test', alice, post)) assert.fail()
  assert.equal(count, 1)
})

test('failed initial comparisons cannot become ready on stream progress alone', { skip: !databaseUrl }, async t => {
  const db = await freshDb('public_initial')
  t.after(() => db.end())
  const s = await publisher(alice, post, fields)
  s.paused = true
  const pds = network(s)
  const listener = new PublicListener(db, pds, () => {})
  await listener.round()
  await db.query("insert into checkpoints(name,cursor) values ('items-stream',$1)", [Date.now()])
  const api = new PublicItems(db, pds, [])
  assert.equal((await api.status()).ready, false)
  s.paused = false
  await listener.round()
  assert.equal((await api.status()).ready, true)
})

test('off and an endless public listing both leave ordinary stream events running', { skip: !databaseUrl }, async t => {
  const db = await freshDb('public_stream')
  const settings = loadSettings({ ROLE: 'ingester', DATABASE_URL: databaseUrl, APPROVED_ACCOUNTS: '' })
  const publisherState = await publisher(alice, post, fields)
  const pds = network(publisherState)
  const api = new PublicItems(db, pds, [])
  const quiet = () => {}
  let wanted: string[] = []
  let send!: (event: { data: string }) => void
  const socket: Socket = {
    addEventListener(type: string, listener: (event: { data: unknown }) => void) {
      if (type === 'message') send = listener
    },
    close() {},
  }
  const listener = new PublicListener(db, pds, quiet)
  function make(items?: PublicListener) {
    return new Ingester(settings, db, new Projector({ db, plcUrl: settings.plcUrl, log: quiet }), quiet, {
      items, openSocket(url) {
        wanted = new URL(url).searchParams.getAll('wantedCollections')
        return socket
      },
    })
  }
  let ingester = make()
  t.after(async () => { await ingester.stop(); await db.end() })
  await ingester.start()
  assert.equal(wanted.length, 2)
  send({ data: JSON.stringify(hint) })
  await ingester.stop()
  assert.equal((await db.query('select * from item_accounts')).rowCount, 0)
  ingester = make(listener)
  await ingester.start()
  assert.equal(wanted.length, 5)
  assert.ok(wanted.includes(post))
  await listener.round()
  assert.equal((await api.get(new URLSearchParams({ uri }))).value.text, 'original')
  let release!: () => void
  const gate = new Promise<void>(resolve => { release = resolve })
  let pages = 0
  const endless = new PublicPds('', async () => {
    await gate
    const rkey = String(1000 - ++pages)
    return Response.json({ records: [{ uri: address(bob, post, rkey), cid: rkey }], cursor: rkey })
  })
  const identity = pds.identity.bind(pds)
  const head = pds.head.bind(pds)
  const list = pds.list.bind(pds)
  pds.identity = did => did === bob ? Promise.resolve({ server: 'https://bob.example', key: 'test' }) : identity(did)
  pds.head = (server, did) => did === bob ? Promise.resolve('3m22222222222') : head(server, did)
  pds.list = async function* (server, did, collection) {
    if (did !== bob) yield* list(server, did, collection)
    else if (collection === post) yield* endless.list(server, did, collection)
  }
  await publisherState.write({ ...fields, text: 'new' })
  const now = Date.now() * 1000
  send({ data: JSON.stringify({ ...hint, did: bob, time_us: now }) })
  send({ data: JSON.stringify({ ...hint, time_us: now + 1 }) })
  send({ data: JSON.stringify({ ...hint, did: carol, time_us: now + 2,
    commit: { ...hint.commit, collection: event, operation: 'create', cid: 'event',
      record: { $type: event, name: 'Meeting', createdAt } } }) })
  try {
    for (let i = 0; i < 200; i++) {
      if (ingester.status.handled === 3 && (await api.get(params('uri=' + uri))).value.text === 'new') break
      await new Promise(resolve => setTimeout(resolve, 10))
    }
    assert.equal(ingester.status.handled, 3)
    assert.equal((await api.get(params('uri=' + uri))).value.text, 'new')
    assert.equal((await db.query('select cid from records where uri=$1', [address(carol, event)])).rows[0].cid, 'event')
  } finally {
    release()
  }
  await ingester.stop()
  assert.equal(pages, 100)
  await listener.round()
  assert.equal(pages, 200)
  assert.equal((await api.status()).ready, true)
})

test('a restored PDS hides nobody, however long the account publishes nothing', { skip: !databaseUrl }, async t => {
  const db = await freshDb('public_restore_quiet')
  t.after(() => db.end())
  let now = Date.now()
  const clock = () => now
  const s = await publisher(alice, post, fields)
  const restore = await s.backup()
  const pds = network(s)
  const listener = new PublicListener(db, pds, () => {}, clock)
  const one = () => new PublicItems(db, pds, [], clock).get(new URLSearchParams({ uri }))
  await s.write({ ...fields, text: 'edit' })
  await listener.round()
  await restore()
  for (let day = 0; day < 3; day++) {
    now += 86_400_000
    await listener.round()
    assert.equal((await one()).value.text, 'edit')
  }
  await s.write({ ...fields, text: 'after' })
  await s.write({ ...fields, text: 'after the restore' })
  await listener.round()
  assert.equal((await one()).value.text, 'after the restore')
})

test('a restored PDS must advance past the signed deletion unless the index itself was lost',
  { skip: !databaseUrl }, async t => {
    const db = await freshDb('public_restore')
    const empty = await freshDb('public_empty')
    t.after(async () => { await db.end(); await empty.end() })
    const s = await publisher(alice, post, fields)
    const restore = await s.backup()
    const pds = network(s)
    const api = new PublicItems(db, pds, [])
    const q = new URLSearchParams({ uri })
    const listener = new PublicListener(db, pds, () => {})
    await listener.round()
    assert.equal((await api.get(q)).value.text, 'original')
    await s.write()
    await listener.round()
    await assert.rejects(api.get(q), { status: 404 })
    await restore()
    const restarted = new PublicListener(db, pds, () => {})
    await restarted.round()
    await assert.rejects(api.get(q), { status: 404 })
    await new PublicListener(empty, pds, () => {}).round()
    assert.equal((await new PublicItems(empty, pds, []).get(q)).value.text, 'original')
    await s.write(fields, 'another')
    await restarted.round()
    assert.equal((await api.get(q)).value.text, 'original')
  })
