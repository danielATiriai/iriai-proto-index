import { test } from 'node:test'
import assert from 'node:assert/strict'
import { databaseUrl, freshDb } from './support.js'
import { PublicPds, type Path } from '../src/public/pds.js'
import { PublicListener } from '../src/public/listener.js'
import { PublicItems } from '../src/query/public.js'
import { types } from '../src/space/records.js'
import { locationNsid } from '../src/contracts/items/contracts.js'

const post = types[0].collection
const rev = '3m22222222222'
const identity = { server: 'https://test.example', key: 'test' }
const quiet = () => {}

test('per-account cap keeps the highest 5000 keys and matching Locations', { skip: !databaseUrl }, async t => {
  const db = await freshDb('public_cap')
  t.after(() => db.end())
  const did = 'did:plc:many'
  let proofs = 0
  let listed = 0
  class Many extends PublicPds {
    async *discover() { yield did }
    async identity() { return identity }
    async head() { return rev }
    async *list(_server: string, _did: string, collection: string) {
      if (collection !== post && collection !== locationNsid) return
      for (let n = 5000; n >= 0; n--) {
        const rkey = String(n).padStart(4, '0')
        listed++
        yield { collection, rkey, cid: rkey }
      }
    }
    async proof(_id: typeof identity, _did: string, { collection, rkey }: Path) {
      proofs++
      assert.notEqual(rkey, '0000')
      const value = collection === post ? { $type: post, createdAt: '2026-01-01T00:00:00Z' }
        : { $type: locationNsid, subject: 'at://' + did + '/' + post + '/' + rkey }
      return { collection, rkey, cid: rkey, rev, value }
    }
  }
  const listener = new PublicListener(db, new Many(''), quiet)
  await listener.round()
  assert.equal(listed, 10001)
  assert.equal(proofs, 10000)
  assert.equal((await db.query("select count(*)::int as n from records where did=$1", [did])).rows[0].n, 10000)
  const { rows } = await db.query("select uri from items where doc ? 'location' order by uri")
  assert.equal(rows.length, 5000)
  assert.ok(rows[0].uri.endsWith('/0001'))
  assert.ok(rows[4999].uri.endsWith('/5000'))
  const health = await new PublicItems(db, new PublicPds(''), []).health()
  assert.equal(health.accounts[0].capped, true)
})

test('a failed proof can resume at the same signed revision without publishing partial results',
  { skip: !databaseUrl }, async t => {
    const db = await freshDb('public_resume')
    t.after(() => db.end())
    let proofs = 0
    class Interrupted extends PublicPds {
      async *discover() { yield 'did:plc:retry' }
      async identity() { return identity }
      async head() { return rev }
      async *list(_server: string, _did: string, collection: string) {
        if (collection !== post) return
        for (const rkey of ['c', 'b', 'a']) yield { collection, rkey, cid: rkey }
      }
      async proof(_id: typeof identity, _did: string, { collection, rkey }: Path) {
        if (++proofs === 3) throw new Error('timeout')
        return { collection, rkey, cid: rkey, rev, value: { $type: post, createdAt: '2026-01-01T00:00:00Z' } }
      }
    }
    const listener = new PublicListener(db, new Interrupted(''), quiet)
    await listener.round()
    assert.equal((await db.query('select * from records')).rowCount, 0)
    await listener.round()
    assert.equal(proofs, 4)
    assert.equal((await db.query('select * from items')).rowCount, 3)
  })

test('time area query and five-minute round with 50000 items and 1000 accounts', { skip: !databaseUrl }, async t => {
  const db = await freshDb('public_size')
  t.after(() => db.end())
  let heads = 0
  class StandIn extends PublicPds {
    async *discover(): AsyncGenerator<string> {}
    async identity() { return identity }
    async head() { heads++; return rev }
    async *list(): AsyncGenerator<{ collection: string; rkey: string; cid: string }> {
      throw new Error('unexpected comparison')
    }
  }
  const pds = new StandIn('')
  const listener = new PublicListener(db, pds, quiet)
  const api = new PublicItems(db, pds, [])
  // Start before the accounts are known to exercise the unchanged-head path.
  await listener.round()
  await db.query(`insert into item_accounts(did,server,signing_key,rev,compared,checked_at)
    select 'did:plc:'||n,$1,$2,$3,$3,now() from generate_series(1,1000) n`, [identity.server, identity.key, rev])
  await db.query(`insert into items(uri,did,kind,doc,lat,lon)
    select 'at://'||did||'/'||$1||'/'||n,did,'post',jsonb_build_object('owner',did),1,2
    from item_accounts cross join generate_series(1,50) n`, [post])
  heads = 0
  const start = performance.now()
  await listener.round()
  const checked = performance.now()
  assert.equal(heads, 1000)
  const page = await api.list(new URLSearchParams('latitude=1&longitude=2&radiusMeters=1000'))
  const end = performance.now()
  assert.equal(page.items.length, 50)
  t.diagnostic('50000 items, 1000 accounts: area ' + (end - checked).toFixed(1) + ' ms, round ' + (checked - start).toFixed(1) + ' ms')
})

test('refresh bounds oversized values before the next batch and still updates other accounts',
  { skip: !databaseUrl }, async t => {
    const db = await freshDb('public_bytes')
    t.after(() => db.end())
    const large = 'did:plc:large'
    const small = 'did:plc:small'
    let current = rev
    let unchecked = 0
    let peak = 0
    let locationRows = 0
    class Large extends PublicPds {
      async *discover() { yield large; yield small }
      async identity() { return identity }
      async head() { return current }
      async *list(_server: string, did: string, collection: string) {
        if (collection === locationNsid && did === large) {
          // Already below the last item. No more Locations can match.
          locationRows++
          yield { collection, rkey: '0000', cid: 'location' }
          throw new Error('read past lowest key')
        }
        if (collection !== post) return
        for (let i = did === large ? 320 : 1; i > 0; i--) {
          const rkey = String(i).padStart(4, '0')
          yield { collection, rkey, cid: current + rkey }
        }
      }
      async proof(_id: typeof identity, did: string, { collection, rkey }: Path) {
        const base = { collection, rkey, rev: current, cid: current + rkey }
        const value = { $type: post, createdAt: '2026-01-01T00:00:00Z', text: current }
        if (collection === locationNsid) return { ...base, cid: null, value: null }
        if (did === small) return { ...base, value }
        if (rkey === '0320') return { ...base, value: { ...value, extension: { bad: 'a\0b' } } }
        if (Number(rkey) > 300) {
          peak = Math.max(peak, ++unchecked)
          let checked = false
          const padding = 'x'.repeat(4_000_000)
          return { ...base, value: { ...value, get extension() {
            if (!checked) unchecked--
            checked = true
            return padding
          } } }
        }
        return { ...base, value: { ...value, extension: 'é'.repeat(30_000) } }
      }
    }
    const listener = new PublicListener(db, new Large(''), quiet)
    await listener.round()
    assert.ok(peak > 0 && peak <= 5)
    assert.equal(unchecked, 0)
    assert.equal(locationRows, 1)
    const { rows: [stats] } = await db.query(`select count(*)::int as n, max(rkey) as newest,
      sum(octet_length(value::text))::int as bytes from records where did=$1`, [large])
    assert.ok(stats.n > 250 && stats.n < 300)
    assert.equal(stats.newest, '0300')
    assert.ok(stats.bytes <= 16_000_000)
    assert.equal((await db.query('select count(*)::int as n from items where did=$1', [large])).rows[0].n, stats.n)
    assert.equal((await db.query('select capped from item_accounts where did=$1', [large])).rows[0].capped, true)
    // A previously blocked Location is now missing from the listing.
    await db.query('update item_accounts set blocked=$2 where did=$1',
      [large, JSON.stringify({ ['at://' + large + '/' + post + '/0001']: 'old' })])
    current = '3m22222222223'
    await listener.round()
    assert.equal(locationRows, 2)
    assert.deepEqual((await db.query('select blocked from item_accounts where did=$1', [large])).rows[0].blocked, {})
    assert.equal((await db.query("select doc->'value'->>'text' as text from items where did=$1", [small])).rows[0].text, current)
    assert.equal((await db.query('select compared from item_accounts where did=$1', [large])).rows[0].compared, current)
  })

test('shutdown drains active comparisons without starting more accounts', { skip: !databaseUrl }, async t => {
  const db = await freshDb('public_stop')
  t.after(() => db.end())
  let release!: () => void
  let signal!: () => void
  const gate = new Promise<void>(resolve => { release = resolve })
  const ready = new Promise<void>(resolve => { signal = resolve })
  let started = 0
  class Waiting extends PublicPds {
    async *discover() {
      for (let i = 0; i < 25; i++) yield 'did:plc:waiting' + i
    }
    async identity() {
      if (++started === 10) signal()
      await gate
      return identity
    }
    async head() { return rev }
    async *list(): AsyncGenerator<{ collection: string; rkey: string; cid: string }> {}
  }
  const listener = new PublicListener(db, new Waiting(''), quiet)
  const round = listener.round()
  await ready
  const stopping = listener.stop()
  release()
  await Promise.all([round, stopping])
  assert.equal(started, 10)
  assert.equal((await db.query("select 1 from checkpoints where name='items-initial'")).rowCount, 0)
})
