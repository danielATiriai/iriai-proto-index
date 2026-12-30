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
