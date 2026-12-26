import { after, before, describe, it } from 'node:test'
import assert from 'node:assert/strict'
import type { AddressInfo } from 'node:net'
import type { Server } from 'node:http'
import { randomBytes } from 'node:crypto'
import type { Db } from '../src/db.js'
import { createQueryServer, publicNote } from '../src/query/server.js'
import type { Search } from '../src/query/service.js'
import { loadSettings } from '../src/settings.js'

/** The health report of a query service started with these variables, over a stubbed database and index. */
async function healthWith(env: Record<string, string>): Promise<Record<string, unknown>> {
  const db = {
    query: async (text: string) => {
      if (text.includes('from index_state')) return { rows: [{ complete: true, reason: null, n: '3' }] }
      if (text.includes('from accounts')) return { rows: [{ inactive: '0', awaiting_rebuild: '0' }] }
      if (text.includes('from skipped_events')) return { rows: [{ n: '0' }] }
      return { rows: [] }
    },
  } as unknown as Db
  const row = { generation: '1', firstFillDone: true, pgVerified: true, comparedAt: null, note: null, checkedBy: 1 }
  const search = { control: { refresh: async () => row }, postgres: { name: 'postgres', count: async () => 3 } } as unknown as Search
  const settings = loadSettings({ DATABASE_URL: 'postgres://db', ROLE: 'query', CURSOR_KEY: randomBytes(32).toString('base64'), ...env })
  const server = createQueryServer({ ...settings, db, search })
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r))
  try {
    const res = await fetch(`http://127.0.0.1:${(server.address() as AddressInfo).port}/xrpc/_health`)
    assert.equal(res.status, 200)
    return (await res.json()) as Record<string, unknown>
  } finally {
    await new Promise<void>((r) => server.close(() => r()))
  }
}

describe('query server', () => {
  let server: Server
  let base: string

  before(async () => {
    // Requests here fail validation before reaching Postgres or Elasticsearch.
    server = createQueryServer({
      db: undefined as never,
      search: undefined as never,
      serviceId: 'test',
      cursorKey: randomBytes(32),
      rateLimitPerMinute: 1,
      pagingSessionsPerHour: 1,
    })
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r))
    base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`
  })
  after(() => new Promise<void>((r) => server.close(() => r())))

  it("limits callers by the address Railway's edge reports, not one the client puts in X-Forwarded-For", async () => {
    const get = (realIp: string, forwarded: string) =>
      fetch(`${base}/xrpc/app.iriai.proto.getEvent`, { headers: { 'x-real-ip': realIp, 'x-forwarded-for': forwarded } })
    assert.equal((await get('203.0.113.7', '198.51.100.1')).status, 400)
    const limited = await get('203.0.113.7', '198.51.100.2')
    assert.equal(limited.status, 429)
    assert.equal(((await limited.json()) as { error: string }).error, 'RateLimitExceeded')
    assert.ok(Number(limited.headers.get('retry-after')) > 0)
    assert.equal((await get('203.0.113.8', '198.51.100.2')).status, 400)
  })

  it('reports the commit Railway deployed in health, and null without it with the rest unchanged', async () => {
    const commit = 'c'.repeat(40)
    const { revision, ...rest } = await healthWith({ RAILWAY_GIT_COMMIT_SHA: commit })
    assert.equal(revision, commit)
    const local = await healthWith({})
    assert.deepEqual(local.index, { ok: true, backend: 'postgres', events: 3 })
    assert.deepEqual(local.sidecars, { complete: 3 })
    // Last: a strict deepEqual narrows `local` to the type of what it is compared with.
    assert.deepEqual(local, { revision: null, ...rest })
  })

  it('shows no identifier from an older version\'s comparison note in public health', () => {
    const old = 'did not match today\'s index: only in Postgres at://did:plc:abc/app.iriai.proto.event/3k1, at://did:plc:def/app.iriai.proto.event/3k2; different did:plc:xyz'
    const shown = publicNote(old)!
    assert.doesNotMatch(shown, /at:\/\/|did:plc/)
    assert.match(shown, /only in Postgres \[id\], \[id\]/)
    assert.equal(publicNote('matched stored records: 3 documents'), 'matched stored records: 3 documents')
    assert.equal(publicNote(null), null)
  })
})
