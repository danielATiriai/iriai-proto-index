import { after, before, beforeEach, describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { createServer, type Server } from 'node:http'
import type { AddressInfo } from 'node:net'
import { fileURLToPath } from 'node:url'
import { fakeNetwork, type FakeNetwork } from './support.js'

// The live check, run as a process against local fakes only: one server for
// the query service, and one for the PLC directory and the steward's PDS.
const SCRIPT = fileURLToPath(new URL('../../scripts/acceptance.mjs', import.meta.url))
const STEWARD = 'did:plc:steward'
const COMMIT = 'a'.repeat(40)
const OTHER = 'b'.repeat(40)

/** Six events, so each listing takes two pages: nearest first here, and the nearest starts last. */
const EVENTS = [0, 1, 2, 3, 4, 5].map((i) => ({
  uri: `at://${STEWARD}/app.iriai.proto.event/${i}`,
  event: { name: `Event ${i}`, startsAt: `2026-10-${20 - i}T18:00:00.000Z` },
  location: { $type: 'community.lexicon.location.geo', latitude: `${37.785054 + i / 100}`, longitude: '-122.429827' },
}))

describe('the live check (scripts/acceptance.mjs)', () => {
  let net: FakeNetwork
  let service: Server
  let base: string
  let requests: number
  let health: Record<string, unknown>

  before(async () => {
    net = await fakeNetwork()
    for (const e of EVENTS) net.records.set(e.uri, { cid: 'cid', value: {} })
    service = createServer((req, res) => {
      requests++
      const url = new URL(req.url ?? '/', 'http://x')
      const q = url.searchParams
      const json = (status: number, body: unknown) => {
        res.writeHead(status, { 'content-type': 'application/json' })
        res.end(JSON.stringify(body))
      }
      switch (url.pathname) {
        case '/xrpc/app.iriai.proto.queryEvents': {
          const sorted = q.get('sort') === 'startsAt' ? [...EVENTS].reverse() : EVENTS
          const from = Number(q.get('cursor') ?? 0)
          const to = from + Number(q.get('limit'))
          return json(200, { events: sorted.slice(from, to), ...(to < sorted.length ? { cursor: String(to) } : {}) })
        }
        case '/xrpc/app.iriai.proto.getEvent':
          return json(200, { value: EVENTS.find((e) => e.uri === q.get('uri')) })
        case '/xrpc/app.iriai.proto.queryItems':
          assert.equal(req.headers.authorization, undefined)
          return json(200, { items: [] })
        case '/xrpc/_health':
          return json(200, health)
      }
      json(404, { error: 'MethodNotImplemented' })
    })
    await new Promise<void>((r) => service.listen(0, '127.0.0.1', r))
    base = `http://127.0.0.1:${(service.address() as AddressInfo).port}`
  })
  after(async () => {
    await new Promise<void>((r) => service.close(() => r()))
    await net.close()
  })
  beforeEach(() => {
    requests = 0
    health = { revision: COMMIT, index: { ok: true, backend: 'postgres' }, ingestion: { lagSeconds: 2 } }
  })

  /** Runs the script with only the fakes' addresses; `failed` lists the checks that failed. */
  function run(...args: string[]): Promise<{ code: number | null; output: string; failed: string[] }> {
    return new Promise((resolve, reject) => {
      const child = spawn(process.execPath, [SCRIPT, ...args], { env: { QUERY_URL: base, PLC_URL: net.url, STEWARD_DID: STEWARD } })
      let output = ''
      child.stdout.setEncoding('utf8').on('data', (d: string) => (output += d))
      child.stderr.setEncoding('utf8').on('data', (d: string) => (output += d))
      child.on('error', reject)
      child.on('close', (code) => {
        const failed = output.split('\n').filter((l) => l.startsWith('✗ ')).map((l) => l.slice(2))
        resolve({ code, output, failed })
      })
    })
  }

  it('passes when the service runs the expected commit and keeps up with the stream', async () => {
    const r = await run(base, '--commit', COMMIT)
    assert.equal(r.code, 0, r.output)
    assert.match(r.output, /All checks passed/)
    assert.ok(r.output.includes(`✓ revision is ${COMMIT} (expected ${COMMIT})`), r.output)
  })

  for (const [name, revision] of [[OTHER, OTHER], ['null', null], ['missing', undefined]] as const) {
    it(`fails and names both commits when revision is ${revision === OTHER ? 'another commit' : name}`, async () => {
      health.revision = revision // undefined leaves the field out of the JSON
      const r = await run(base, '--commit', COMMIT)
      assert.equal(r.code, 1, r.output)
      assert.deepEqual(r.failed, [`revision is ${name} (expected ${COMMIT})`])
    })

    it(`without an expected commit only prints revision when it is ${revision === OTHER ? 'a commit' : name}`, async () => {
      health.revision = revision
      const r = await run(base)
      assert.equal(r.code, 0, r.output)
      assert.ok(r.output.includes(`  revision: ${name}\n`), r.output)
    })
  }

  it('requires a fresh read for each enabled space', async () => {
    health.spaces = [{ checkedAt: new Date().toISOString() }]
    assert.equal((await run(base)).code, 0)
    health.spaces = [{ checkedAt: new Date().toISOString() }, { checkedAt: new Date(Date.now() - 120000).toISOString() }]
    assert.equal((await run(base)).code, 1)
  })

  it('accepts an empty public list only with a current public reader', async () => {
    const state = { enabled: true, ready: true, checkedAt: new Date().toISOString(), accounts: [] }
    health.publicItems = state
    const result = await run(base)
    assert.equal(result.code, 0, result.output)
    assert.match(result.output, /public list contains only public authors/)
    state.ready = false
    assert.equal((await run(base)).code, 1)
  })

  it('passes at a lag of 300 seconds and fails at 301', async () => {
    health.ingestion = { lagSeconds: 300 }
    const at = await run(base)
    assert.equal(at.code, 0, at.output)
    health.ingestion = { lagSeconds: 301 }
    const over = await run(base)
    assert.equal(over.code, 1, over.output)
    assert.deepEqual(over.failed, ['ingestion.lagSeconds is 301 (at most 300)'])
  })

  for (const [name, ingestion, shown] of [
    ['null', { lagSeconds: null }, 'null'],
    // What health reports when the ingester never started, and when Postgres is down.
    ['missing', { lastAppliedAt: null }, 'missing'],
    ['missing with the whole ingestion report', undefined, 'missing'],
  ] as const) {
    it(`fails and says so when the lag is ${name}`, async () => {
      health.ingestion = ingestion
      const r = await run(base)
      assert.equal(r.code, 1, r.output)
      assert.deepEqual(r.failed, [`ingestion.lagSeconds is ${shown} (at most 300)`])
    })
  }

  it('refuses an empty or absent commit, a stray argument and an unknown option before asking anything', async () => {
    for (const args of [['--commit', ''], ['--commit'], [COMMIT], ['--comit', COMMIT]]) {
      const r = await run(base, ...args)
      assert.equal(r.code, 2, r.output)
      assert.match(r.output, /usage: /)
    }
    assert.equal(requests, 0)
  })
})
