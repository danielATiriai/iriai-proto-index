import { describe, it } from 'node:test'
import assert from 'node:assert/strict'
import { randomBytes } from 'node:crypto'
import { ABSOLUTE_MS, IDLE_MS, CursorError, bindingHash, decodeCursor, encodeCursor } from '../src/query/cursor.js'
import { bindingOf, parseEventQuery } from '../src/query/params.js'
import { queryEvents } from '../src/query/service.js'
import { loadSettings } from '../src/settings.js'

const key = randomBytes(32)
const expect = { svc: 'query.iriai.app', bind: 'b1' }
const t0 = 1_800_000_000_000
const state = { ...expect, pit: 'pit-id', after: [12.5, 'at://x'], created: t0, issued: t0 }

function code(fn: () => unknown): string {
  try {
    fn()
  } catch (err) {
    if (err instanceof CursorError) return err.error
    throw err
  }
  return 'ok'
}

describe('cursors', () => {
  it('round-trip and are URL-safe', () => {
    const token = encodeCursor(state, key)
    assert.match(token, /^[A-Za-z0-9_-]+$/)
    assert.deepEqual(decodeCursor(token, key, expect, t0 + 1000), state)
  })

  it('are InvalidCursor when tampered, foreign or bound to other parameters', () => {
    const token = encodeCursor(state, key)
    const flipped = token.slice(0, -2) + (token.at(-2) === 'A' ? 'B' : 'A') + token.at(-1)
    assert.equal(code(() => decodeCursor(flipped, key, expect, t0)), 'InvalidCursor')
    assert.equal(code(() => decodeCursor('not-a-cursor', key, expect, t0)), 'InvalidCursor')
    assert.equal(code(() => decodeCursor(token, randomBytes(32), expect, t0)), 'InvalidCursor')
    assert.equal(code(() => decodeCursor(token, key, { ...expect, bind: 'b2' }, t0)), 'InvalidCursor')
    assert.equal(code(() => decodeCursor(token, key, { ...expect, svc: 'other' }, t0)), 'InvalidCursor')
  })

  it('from another SERVICE_ID or key are InvalidCursor in queryEvents', async () => {
    const env = { DATABASE_URL: 'postgres://db', ROLE: 'query', CURSOR_KEY: key.toString('base64') }
    const production = loadSettings(env)
    const params = { sort: 'startsAt' }
    const bind = bindingHash(bindingOf(parseEventQuery(new URLSearchParams(params))))
    const now = Date.now()
    const cursor = encodeCursor({ svc: production.serviceId, bind, be: 'postgres', pit: '1', after: [], created: now, issued: now }, production.cursorKey)
    const q = parseEventQuery(new URLSearchParams({ ...params, cursor }))
    // The page after an accepted cursor is empty, and nothing is stored.
    const search = { postgres: { page: async () => ({ hits: [], snapshot: '1' }), closeSnapshot: async () => {} } } as never
    const ask = (s: { serviceId: string; cursorKey: Buffer }) =>
      queryEvents({ db: undefined as never, search, serviceId: s.serviceId, cursorKey: s.cursorKey }, q, now)
    const invalid = (err: unknown) => err instanceof CursorError && err.error === 'InvalidCursor'

    assert.deepEqual(await ask(production), { events: [] })
    await assert.rejects(ask(loadSettings({ ...env, SERVICE_ID: 'query.staging.iriai.app' })), invalid)
    await assert.rejects(ask(loadSettings({ ...env, CURSOR_KEY: randomBytes(32).toString('base64') })), invalid)
  })

  it('expire after 15 idle minutes or one hour, whichever is first', () => {
    assert.equal(code(() => decodeCursor(encodeCursor(state, key), key, expect, t0 + IDLE_MS + 1)), 'CursorExpired')
    const renewed = { ...state, issued: t0 + ABSOLUTE_MS - 1000 }
    assert.equal(code(() => decodeCursor(encodeCursor(renewed, key), key, expect, t0 + ABSOLUTE_MS - 500)), 'ok')
    assert.equal(code(() => decodeCursor(encodeCursor(renewed, key), key, expect, t0 + ABSOLUTE_MS + 1)), 'CursorExpired')
  })
})
