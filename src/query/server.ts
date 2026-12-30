import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { readFileSync } from 'node:fs'
import { config, contractsRoot } from '../contracts/contracts.js'
import type { Db } from '../db.js'
import { route } from '../search/control.js'
import { lastScaleCheck } from '../search/scale.js'
import { todayPgP95 } from '../search/stats.js'
import { CHECKPOINT } from '../ingest/ingester.js'
import { readCheckpoint } from '../ingest/store.js'
import { CursorError } from './cursor.js'
import type { Space } from '../space/index.js'
import { queryItems, getItem } from './items.js'
import { sendFile, type FileCache } from './files.js'
import { notReady, type PublicItems } from './public.js'
import { Limits, ItemLimits, DailyLimit } from './limits.js'
import { InvalidRequest, parseEventQuery } from './params.js'
import { XrpcError, getEvent, probeNewSession, queryEvents, type QueryDeps, type Search } from './service.js'

const contracts = JSON.parse(readFileSync(`${contractsRoot}SOURCE.json`, 'utf8')) as { tag: string; sha256: string }
const ACCESS = 'Event queries are open with per-caller limits. Item queries and files require a space key.'

export interface ServerDeps {
  itemMode?: 'off' | 'public'
  publicItems?: PublicItems
  daily?: DailyLimit
  spaces?: Space[]
  cache?: FileCache
  db: Db
  search: Search
  serviceId: string
  cursorKey: Buffer
  rateLimitPerMinute: number
  pagingSessionsPerHour: number
  /** The deployed commit, which health reports; null when it is not known. */
  revision?: string | null
  /** Extra health fields, such as the ingester's live status when it runs in this process. */
  health?: () => Record<string, unknown>
}

function access(mode: ServerDeps['itemMode']) {
  if (mode === 'public') return 'Open events and public items. A valid key selects a space.'
  if (mode === 'off') return 'Open events. Items disabled.'
  return ACCESS
}

export function createQueryServer(deps: ServerDeps) {
  const limits = new Limits(deps.rateLimitPerMinute, deps.pagingSessionsPerHour)
  const itemLimits = new ItemLimits()
  const openLimits = new ItemLimits()
  const daily = deps.daily ?? new DailyLimit()
  const ns = config.namespace

  return createServer(async (req, res) => {
    const url = new URL(req.url ?? '/', 'http://localhost')
    const caller = callerOf(req)
    const file = url.pathname.startsWith('/files/')
    const list = url.pathname === `/xrpc/${ns}.queryItems`
    const itemRoute = file || list || url.pathname === `/xrpc/${ns}.getItem`
    if (itemRoute) {
      res.setHeader('cache-control', 'private, no-store')
      res.setHeader('access-control-allow-origin', '*')
      res.setHeader('access-control-allow-headers', 'Authorization, Range')
    }
    try {
      if (req.method === 'OPTIONS') return send(res, 204, null)
      if (req.method !== 'GET' && req.method !== 'HEAD') throw new XrpcError(405, 'MethodNotSupported', 'use GET')
      switch (url.pathname) {
        case '/':
          return send(res, 200, {
            service: 'Iriai PlaceProto query service',
            methods: [`${ns}.getEvent`, `${ns}.queryEvents`, `${ns}.getItem`, `${ns}.queryItems`],
            contracts: { repository: 'danielATiriai/iriai-proto', ...contracts },
            access: access(deps.itemMode),
            health: '/xrpc/_health',
          })
        case '/health':
        case '/xrpc/_health':
          return send(res, 200, await health(deps))
      }

      if (itemRoute) {
        if (deps.itemMode === 'off') notReady()
        const space = deps.spaces?.find(s => req.headers.authorization === 'Bearer ' + s.config.key)
        const open = req.headers.authorization === undefined && deps.itemMode === 'public'
        if (!space && !open) throw new XrpcError(401, 'AuthRequired', 'app key required')
        const rates = open ? openLimits : itemLimits
        const wait = (file ? rates.files : rates.queries).request(caller)
        if (wait) throw new XrpcError(429, 'RateLimitExceeded', 'slow down', wait)
        if (open && !daily.allow(file)) notReady()
        if (file) {
          const data = await deps.cache!.read(space ?? deps.publicItems!, url.pathname, req.headers.range)
          if (open && !daily.allow(true, req.method === 'HEAD' ? 0 : data.bytes?.length ?? 0)) notReady()
          return sendFile(res, data)
        }
        if (space) return send(res, 200, list ? queryItems(space, url.searchParams) : getItem(space, url.searchParams))
        const body = await (list ? deps.publicItems!.list(url.searchParams) : deps.publicItems!.get(url.searchParams))
        if (!daily.allow(false, req.method === 'HEAD' ? 0 : Buffer.byteLength(JSON.stringify(body)))) notReady()
        return send(res, 200, body)
      }
      const wait = limits.request(caller)
      if (wait > 0) throw new XrpcError(429, 'RateLimitExceeded', 'too many requests; slow down', wait)
      const q: QueryDeps = {
        ...deps,
        sessions: { wait: () => limits.sessionWait(caller), opened: () => limits.sessionOpened(caller) },
      }
      switch (url.pathname) {
        case `/xrpc/${ns}.getEvent`:
          return send(res, 200, await getEvent(q, url.searchParams.get('uri')))
        case `/xrpc/${ns}.queryEvents`:
          return send(res, 200, await queryEvents(q, parseEventQuery(url.searchParams)))
        default:
          throw new XrpcError(404, 'MethodNotImplemented', `no method at ${url.pathname}`)
      }
    } catch (err) {
      if (err instanceof XrpcError) {
        if (err.retryAfter) res.setHeader('retry-after', String(err.retryAfter))
        return send(res, err.status, { error: err.error, message: err.message })
      }
      if (err instanceof InvalidRequest || err instanceof CursorError) {
        return send(res, 400, { error: err.error, message: err.message })
      }
      if (itemRoute) console.error('private request failed')
      else console.error(`${req.method} ${url.pathname} failed:`, err)
      return send(res, 500, { error: 'InternalServerError', message: 'unexpected error' })
    }
  })
}

/** Service health with ingestion freshness (PlaceProto §4); never fails, reports what it can reach. */
async function health(deps: ServerDeps): Promise<Record<string, unknown>> {
  const out: Record<string, unknown> = {
    revision: deps.revision ?? null,
    contracts: contracts.tag,
    namespace: config.namespace,
    collections: [config.communityEventCollection, `${config.namespace}.event`],
    access: access(deps.itemMode),
  }
  try {
    const cp = await readCheckpoint(deps.db, CHECKPOINT)
    const counts = await deps.db.query<{ complete: boolean; reason: string | null; n: string }>(
      'select complete, reason, count(*) as n from index_state group by complete, reason',
    )
    out.ingestion = cp
      ? {
          lastAppliedAt: new Date(cp.cursor / 1000).toISOString(),
          lagSeconds: Math.max(0, Math.round((Date.now() - cp.cursor / 1000) / 1000)),
          checkpointedAt: cp.updatedAt.toISOString(),
        }
      : { lastAppliedAt: null }
    out.sidecars = Object.fromEntries(counts.rows.map((r) => [r.complete ? 'complete' : r.reason ?? 'incomplete', Number(r.n)]))
    const accounts = await deps.db.query<{ inactive: string; awaiting_rebuild: string }>(
      `select count(*) filter (where not active) as inactive,
              count(*) filter (where active and needs_rebuild) as awaiting_rebuild
       from accounts`,
    )
    out.accounts = { inactive: Number(accounts.rows[0].inactive), awaitingRebuild: Number(accounts.rows[0].awaiting_rebuild) }
    const skipped = await deps.db.query<{ n: string }>('select count(*) as n from skipped_events')
    out.skippedEvents = Number(skipped.rows[0].n)
  } catch {
    out.database = 'unavailable'
  }
  // index: what a new session gets right now, by running a first page's own
  // routing steps (spec 5.2, 5.3); search: the state behind that choice.
  const { search } = deps
  try {
    const row = await search.control.refresh()
    out.search = {
      chosen: route(row) ?? null,
      lastServed: search.last ?? null,
      elastic: 'off',
      pgFirstFillDone: row.firstFillDone,
      pgVerified: row.pgVerified,
      comparedAt: row.comparedAt?.toISOString() ?? null,
      comparison: publicNote(row.note),
      p95Ms: await todayPgP95(deps.db).catch(() => null),
      scale: await lastScaleCheck(deps.db).catch(() => null),
    }
  } catch {
    out.search = { unavailable: true }
  }
  out.index = await probeNewSession(search)
  if (deps.publicItems) {
    const state = await deps.publicItems.health().catch(() => ({ ready: false }))
    out.publicItems = { ...state, enabled: deps.itemMode === 'public' }
  }
  const active = deps.spaces?.filter(s => s.config.accounts.length)
  if (active?.length) out.spaces = active.map(s => s.health())
  return { ...out, ...(deps.health?.() ?? {}) }
}

/** A comparison note for public health: an identifier an older version wrote into it is replaced. */
export function publicNote(note: string | null): string | null {
  return note && note.replace(/(at|did):[^\s,;)]+/g, '[id]')
}

/**
 * The caller's address as Railway's edge reports it in X-Real-IP, else the
 * socket address. Not X-Forwarded-For, whose first hop a client can write
 * itself. query.iriai.app is DNS-only on Cloudflare, so the edge sees callers
 * directly; proxying it through Cloudflare would make every caller one of
 * Cloudflare's addresses here.
 */
function callerOf(req: IncomingMessage): string {
  const real = req.headers['x-real-ip']
  return (Array.isArray(real) ? real[0] : real)?.trim() || req.socket.remoteAddress || 'unknown'
}

function send(res: ServerResponse, status: number, body: unknown): void {
  res.statusCode = status
  res.setHeader('access-control-allow-origin', '*')
  res.setHeader('access-control-allow-methods', 'GET, HEAD, OPTIONS')
  if (!res.hasHeader('cache-control')) res.setHeader('cache-control', 'no-store')
  if (body === null) return void res.end()
  res.setHeader('content-type', 'application/json; charset=utf-8')
  res.end(JSON.stringify(body))
}
