import { createHash } from 'node:crypto'
import type { Db } from '../db.js'
import { types, type Item } from '../space/records.js'
import { itemAddress, parseItems } from './items.js'
import { InvalidRequest } from './params.js'
import { XrpcError } from './service.js'
import type { PublicPds } from '../public/pds.js'
import { parseRecordAddress } from '../contracts/items/facets.js'

export function notReady(): never {
  throw new XrpcError(503, 'NotReady', 'public items unavailable')
}

function after(cursor: string, binding: string) {
  try {
    const [filter, order, uri] = JSON.parse(Buffer.from(cursor, 'base64url').toString())
    if (filter === binding && (order === null || Number.isFinite(order)) && parseRecordAddress(uri))
      return [order ?? Infinity, uri] as const
  } catch { /* malformed cursor */ }
  throw new InvalidRequest('invalid item cursor')
}

const visible = `from items i join item_accounts a using(did)
  where not inactive and checked_at > $1 and did <> all($2::text[]) and uri <> all($2::text[])`

export class PublicItems {
  constructor(private db: Db, private pds: PublicPds, private hidden: string[], private now = Date.now) {}

  private filters() {
    return [new Date(this.now() - 86_400_000), this.hidden]
  }

  async status() {
    const { rows } = await this.db.query<{ name: string; cursor: string }>(`select name,cursor from checkpoints
      where name in ('items-initial','items-check','items-stream')`)
    const marks = new Map(rows.map(r => [r.name, Number(r.cursor)]))
    const latest = Math.max(marks.get('items-check') ?? 0, marks.get('items-stream') ?? 0)
    return {
      ready: marks.has('items-initial') && (marks.has('items-check') || marks.has('items-stream')) &&
        this.now() - latest < 3_600_000,
      checkedAt: new Date(latest).toISOString(),
    }
  }

  async health() {
    const status = await this.status()
    const { rows } = await this.db.query(`select did,capped,inactive,checked_at as "checkedAt"
      from item_accounts where did <> all($1::text[]) order by did`, [this.hidden])
    return { ...status, accounts: rows }
  }

  private async check(authors?: string[]) {
    const { ready, checkedAt } = await this.status().catch(notReady)
    if (!ready) notReady()
    if (authors) {
      const { rows } = await this.db.query('select did from item_accounts where inactive and did=any($1)', [authors])
      if (authors.every(did => this.hidden.includes(did) || rows.some(row => row.did === did)))
        throw new XrpcError(403, 'AccountNotServed', 'account not served')
    }
    return checkedAt
  }

  async get(params: URLSearchParams): Promise<Item> {
    const { uri, owner } = itemAddress(params)
    await this.check([owner])
    const { rows } = await this.db.query('select doc ' + visible + ' and uri=$3', [...this.filters(), uri])
    if (!rows.length) throw new XrpcError(404, 'ItemNotFound', 'item unavailable')
    return rows[0].doc
  }

  async file(owner: string, cid: string) {
    await this.check([owner])
    const { rowCount } = await this.db.query(`select 1 ${visible} and did=$3 and doc->'files' @> $4::jsonb limit 1`,
      [...this.filters(), owner, JSON.stringify([{ cid }])])
    if (!rowCount) throw new XrpcError(404, 'FileNotFound', 'file unavailable')
    return this.pds
  }

  async list(params: URLSearchParams) {
    const { cursor, limit, ...q } = parseItems({ table: types }, params)
    const checkedAt = await this.check(q.author)
    const binding = createHash('sha256').update(JSON.stringify(q)).digest('base64url')
    const args: unknown[] = this.filters()
    const bind = (x: unknown) => '$' + args.push(x)
    const filters = []
    if (q.author) filters.push('did=any(' + bind(q.author) + ')')
    if (q.kinds.length) filters.push('kind=any(' + bind(q.kinds) + ')')
    if (q.endingAfter !== undefined) filters.push('(ends is null or ends >= ' + bind(q.endingAfter) + ')')
    if (q.box) {
      const { south, north, west, east } = q.box
      filters.push(`lat between ${bind(south)} and ${bind(north)}`,
        `(lon >= ${bind(west)} ${west < east ? 'and' : 'or'} lon <= ${bind(east)})`)
    }
    const distance = q.radiusMeters || q.sort === 'distance'
      ? `arc_m(lat,lon,${bind(q.latitude)},${bind(q.longitude)})` : ''
    if (q.radiusMeters) {
      const span = q.radiusMeters / 111195
      filters.push(`lat between ${bind(q.latitude! - span)} and ${bind(q.latitude! + span)}`,
        distance + ' <= ' + bind(q.radiusMeters))
    }
    const sort = q.sort === 'distance' ? distance : q.sort === 'start' ? 'starts' : '-created'
    const rank = `coalesce(${sort},'Infinity'::float8)`
    if (cursor) {
      const [order, uri] = after(cursor, binding)
      filters.push(`(${rank},uri) > (${bind(order)}::float8,${bind(uri)}::text)`)
    }
    const { rows } = await this.db.query<{ doc: Item; position: number }>(
      `select doc,${rank} as position ${visible} and ${filters.join(' and ')}
       order by position,uri limit ${bind(limit + 1)}`, args)
    const last = rows[limit - 1]
    return {
      checkedAt, items: rows.slice(0, limit).map(r => r.doc),
      ...(rows.length > limit && {
        cursor: Buffer.from(JSON.stringify([binding, last.position, last.doc.uri])).toString('base64url'),
      }),
    }
  }
}
