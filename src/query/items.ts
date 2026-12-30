import { createHash } from 'node:crypto'
import { isValidDatetime } from '@atproto/syntax'
import { parseRecordAddress } from '../contracts/items/facets.js'
import { resolveLocation } from '../contracts/items/location.js'
import type { Space } from '../space/index.js'
import type { Item } from '../space/records.js'
import { InvalidRequest, parseEventQuery, type EventQuery } from './params.js'
import { XrpcError } from './service.js'

function invalid(): never {
  throw new InvalidRequest('invalid item request')
}

export function itemAddress(params: URLSearchParams) {
  const uri = params.get('uri')
  if (!uri || params.size !== 1) return invalid()
  const address = parseRecordAddress(uri)
  if (!address) return invalid()
  return { uri, owner: address.repo }
}

export function getItem(space: Space, params: URLSearchParams) {
  const { uri, owner } = itemAddress(params)
  space.check([owner])
  const item = space.items.get(uri)
  if (!item) throw new XrpcError(404, 'ItemNotFound', 'item unavailable')
  return item
}

const allowed = new Set(['latitude', 'longitude', 'radiusMeters', 'west', 'east', 'south', 'north',
  'author', 'kind', 'endingAfter', 'sort', 'limit', 'cursor'])

export function parseItems(space: Pick<Space, 'table'>, params: URLSearchParams) {
  for (const name of params.keys()) if (!allowed.has(name)) invalid()
  for (const name of ['sort', 'endingAfter', 'cursor']) if (params.getAll(name).length > 1) invalid()
  const kinds = [...new Set(params.getAll('kind'))].sort()
  if (kinds.some(k => !space.table.some(t => t.kind === k))) invalid()
  const sort = params.get('sort') ?? (kinds.length === 1 && kinds[0] === 'event' ? 'start' : 'newest')
  if (!['start', 'newest', 'distance'].includes(sort)) invalid()
  const end = params.get('endingAfter')
  if (end !== null && !isValidDatetime(end)) invalid()
  const common = new URLSearchParams(params)
  if (sort !== 'distance') common.delete('sort')
  let q: EventQuery
  try {
    q = parseEventQuery(common)
  } catch {
    return invalid()
  }
  if ((!q.radiusMeters && !q.box && !q.author) || (params.has('cursor') && !q.cursor)) invalid()
  return { ...q, sort, kinds, endingAfter: end === null ? undefined : Date.parse(end) }
}

type Filters = Omit<ReturnType<typeof parseItems>, 'cursor' | 'limit'>

function distance(q: Filters, lat: number, lon: number) {
  const r = Math.PI / 180
  const a = Math.sin((lat - q.latitude!) * r / 2) ** 2 +
    Math.cos(q.latitude! * r) * Math.cos(lat * r) * Math.sin((lon - q.longitude!) * r / 2) ** 2
  return 2 * 6371008.7714 * Math.asin(Math.sqrt(Math.min(1, a)))
}

function rank(item: Item, q: Filters, time: string) {
  if (q.author && !q.author.includes(item.owner)) return
  if (q.kinds.length && !q.kinds.includes(item.kind)) return
  const { value } = item
  const start = item.kind === 'event' && value.startsAt ? Date.parse(String(value.startsAt)) : Infinity
  if (q.endingAfter !== undefined && start !== Infinity &&
      (value.endsAt ? Date.parse(String(value.endsAt)) : start) < q.endingAfter) return
  let meters = Infinity
  if (q.box || q.radiusMeters || q.sort === 'distance') {
    const point = resolveLocation(item.location?.value.location)
    if (point.status === 'resolved') {
      const { latitude: lat, longitude: lon } = point
      if (q.box) {
        const { west, east, south, north } = q.box
        const inside = west < east ? lon >= west && lon <= east : lon >= west || lon <= east
        if (lat < south || lat > north || !inside) return
      }
      if (q.latitude !== undefined) meters = distance(q, lat, lon)
      if (q.radiusMeters && meters > q.radiusMeters) return
    } else if (q.box || q.radiusMeters) return
  }
  if (q.sort === 'distance') return meters
  if (q.sort === 'start') return start
  return value[time] ? -Date.parse(String(value[time])) : Infinity
}

export function queryItems(space: Space, params: URLSearchParams) {
  const { cursor, limit, ...q } = parseItems(space, params)
  const checkedAt = space.check(q.author)
  const binding = createHash('sha256').update(JSON.stringify(q)).digest('base64url')
  let offset = 0
  if (cursor) {
    const [version, filter, index, extra] = cursor.split('.')
    if (!/^[a-f0-9-]{36}$/.test(version) || !filter || !index || extra !== undefined) invalid()
    if (version !== space.version) throw new XrpcError(400, 'CursorExpired', 'restart the list')
    offset = Number(index)
    if (filter !== binding || !Number.isSafeInteger(offset) || offset < 1) invalid()
  }
  const rows: { item: Item; order: number }[] = []
  for (const item of space.items.values()) {
    const order = rank(item, q, space.table.find(t => t.kind === item.kind)!.time)
    if (order !== undefined) rows.push({ item, order })
  }
  rows.sort((a, b) => a.order - b.order || (a.item.uri < b.item.uri ? -1 : 1))
  const next = offset + limit
  return {
    checkedAt, items: rows.slice(offset, next).map(r => r.item),
    ...(next < rows.length && { cursor: [space.version, binding, next].join('.') }),
  }
}
