import { jsonStringToLex } from '@atproto/lexicon'
import { CID } from 'multiformats/cid'
import { config } from '../contracts/contracts.js'
import { lexicons, locationNsid } from '../contracts/items/contracts.js'
import { matchFacet, parseRecordAddress } from '../contracts/items/facets.js'

type Value = Record<string, unknown>
export interface RecordType {
  collection: string
  kind: string
  time: string
}

export const types: RecordType[] = [
  { collection: config.namespace + '.post', kind: 'post', time: 'createdAt' },
  { collection: config.namespace + '.place', kind: 'place', time: 'createdAt' },
  { collection: config.communityEventCollection, kind: 'event', time: 'createdAt' },
]

export interface Row {
  collection: string
  rkey: string
  cid: string
  value: Value
}

interface Published {
  uri: string
  cid: string
  value: Value
}

export interface Item extends Published {
  owner: string
  kind: string
  location?: Published
  files: { cid: string; url: string }[]
}

export const maxBytes = 50_000_000

function files(owner: string, media: unknown) {
  const found = new Map<string, string>()
  if (!Array.isArray(media)) return []
  for (const entry of media) {
    for (const blob of [entry?.image, entry?.video, entry?.poster, entry?.content]) {
      const cid = blob?.ref?.$link
      if (blob?.$type !== 'blob' || typeof cid !== 'string' || !Number.isSafeInteger(blob.size) ||
          blob.size < 0 || blob.size > maxBytes) continue
      try {
        if (CID.parse(cid).toString() === cid) found.set(cid, '/files/' + owner + '/' + cid)
      } catch { /* An unknown extension need not be a blob. */ }
    }
  }
  return Array.from(found, ([cid, url]) => ({ cid, url }))
}

export function validRow(owner: string, { collection, rkey, value }: Row) {
  try {
    if (!parseRecordAddress('at://' + owner + '/' + collection + '/' + rkey) || value?.$type !== collection) return false
    // Validate a decoded copy. Return the original JSON, including unknown fields.
    if (lexicons.getDef(collection)) lexicons.assertValidRecord(collection, jsonStringToLex(JSON.stringify(value)))
    return true
  } catch {
    return false
  }
}

export function assembleItems(owner: string, rows: Row[], log: (msg: string) => void, table = types) {
  const items = new Map<string, Item>()
  const locations: Published[] = []
  for (const { collection, rkey, cid, value } of rows) {
    const type = table.find(t => t.collection === collection)
    if (!type && collection !== locationNsid) continue
    const uri = 'at://' + owner + '/' + collection + '/' + rkey
    if (!validRow(owner, { collection, rkey, cid, value })) {
      log(collection === locationNsid ? 'invalid Location omitted' : 'invalid item omitted')
      continue
    }
    if (type) items.set(uri, { uri, cid, value, kind: type.kind, owner, files: files(owner, value.media) })
    else locations.push({ uri, cid, value })
  }
  for (const location of locations) {
    const subject = location.value.subject
    const item = typeof subject === 'string' && items.get(subject)
    if (!item || !matchFacet({
      owner, uri: item.uri, visible: true, valid: true, publishedAt: Date.parse(String(item.value.createdAt)),
      mapping: { collection: String(item.value.$type), kind: item.kind === 'post' ? 'post' : 'other' },
    }, {
      owner, uri: location.uri, visible: true, authorized: true, subject: item.uri, location: location.value.location,
    })) {
      log('unmatched Location omitted')
      continue
    }
    item.location = location
  }
  return [...items.values()]
}
