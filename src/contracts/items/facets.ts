import { isValidDid, isValidRecordKey, NSID } from '@atproto/syntax'
import { lexicons, locationNsid } from './contracts.js'

/** Shared exact DID record address check. No normalization or handle lookup. */
export function parseRecordAddress(uri: string): { repo: string; collection: string; key: string } | undefined {
  if (typeof uri !== 'string') return
  const parts = uri.split('/')
  if (parts.length !== 5 || parts[0] !== 'at:' || parts[1] !== '' ||
      !isValidDid(parts[2]) || !isValidRecordKey(parts[4])) return
  try {
    NSID.parse(parts[3])
    return { repo: parts[2], collection: parts[3], key: parts[4] }
  } catch {
    return
  }
}

export function recordCollection(uri: string, repo: string): string | undefined {
  const address = parseRecordAddress(uri)
  if (address && address.repo === repo) return address.collection
}

/** Stable, comparable positions in verified repository order, never arrival times. */
export interface LocationEvidence {
  uri: string
  order: number
  kind: 'delete' | 'create' | 'text' | 'non-text' | 'mixed' | 'update'
}

interface History {
  deleted?: number
  created?: number
  written?: number
}
export type LocationHistory = ReadonlyMap<string, Readonly<History>>

function ordered(order: number | undefined): order is number {
  return typeof order === 'number' && Number.isSafeInteger(order) && order >= 0
}

/** Merge verified facts independently so late deletions survive newer writes. */
export function applyLocationEvidence(previous: LocationHistory, facts: readonly LocationEvidence[]): LocationHistory {
  const next = new Map(previous)
  for (const { uri, order, kind } of facts) {
    if (!ordered(order)) throw new RangeError('Expected verified repository order')
    const entry = { ...next.get(uri) }
    if (kind === 'delete') entry.deleted = Math.max(entry.deleted ?? -1, order)
    else {
      entry.written = Math.max(entry.written ?? -1, order)
      if (kind === 'create') entry.created = Math.max(entry.created ?? -1, order)
    }
    next.set(uri, entry)
  }
  return next
}

interface CurrentRecord {
  uri: string
  owner: string
  visible: boolean
  /** Verified latest write, when available. */
  order?: number
}

export interface LocationSubject extends CurrentRecord {
  valid: boolean
  /** Verified collection mapping at the query revision. */
  mapping: { collection: string; kind: 'post' | 'other' }
  publishedAt: number
}

export interface LocationAssociation extends CurrentRecord {
  authorized: boolean
  subject: string
  location?: unknown
}

export function current(record: CurrentRecord, history?: History): boolean {
  if (record.order !== undefined && (!ordered(record.order) || record.order < (history?.written ?? -1))) return false
  return history?.deleted === undefined || (record.order ?? history.written ?? -1) > history.deleted
}

export function eligible(core: LocationSubject): boolean {
  const collection = recordCollection(core.uri, core.owner)
  return !!collection && core.valid === true && core.visible === true &&
    core.mapping?.collection === collection && (core.mapping.kind === 'post' || core.mapping.kind === 'other')
}

/**
 * Join a current, authorized Location even when it offers no point.
 * The caller verifies both records and supplies repository order when known.
 */
export function matchFacet(core: LocationSubject, tag: LocationAssociation, history?: LocationHistory): boolean {
  if (!core || !tag || !eligible(core) || tag.authorized !== true || tag.visible !== true ||
      tag.owner !== core.owner || tag.subject !== core.uri || tag.uri === core.uri) return false
  const key = parseRecordAddress(core.uri)?.key
  if (!key || tag.uri !== `at://${core.owner}/${locationNsid}/${key}`) return false

  const subject = history?.get(core.uri)
  const association = history?.get(tag.uri)
  if (!current(core, subject) || !current(tag, association)) return false
  if (subject?.deleted !== undefined) {
    const written = tag.order ?? association?.written
    if (!ordered(subject.created) || subject.created <= subject.deleted ||
        !ordered(written) || written < subject.created) return false
  }
  try {
    lexicons.assertValidRecord(locationNsid, {
      $type: locationNsid, subject: tag.subject, ...(tag.location !== undefined && { location: tag.location }),
    })
    return true
  } catch {
    return false
  }
}
