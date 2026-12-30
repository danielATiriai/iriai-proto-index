import { checkout, type Db } from '../db.js'
import { eventSidecarNsid } from '../contracts/contracts.js'
import { validateEventSidecar } from '../contracts/sidecar.js'
import { locationNsid } from '../contracts/items/contracts.js'
import { resolveLocation } from '../contracts/items/location.js'
import { assembleItems, validRow, type Item, type Row } from '../space/records.js'
import { type Change, type Identity, type Path, own } from './pds.js'

export interface Account {
  did: string
  generation: string
  server: string | null
  signing_key: string | null
  inactive: boolean
  rev: string | null
  compared: string | null
  checked_at: Date | null
  blocked: Record<string, string>
}

export const pathOf = (p: Path) => p.collection + '/' + p.rkey

export async function account(db: Db, did: string) {
  const { rows } = await db.query<Account>('select * from item_accounts where did=$1', [did])
  if (rows.length) return rows[0]
  return (await db.query<Account>(`insert into item_accounts(did) values ($1)
    on conflict(did) do update set did=excluded.did returning *`, [did])).rows[0]
}

// The event pipeline can replace unsigned listings, even on account rebuild.
// Namespace both keys so neither pipeline can consume or overwrite the other's state.
export async function stored(db: Db, did: string) {
  const { rows } = await db.query<Change>(`select substr(collection,6) as collection,rkey,cid,value,rev
    from records where did=$1 and collection like 'item:%'`, [did])
  return new Map(rows.map(r => [pathOf(r), r]))
}

function document(item: Item) {
  const point = resolveLocation(item.location?.value.location)
  const time = (field: string) => Date.parse(String(item.value[field]))
  const starts = item.kind === 'event' && item.value.startsAt ? time('startsAt') : null
  return {
    uri: item.uri, did: item.owner, kind: item.kind, doc: item,
    lat: point.status === 'resolved' ? point.latitude : null,
    lon: point.status === 'resolved' ? point.longitude : null,
    created: time('createdAt'), starts, ends: starts !== null && item.value.endsAt ? time('endsAt') : starts,
  }
}

function project(did: string, records: Map<string, Change>, blocked: Record<string, string>, log: (s: string) => void) {
  const live = [...records.values()].filter((r): r is Change & Row => !!r.cid && !!r.value)
  if (!live.some(r => r.collection === eventSidecarNsid
    ? validateEventSidecar(r.value, { repo: did }).ok
    : own.includes(r.collection) && validRow(did, r))) return []
  const rows = live.filter(r => r.collection !== locationNsid || blocked[String(r.value.subject)] !== r.cid)
  return assembleItems(did, rows, log).sort((a, b) => {
    const x = a.uri.split('/').pop()!, y = b.uri.split('/').pop()!
    return x === y ? (a.uri < b.uri ? -1 : 1) : x > y ? -1 : 1
  })
}

export async function publish(db: Db, state: Account, identity: Identity, records: Map<string, Change>,
  changes: Change[], compared: string | null, now: number, log: (s: string) => void) {
  const { did, blocked } = state
  let rev = state.rev
  if (compared && (!rev || compared > rev)) rev = compared
  // Compare against the previous snapshot even if the Location proof arrived
  // first. A later publication at the same address needs a fresh Location.
  for (const change of changes) {
    const prior = records.get(pathOf(change))
    if ((state.rev && change.rev < state.rev) || (prior && (prior.rev > change.rev ||
        (prior.rev === change.rev && prior.cid !== change.cid)))) throw new Error('older or conflicting proof')
    if (!rev || change.rev > rev) rev = change.rev
    if (change.collection !== locationNsid) {
      const uri = 'at://' + did + '/' + pathOf(change)
      const oldLocation = records.get(locationNsid + '/' + change.rkey)
      if (oldLocation?.cid && oldLocation.value?.subject === uri &&
          (!change.cid || (prior?.value && prior.value.createdAt !== change.value?.createdAt))) {
        blocked[uri] = oldLocation.cid
      }
    }
  }
  for (const change of changes) records.set(pathOf(change), change)
  const items = project(did, records, blocked, log)
  const client = await checkout(db)
  try {
    await client.query('begin')
    // A concurrent deactivation or another process finishing first voids this read.
    const updated = await client.query(`update item_accounts set server=$2, signing_key=$3, rev=$4,
      compared=coalesce($5,compared), checked_at=coalesce($6,checked_at), inactive=false,
      blocked=$7, capped=$8, generation=generation+1 where did=$1 and generation=$9`,
    [did, identity.server, identity.key, rev, compared, compared ? new Date(now) : null,
      blocked, items.length > 5000, state.generation])
    if (!updated.rowCount) throw new Error('concurrent refresh')
    if (changes.length) {
      await client.query(`insert into records(uri,did,collection,rkey,cid,rev,value,deleted)
        select 'item:at://'||$1||'/'||collection||'/'||rkey,$1,'item:'||collection,rkey,cid,rev,value,cid is null
        from jsonb_to_recordset($2) as c(collection text,rkey text,cid text,rev text,value jsonb)
        on conflict(uri) do update set cid=excluded.cid,rev=excluded.rev,value=excluded.value,
        deleted=excluded.deleted,updated_at=now()`, [did, JSON.stringify(changes)])
      await client.query('delete from items where did=$1', [did])
      await client.query('insert into items select * from jsonb_populate_recordset(null::items,$1)',
        [JSON.stringify(items.slice(0, 5000).map(document))])
    }
    await client.query('commit')
  } catch (err) {
    await client.query('rollback').catch(() => {})
    throw err
  } finally {
    client.release()
  }
}
