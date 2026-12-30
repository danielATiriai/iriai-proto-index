import { isValidDid, isValidRecordKey } from '@atproto/syntax'
import { locationNsid } from '../contracts/items/contracts.js'
import { eventSidecarNsid } from '../contracts/contracts.js'
import { types } from '../space/records.js'
import type { Db } from '../db.js'
import type { JetstreamEvent } from '../ingest/handler.js'
import { writeCheckpoint } from '../ingest/store.js'
import { Inactive, PublicPds, collections, own, type Change, type Path } from './pds.js'
import { account, pathOf, publish, stored } from './store.js'

const limit = 5000
const retryBudget = 32_000_000
type Listing = Path & { cid: string }

interface Job {
  compare: boolean
  full: boolean
  returning: boolean
  hints: Map<string, Path>
  done: Promise<boolean>
  finish: (success: boolean) => void
}

const day = 86_400_000

async function parallel<T>(values: Iterable<T>, count: number, work: (value: T) => Promise<void>) {
  const iterator = values[Symbol.iterator]()
  let failure: unknown
  await Promise.all(Array.from({ length: count }, async () => {
    while (!failure) {
      const next = iterator.next()
      if (next.done) return
      try { await work(next.value) } catch (err) { failure = err }
    }
  }))
  if (failure) throw failure
}

// Merge the three descending lists with one lookahead per collection.
// Stop before requesting proofs for the tail, even if its cursors never end.
async function selection(pds: PublicPds, server: string, did: string, check: () => void,
  blocked: Map<string, string>) {
  const rows = new Map<string, Listing>()
  const keys = new Set<string>()
  const streams = types.map(t => pds.list(server, did, t.collection))
  const heads = await Promise.all(streams.map(stream => stream.next()))
  let capped = false
  let witness: Listing | undefined
  for (;;) {
    check()
    let best = -1
    for (const [i, head] of heads.entries()) {
      if (head.done) continue
      if (own.includes(head.value.collection)) witness ??= head.value
      const other = heads[best]
      if (!other || other.done || precedes(head.value, other.value)) best = i
    }
    if (best < 0) break
    if (rows.size === limit) {
      capped = true
      break
    }
    const row = heads[best].value as Listing
    if (rows.has(pathOf(row))) throw new Error('duplicate listing')
    rows.set(pathOf(row), row)
    keys.add(row.rkey)
    heads[best] = await streams[best].next()
  }
  const cutoff = capped ? [...rows.values()].at(-1) : undefined
  const unmatched = new Set(keys)
  for await (const row of pds.list(server, did, locationNsid)) {
    check()
    witness ??= row
    if (unmatched.delete(row.rkey)) rows.set(pathOf(row), row)
    if (blocked.get(row.rkey) === row.cid) blocked.delete(row.rkey)
    if (!unmatched.size && !blocked.size) break
  }
  // A community event by itself doesn't qualify its account. Retain one
  // Iriai record as evidence if none of the selected items supplies it.
  if (![...rows.values()].some(row => own.includes(row.collection))) {
    if (!witness) {
      for await (const row of pds.list(server, did, eventSidecarNsid)) {
        witness = row
        break
      }
    }
    if (witness) rows.set(pathOf(witness), witness)
  }
  return { rows, capped, cutoff, keys }
}

function precedes(a: Path, b: Path) {
  return a.rkey === b.rkey ? a.collection < b.collection : a.rkey > b.rkey
}

export class PublicListener {
  private known = new Set<string>()
  private queued = new Map<string, Job>()
  private active = new Map<string, Promise<void>>()
  private retry = new Map<string, Map<string, Path>>()
  // Retain a bounded amount of verified work across a timeout. Reuse it
  // only for the same account, server, key, signed revision and listed CID.
  private partial = new Map<string, { source: string; rows: Map<string, Change>; bytes: number }>()
  private lastDiscovery?: number
  private running?: Promise<void>
  private timer?: NodeJS.Timeout

  constructor(private db: Db, private pds: PublicPds, private log: (msg: string) => void, private now = Date.now) {}

  start() {
    const run = () => void this.round().catch(() => this.log('public comparison failed'))
    run()
    this.timer = setInterval(run, 300_000)
  }

  async stop() {
    clearInterval(this.timer)
    await this.running?.catch(() => {})
    while (this.active.size) await Promise.all(this.active.values())
  }

  round(force = false) {
    if (force) this.lastDiscovery = undefined
    return this.running ??= this.compare().finally(() => { this.running = undefined })
  }

  private async compare() {
    for (const { did } of (await this.db.query('select did from item_accounts')).rows) this.known.add(did)
    const started = this.now()
    const full = this.lastDiscovery === undefined || this.now() - this.lastDiscovery >= day
    let discovered = !full
    if (full) {
      try {
        for await (const did of this.pds.discover()) this.known.add(did)
        discovered = true
      } catch {
        this.log('public account discovery failed')
      }
    }
    let successes = 0
    await parallel([...this.known], 10, async did => {
      if (await this.schedule(did, { compare: true, full })) successes++
    })
    if (discovered && full && (successes || !this.known.size)) {
      await writeCheckpoint(this.db, 'items-initial', this.now())
      this.lastDiscovery = started
    }
    if (successes || (!this.known.size && discovered))
      await writeCheckpoint(this.db, 'items-check', this.now())
  }

  // Only local work gates the stream cursor. Startup compares every persisted
  // DID, including a new publisher whose first proof never finished.
  async enqueue(evt: JetstreamEvent) {
    const { did } = evt
    if (!isValidDid(did)) return
    if (evt.kind === 'commit') {
      const { collection, rkey } = evt.commit
      if (!collections.includes(collection) || !isValidRecordKey(rkey)) return
      if (!this.known.has(did) && !own.includes(collection)) return
      await this.db.query('insert into item_accounts(did) values($1) on conflict do nothing', [did])
      this.known.add(did)
      return { done: this.schedule(did, { hint: { collection, rkey } }) }
    }
    if (!this.known.has(did)) return
    if (evt.kind === 'account' && !evt.account.active) {
      this.queued.get(did)?.finish(false)
      this.queued.delete(did)
      await this.hide(did)
      return
    }
    return { done: this.schedule(did, { full: true, compare: true, returning: evt.kind === 'account' }) }
  }

  async handle(evt: JetstreamEvent) {
    await (await this.enqueue(evt))?.done
  }

  private async hide(did: string) {
    await this.db.query(`insert into item_accounts(did,inactive) values($1,true)
      on conflict(did) do update set inactive=true,generation=item_accounts.generation+1`, [did])
  }

  private schedule(did: string, request: { compare?: boolean; full?: boolean; hint?: Path; returning?: boolean }) {
    const { compare = false, full = false, hint, returning = false } = request
    let job = this.queued.get(did)
    if (!job) {
      let finish!: Job['finish']
      const done = new Promise<boolean>(resolve => { finish = resolve })
      job = { full: false, returning: false, hints: new Map(), finish, done, compare: false }
      this.queued.set(did, job)
    }
    job.compare ||= compare
    job.full ||= full
    job.returning ||= returning
    if (hint) {
      if (job.hints.size < limit) job.hints.set(pathOf(hint), hint)
      else job.full = true
    }
    this.pump()
    return job.done
  }

  private pump() {
    for (const [did, job] of this.queued) {
      if (this.active.size >= 10) return
      if (this.active.has(did)) continue
      this.queued.delete(did)
      const task = this.run(did, job).then(job.finish, () => job.finish(false)).finally(() => {
        this.active.delete(did)
        this.pump()
      })
      this.active.set(did, task)
    }
  }

  private async run(did: string, job: Job) {
    const paths = job.hints
    for (const [key, path] of this.retry.get(did) ?? []) {
      if (paths.size >= limit) break
      paths.set(key, path)
    }
    try {
      await this.refresh(did, job)
      this.retry.delete(did)
      return true
    } catch (err) {
      if (err instanceof Inactive) {
        await this.hide(did)
        return true
      }
      this.retry.set(did, paths)
      this.log('public account check failed for ' + did)
      return false
    }
  }

  private async refresh(did: string, { full, hints: paths, compare, returning }: Job) {
    // Each network call also has its own ten-second timeout. Bound the
    // aggregate work to leave time before the next five-minute round.
    const deadline = performance.now() + 240_000
    const check = () => {
      if (performance.now() >= deadline) throw new Error('account deadline exceeded')
    }
    const state = await account(this.db, did)
    const identity = await this.pds.identity(did)
    if (state.inactive && !returning && !await this.pds.active(identity.server, did)) throw new Inactive()
    const moved = state.server !== identity.server || state.signing_key !== identity.key
    const mustCompare = full || moved || state.inactive || !state.checked_at ||
      this.now() - state.checked_at.getTime() >= day || this.retry.has(did)
    const snapshot = !compare && !mustCompare ? await stored(this.db, did) : undefined
    const needsList = snapshot && (state.capped || [...paths.keys()].some(key => !snapshot.get(key)?.cid))
    const head = !compare && !mustCompare && !needsList ? null : await this.pds.head(identity.server, did)
    if (head && state.rev && head < state.rev) throw new Error('older account')
    if (!mustCompare && head && head === state.compared && !paths.size) {
      await this.db.query('update item_accounts set checked_at=$2 where did=$1 and generation=$3',
        [did, new Date(this.now()), state.generation])
      return
    }
    const prior = snapshot ?? await stored(this.db, did)
    const wanted = new Map(paths)
    const evicted: string[] = []
    let capped = state.capped
    const source = JSON.stringify([identity.server, identity.key, head])
    const previous = this.partial.get(did)
    const changes: Change[] = []
    if (head) {
      // The old Location may already have left the retained window. Its
      // blocked CID still lets us check an absence or replacement.
      const blocked = new Map<string, string>()
      for (const [uri, cid] of Object.entries(state.blocked)) {
        blocked.set(uri.slice(uri.lastIndexOf('/') + 1), cid)
        if (blocked.size === limit) break
      }
      const selected = await selection(this.pds, identity.server, did, check, blocked)
      for (const rkey of blocked.keys()) {
        const path = { collection: locationNsid, rkey }
        wanted.set(pathOf(path), path)
      }
      this.partial.delete(did)
      capped = selected.capped
      const outside = (row: Path) => {
        if (row.collection === locationNsid) return !selected.keys.has(row.rkey)
        if (row.collection === eventSidecarNsid) return true
        return !!selected.cutoff && precedes(selected.cutoff, row)
      }
      // Truncation is eviction, never proof of deletion. An omitted row
      // inside the window still requires an authenticated absence check.
      for (const [key, path] of wanted) {
        if (path.collection === locationNsid && blocked.has(path.rkey)) continue
        if (!selected.rows.has(key) && outside(path) && !prior.has(key)) wanted.delete(key)
      }
      for (const [key, row] of selected.rows) {
        const saved = previous?.source === source && !wanted.has(key) ? previous.rows.get(key) : undefined
        if (saved && saved.rev === head && saved.cid === row.cid) changes.push(saved)
        else if (moved || prior.get(key)?.cid !== row.cid) wanted.set(key, row)
      }
      for (const [key, row] of prior) {
        if (!row.cid || selected.rows.has(key)) continue
        if (!outside(row) || wanted.has(key)) {
          wanted.set(key, row)
        } else if (row.collection === locationNsid && (!selected.cutoff || row.rkey >= selected.cutoff.rkey)) {
          // Check cleanup alongside a missing subject before retiring its Location.
          wanted.set(key, row)
        } else {
          evicted.push(key)
        }
      }
    }
    try {
      await parallel(wanted.values(), 5, async path => {
        check()
        const change = await this.pds.proof(identity, did, path)
        if (head && change.rev < head) throw new Error('behind head')
        changes.push(change)
      })
      check()
    } catch (err) {
      if (head && changes.length && !(err instanceof Inactive)) {
        this.saveProgress(did, source, head, changes)
      }
      throw err
    }
    await publish(this.db, state, identity, prior, changes, head, this.now(), this.log, capped, evicted)
  }

  private saveProgress(did: string, source: string, head: string, changes: Change[]) {
    const rows = new Map<string, Change>()
    let bytes = 0
    for (const row of changes) {
      if (!row.cid || row.rev !== head) continue
      const size = Buffer.byteLength(JSON.stringify(row))
      if (bytes + size > retryBudget) break
      bytes += size
      rows.set(pathOf(row), row)
    }
    let total = bytes
    for (const entry of this.partial.values()) total += entry.bytes
    for (const [owner, entry] of this.partial) {
      if (total <= retryBudget) break
      this.partial.delete(owner)
      total -= entry.bytes
    }
    if (rows.size) this.partial.set(did, { source, rows, bytes })
  }
}
