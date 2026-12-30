import { isValidDid, isValidRecordKey } from '@atproto/syntax'
import type { Db } from '../db.js'
import type { JetstreamEvent } from '../ingest/handler.js'
import { writeCheckpoint } from '../ingest/store.js'
import { Inactive, PublicPds, collections, own, type Change, type Path } from './pds.js'
import { account, pathOf, publish, stored } from './store.js'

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

export class PublicListener {
  private known = new Set<string>()
  private pending = new Map<string, Promise<boolean>>()
  private retry = new Map<string, Map<string, Path>>()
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
    await Promise.allSettled(this.pending.values())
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
    await parallel(this.known, 10, async did => {
      if (await this.schedule(did, full)) successes++
    })
    if (discovered && full) {
      await writeCheckpoint(this.db, 'items-initial', this.now())
      this.lastDiscovery = started
    }
    if (successes || (!this.known.size && discovered))
      await writeCheckpoint(this.db, 'items-check', this.now())
  }

  async handle(evt: JetstreamEvent) {
    const { did } = evt
    if (!isValidDid(did)) return
    if (evt.kind === 'commit') {
      const { collection, rkey } = evt.commit
      if (!collections.includes(collection) || !isValidRecordKey(rkey)) return
      if (!this.known.has(did) && !own.includes(collection)) return
      this.known.add(did)
      await this.schedule(did, false, { collection, rkey })
    } else if (this.known.has(did)) {
      if (evt.kind === 'account' && !evt.account.active) await this.hide(did)
      else await this.schedule(did, true, undefined, evt.kind === 'account')
    }
  }

  private async hide(did: string) {
    await this.db.query(`insert into item_accounts(did,inactive) values($1,true)
      on conflict(did) do update set inactive=true,generation=item_accounts.generation+1`, [did])
  }

  private schedule(did: string, full: boolean, hint?: Path, returning = false) {
    const before = this.pending.get(did) ?? Promise.resolve(true)
    const task = before.catch(() => false).then(async () => {
      const paths = this.retry.get(did) ?? new Map<string, Path>()
      if (hint) paths.set(pathOf(hint), hint)
      try {
        await this.refresh(did, full, paths, !!hint, returning)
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
    }).finally(() => {
      if (this.pending.get(did) === task) this.pending.delete(did)
    })
    this.pending.set(did, task)
    return task
  }

  private async refresh(did: string, full: boolean, paths: Map<string, Path>, hint: boolean, returning: boolean) {
    const state = await account(this.db, did)
    const identity = await this.pds.identity(did)
    if (state.inactive && !returning && !await this.pds.active(identity.server, did)) throw new Inactive()
    const moved = state.server !== identity.server || state.signing_key !== identity.key
    const mustCompare = full || moved || state.inactive || !state.checked_at ||
      this.now() - state.checked_at.getTime() >= day || this.retry.has(did)
    const head = hint && !mustCompare ? null : await this.pds.head(identity.server, did)
    if (head && state.rev && head < state.rev) throw new Error('older account')
    if (!mustCompare && head && head === state.compared && !paths.size) {
      await this.db.query('update item_accounts set checked_at=$2 where did=$1 and generation=$3',
        [did, new Date(this.now()), state.generation])
      return
    }
    const prior = await stored(this.db, did)
    const wanted = new Map(paths)
    if (head) {
      const missing = new Set([...prior].filter(([, r]) => r.cid).map(([key]) => key))
      for (const collection of collections) {
        for await (const row of this.pds.list(identity.server, did, collection)) {
          const key = pathOf(row)
          missing.delete(key)
          if (moved || prior.get(key)?.cid !== row.cid) wanted.set(key, row)
        }
      }
      for (const key of missing) wanted.set(key, prior.get(key)!)
    }
    const changes: Change[] = []
    await parallel(wanted.values(), 5, async path => {
      const change = await this.pds.proof(identity, did, path)
      if (head && change.rev < head) throw new Error('behind head')
      changes.push(change)
    })
    await publish(this.db, state, identity, prior, changes, head, this.now(), this.log)
  }
}
