import { randomUUID } from 'node:crypto'
import { XrpcError } from '../query/service.js'
import { SpaceGone, WriterGone, type Reader, type SpaceConfig } from './client.js'
import { assembleItems, types, type Item } from './records.js'

export class Space {
  private readonly started: number
  private reading = false
  private alerted = false
  private served = new Set<string>()
  private reader?: Reader
  checkedAt?: number
  version = randomUUID()
  items = new Map<string, Item>()
  files = new Set<string>()

  constructor(
    readonly config: SpaceConfig,
    private open: (config: SpaceConfig) => Promise<Reader>,
    private log: (msg: string) => void,
    private now = Date.now,
    readonly table = types,
  ) {
    this.started = now()
  }

  health() {
    const age = this.now() - (this.checkedAt ?? this.started)
    const alert = age >= 600_000
    if (alert && !this.alerted) this.log('alert: no good space read for ten minutes')
    this.alerted = alert
    return { checkedAt: this.checkedAt === undefined ? null : new Date(this.checkedAt).toISOString(), alert }
  }

  async refresh() {
    this.health()
    if (this.reading || !this.config.accounts.length) return
    this.reading = true
    const removed = new Set<string>()
    try {
      const reader = await this.open(this.config)
      const items: Item[] = []
      const served = new Set<string>()
      for (const repo of this.config.accounts) if (reader.writers.get(repo) === false) removed.add(repo)
      for (const repo of this.config.accounts) {
        if (removed.has(repo)) continue
        if (!reader.writers.has(repo)) this.log('configured account absent from writer list')
        else {
          try {
            items.push(...assembleItems(repo, await reader.records(repo), this.log, this.table))
          } catch (err) {
            if (!(err instanceof WriterGone)) throw err
            removed.add(repo)
            continue
          }
        }
        served.add(repo)
      }
      this.publish(items, served, reader)
    } catch (err) {
      if (err instanceof SpaceGone) this.publish([], new Set())
      else {
        // A confirmed removal takes effect even if a different writer timed out.
        if (removed.size) {
          for (const repo of removed) this.served.delete(repo)
          this.replace([...this.items.values()].filter(i => !removed.has(i.owner)))
        }
        this.log('space read failed')
      }
    } finally {
      this.reading = false
      this.health()
    }
  }

  private publish(items: Item[], served: Set<string>, reader?: Reader) {
    this.replace(items)
    this.served = served
    this.reader = reader
    this.checkedAt = this.now()
  }

  private replace(items: Item[]) {
    const next = new Map(items.map(i => [i.uri, i]))
    if (next.size !== this.items.size || items.some(i => {
      const prior = this.items.get(i.uri)
      return prior?.cid !== i.cid || prior?.location?.cid !== i.location?.cid
    })) this.version = randomUUID()
    this.items = next
    this.files = new Set(items.flatMap(i => i.files.map(f => f.url)))
  }

  check(authors?: string[]) {
    const denied = new XrpcError(403, 'AccountNotServed', 'account not served')
    if (!this.config.accounts.length || authors?.some(a => !this.config.accounts.includes(a))) throw denied
    if (this.checkedAt === undefined || this.now() - this.checkedAt >= 3_600_000)
      throw new XrpcError(503, 'NotReady', 'no recent read')
    if (!this.served.size || authors?.some(a => !this.served.has(a))) throw denied
    return new Date(this.checkedAt).toISOString()
  }

  file(owner: string, cid: string) {
    this.check([owner])
    if (!this.files.has('/files/' + owner + '/' + cid)) throw new XrpcError(404, 'FileNotFound', 'file unavailable')
    return this.reader!
  }
}
