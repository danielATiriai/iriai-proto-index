/**
 * Per-caller limits for the open YC query API (D-14: open with rate limits,
 * labelled interim): requests per minute, and new paging sessions per hour,
 * since each holds a search snapshot open for up to an hour.
 */
export class Limits {
  private requests = new Map<string, { windowStart: number; count: number }>()
  private sessions = new Map<string, number[]>()

  constructor(
    private perMinute: number,
    private sessionsPerHour: number,
  ) {}

  /** Seconds to wait, or 0 when the request may proceed. */
  request(caller: string, now = Date.now()): number {
    const minute = now - (now % 60_000)
    const entry = this.requests.get(caller)
    if (!entry || entry.windowStart !== minute) {
      this.requests.set(caller, { windowStart: minute, count: 1 })
      if (this.requests.size > 50_000) this.prune(minute)
      return 0
    }
    if (entry.count >= this.perMinute) return Math.ceil((minute + 60_000 - now) / 1000)
    entry.count++
    return 0
  }

  /**
   * Seconds to wait before this caller may be given another paging session,
   * or 0. Only answers that return a cursor hold a snapshot open, so only
   * those are counted, by `sessionOpened`.
   */
  sessionWait(caller: string, now = Date.now()): number {
    const recent = (this.sessions.get(caller) ?? []).filter((t) => now - t < 3_600_000)
    this.sessions.set(caller, recent)
    if (recent.length < this.sessionsPerHour) return 0
    return Math.ceil((recent[0] + 3_600_000 - now) / 1000)
  }

  sessionOpened(caller: string, now = Date.now()): void {
    const recent = this.sessions.get(caller) ?? []
    recent.push(now)
    this.sessions.set(caller, recent)
  }

  private prune(minute: number): void {
    for (const [k, v] of this.requests) if (v.windowStart !== minute) this.requests.delete(k)
  }
}

export class ItemLimits {
  readonly queries = new Limits(600, 0)
  readonly files = new Limits(3000, 0)
}

/** Public response bytes only. Check again after an asynchronous read so
 * concurrent requests can't all spend the same remaining allowance. */
export class DailyLimit {
  private day = -1
  private used = 0
  private alerted = new Set<string>()

  constructor(private bytes = 5e9, private log: (message: string) => void = console.warn, private now = Date.now) {}

  allow(file: boolean, size = 0) {
    const day = Math.floor(this.now() / 86_400_000)
    if (this.day !== day) {
      this.day = day
      this.used = 0
      this.alerted.clear()
    }
    const stop = this.bytes * 0.8
    const next = this.used + size
    const ceiling = file ? stop : this.bytes
    if (next >= stop) this.alert('file')
    if (!file && next >= this.bytes) this.alert('item')
    if (this.used >= ceiling || next > ceiling) return false
    this.used = next
    return true
  }

  // Undo a failed read only on the day that paid for it.
  reserveFile(size: number) {
    if (!this.allow(true, size)) return
    const day = this.day
    return () => {
      if (this.day === day) this.used -= size
    }
  }

  private alert(kind: string) {
    if (this.alerted.has(kind)) return
    this.alerted.add(kind)
    this.log('alert: daily public ' + kind + ' limit reached')
  }
}
