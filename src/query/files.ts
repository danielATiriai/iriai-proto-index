import type { ServerResponse } from 'node:http'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { open } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { randomUUID } from 'node:crypto'
import { isValidDid } from '@atproto/syntax'
import { CID } from 'multiformats/cid'
import { sha256 } from 'multiformats/hashes/sha2'
import { maxBytes } from '../space/records.js'
import { ResponseTooLarge } from '../public/network.js'
import type { DailyLimit } from './limits.js'
import { notReady, type PublicItems } from './public.js'
import type { Space } from '../space/index.js'
import { InvalidRequest } from './params.js'
import { XrpcError } from './service.js'

interface Share {
  bytes: number
  users: number
}

interface FileRequest {
  head: boolean
  publicResponse?: ServerResponse
  share?: Share
  charge(bytes: number): void
}

type FileResult = { size: number; bytes?: never } |
  { size: number; bytes?: Buffer; type: string; start: number; partial: boolean; length: number }

interface Entry {
  path: string
  size: number
  type: string
  space: Space | PublicItems
  url: string
}

async function download(response: Response, cid: string) {
  const tooLarge = new XrpcError(404, 'FileNotFound', 'file unavailable')
  if (!response.ok || !response.body) {
    await response.body?.cancel()
    throw new Error()
  }
  if (Number(response.headers.get('content-length')) > maxBytes) {
    await response.body.cancel()
    throw tooLarge
  }
  const chunks: Uint8Array[] = []
  let size = 0
  const reader = response.body.getReader()
  for (;;) {
    const { done, value } = await reader.read()
    if (done) break
    size += value.length
    if (size > maxBytes) {
      await reader.cancel()
      throw tooLarge
    }
    chunks.push(value)
  }
  const bytes = Buffer.concat(chunks)
  if (CID.createV1(0x55, await sha256.digest(bytes)).toString() !== cid) throw new Error()
  const mime = response.headers.get('content-type')?.split(';')[0].trim() ?? ''
  const type = /^(image\/(jpeg|png|gif|avif|webp|bmp)|video\/(mp4|webm|ogg|quicktime))$/i.test(mime) ? mime : 'application/octet-stream'
  return { bytes, type }
}

// One disk budget across both spaces. An entry belongs to one writer in one space.
export class FileCache {
  private dir = mkdtempSync(join(tmpdir(), 'iriai-files-'))
  private entries = new Map<string, Entry>()
  private used = 0
  private publicBytes = 0
  private pending = new Map<string, { result: ReturnType<typeof download>; share?: Share }>()
  private waiting = new Set<() => void>()

  constructor(private budget = 2_000_000_000, private waitMs = 30_000, private idleMs = 15_000) {}

  // Admission and starting a download happen together. Queued readers of
  // the same URL can then join it even when both download slots are full.
  private async admit(res: ServerResponse, start: () => boolean) {
    const busy = () => new XrpcError(503, 'NotReady', 'public file buffers busy', 1)
    if (res.destroyed) throw busy()
    if (start()) return
    if (this.waiting.size >= 256) throw busy()
    await new Promise<void>((resolve, reject) => {
      const remove = () => {
        clearTimeout(timer)
        this.waiting.delete(retry)
        res.off('close', cancel)
      }
      const cancel = () => {
        remove()
        reject(busy())
      }
      const retry = () => {
        if (res.destroyed) return cancel()
        if (!start()) return
        remove()
        resolve()
      }
      const timer = setTimeout(cancel, this.waitMs)
      this.waiting.add(retry)
      res.once('close', cancel)
    })
  }

  private reserve(request: FileRequest, bytes: number) {
    if (this.publicBytes + bytes > 2 * maxBytes) return false
    this.publicBytes += bytes
    request.share = { bytes, users: 1 }
    return true
  }

  private shrink(share: Share, bytes: number) {
    this.publicBytes -= share.bytes - bytes
    share.bytes = bytes
    for (const retry of this.waiting) retry()
  }

  close() {
    rmSync(this.dir, { force: true, recursive: true })
  }

  private remove(key: string, entry: Entry) {
    if (this.entries.get(key) !== entry) return
    rmSync(entry.path, { force: true })
    this.used -= entry.size
    this.entries.delete(key)
  }

  private async authorize(space: Space | PublicItems, key: string, owner: string, cid: string) {
    const entry = this.entries.get(key)
    try {
      return await space.file(owner, cid)
    } catch (err) {
      if (entry && err instanceof XrpcError && (err.status === 403 || err.status === 404)) this.remove(key, entry)
      throw err
    }
  }

  pruneSpaces() {
    for (const [key, entry] of this.entries) {
      if ('files' in entry.space && !entry.space.files.has(entry.url)) this.remove(key, entry)
    }
  }

  async prune() {
    this.pruneSpaces()
    // Snapshot the keys because a concurrent cache hit moves an entry to the end.
    for (const [key, entry] of [...this.entries]) {
      if ('files' in entry.space) continue
      const [, , owner, cid] = entry.url.split('/')
      await this.authorize(entry.space, key, owner, cid).catch(() => {})
    }
  }

  async serve(res: ServerResponse, space: Space | PublicItems, url: string, range: string | undefined,
    head: boolean, daily?: DailyLimit) {
    let sending = false
    let refund: (() => void) | undefined
    const request: FileRequest = {
      head,
      publicResponse: daily ? res : undefined,
      charge: bytes => {
        if (!daily) return
        refund = daily.reserveFile(head ? 0 : bytes)
        if (!refund) notReady()
      },
    }
    const release = () => {
      const share = request.share
      request.share = undefined
      if (share && --share.users === 0) this.shrink(share, 0)
    }
    try {
      const file = await this.read(space, url, range, request)
      if (res.destroyed) return
      sendFile(res, file, daily ? this.idleMs : undefined)
      refund = undefined
      // Keep the reservation through socket backpressure. A disconnect
      // during the read must also wait until the read itself has settled.
      if (request.share && !res.writableFinished && !res.destroyed) {
        sending = true
        res.once('finish', release)
        res.once('close', release)
        return
      }
    } finally {
      if (!sending) release()
      refund?.()
    }
  }

  async read(space: Space | PublicItems, url: string, range?: string, request?: FileRequest): Promise<FileResult> {
    const [, , owner, cid, extra] = url.split('/')
    if (extra !== undefined || !owner || !isValidDid(owner) || !cid) throw new InvalidRequest('invalid file path')
    const key = JSON.stringify(['config' in space ? space.config.space : null, url])
    const reader = await this.authorize(space, key, owner, cid)
    const cached = this.entries.get(key)
    if (cached) {
      this.entries.delete(key)
      this.entries.set(key, cached)
      const selection = select(cached.size, range)
      if (!selection) return { size: cached.size }
      if (request?.head) {
        request.charge(0)
        return { ...selection, type: cached.type }
      }
      if (request?.publicResponse) {
        await this.admit(request.publicResponse, () => this.reserve(request, selection.length))
      }
      const handle = await open(cached.path, 'r').catch(() => undefined)
      if (handle) {
        try {
          request?.charge(selection.length)
          const bytes = Buffer.alloc(selection.length)
          let offset = 0
          while (offset < bytes.length) {
            const part = await handle.read(bytes, offset, bytes.length - offset, selection.start + offset)
            if (!part.bytesRead) throw new Error('short file')
            offset += part.bytesRead
          }
          await this.authorize(space, key, owner, cid)
          return { ...selection, bytes, type: cached.type }
        } catch (err) {
          if (err instanceof XrpcError) throw err
          this.remove(key, cached)
          throw new XrpcError(502, 'FileUnavailable', 'file read failed')
        } finally {
          await handle.close()
        }
      }
      if (request?.share) {
        this.shrink(request.share, 0)
        request.share = undefined
      }
      this.remove(key, cached)
      await this.authorize(space, key, owner, cid)
    }
    let fetchFile!: ReturnType<typeof download>
    const start = () => {
      const running = this.pending.get(key)
      if (running) {
        if (request?.publicResponse && running.share) {
          request.share = running.share
          request.share.users++
        }
        fetchFile = running.result
        return true
      }
      if (request?.publicResponse && !this.reserve(request, maxBytes)) return false
      const share = request?.share
      fetchFile = Promise.resolve().then(() => reader.blob(owner, cid))
        .then(response => download(response, cid))
        .finally(() => this.pending.delete(key))
        .then(result => {
          if (share) this.shrink(share, result.bytes.length)
          return result
        })
      this.pending.set(key, { result: fetchFile, share })
      return true
    }
    try {
      if (request?.publicResponse) await this.admit(request.publicResponse, start)
      else start()
      const result = await fetchFile
      await this.authorize(space, key, owner, cid) // a refresh may have withdrawn it during the fetch
      const size = result.bytes.length
      const selection = select(size, range)
      if (selection) request?.charge(selection.length)
      if (size <= this.budget && !this.entries.has(key)) {
        for (const [k, entry] of this.entries) {
          if (this.used + size <= this.budget) break
          this.remove(k, entry)
        }
        const path = join(this.dir, randomUUID())
        try {
          writeFileSync(path, result.bytes, { mode: 0o600 })
          this.entries.set(key, { path, type: result.type, size, space, url })
          this.used += size
        } catch {
          rmSync(path, { force: true })
        }
      }
      if (!selection) return { size }
      if (request?.head) return { ...selection, type: result.type }
      let bytes = result.bytes.subarray(selection.start, selection.start + selection.length)
      const share = request?.share
      if (share && request && bytes.length < size) {
        // Never wait for a second reservation while holding the first.
        // A shared view is safe if other readers still need the whole blob
        // and there is no room for a separate copy.
        if (share.users === 1) {
          bytes = Buffer.from(bytes)
          this.shrink(share, bytes.length)
        } else if (this.reserve(request, bytes.length)) {
          share.users--
          bytes = Buffer.from(bytes)
        }
      }
      return { ...selection, type: result.type, bytes }
    } catch (err) {
      if (err instanceof XrpcError) throw err
      if (err instanceof ResponseTooLarge) throw new XrpcError(404, 'FileNotFound', 'file unavailable')
      throw new XrpcError(502, 'FileUnavailable', 'file fetch failed')
    }
  }
}

function select(size: number, range?: string) {
  if (!range) return { size, start: 0, length: size, partial: false }
  const match = /^bytes=(\d*)-(\d*)$/.exec(range)
  if (!match) return
  const start = match[1] ? Number(match[1]) : Math.max(0, size - Number(match[2]))
  const end = match[1] && match[2] ? Math.min(size - 1, Number(match[2])) : size - 1
  if (start > end) return
  return { size, start, length: end - start + 1, partial: true }
}

export function sendFile(res: ServerResponse, file: FileResult, idleMs?: number) {
  res.setHeader('accept-ranges', 'bytes')
  if (!('length' in file)) {
    res.statusCode = 416
    res.setHeader('content-range', 'bytes */' + file.size)
    return void res.end()
  }
  const { bytes, start, size, type, length } = file
  res.setHeader('x-content-type-options', 'nosniff')
  res.setHeader('content-type', type)
  if (type === 'application/octet-stream') res.setHeader('content-disposition', 'attachment')
  if (file.partial) {
    res.statusCode = 206
    res.setHeader('content-range', `bytes ${start}-${start + length - 1}/${size}`)
  }
  res.setHeader('content-length', length)
  if (!idleMs || !bytes?.length) return void res.end(bytes)

  // Watch outgoing progress only. Incoming traffic on the same connection
  // must not keep a stalled write alive.
  let offset = 0
  const timer = setTimeout(() => res.destroy(), idleMs)
  res.once('close', () => clearTimeout(timer))
  res.once('finish', () => clearTimeout(timer))
  const writeNext = (err?: Error | null) => {
    if (err || res.destroyed) return
    timer.refresh()
    const next = bytes.subarray(offset, offset + 256 * 1024)
    offset += next.length
    if (offset === length) res.end(next)
    else res.write(next, writeNext)
  }
  writeNext()
}
