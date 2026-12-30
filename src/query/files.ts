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
import type { PublicItems } from './public.js'
import type { Space } from '../space/index.js'
import { InvalidRequest } from './params.js'
import { XrpcError } from './service.js'

type FileResult = { size: number; bytes?: never } |
  { size: number; bytes: Buffer; type: string; start: number; partial: boolean; length: number }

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
  private pending = new Map<string, ReturnType<typeof download>>()

  constructor(private budget = 2_000_000_000) {}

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

  async read(space: Space | PublicItems, url: string, range?: string): Promise<FileResult> {
    const [, , owner, cid, extra] = url.split('/')
    if (extra !== undefined || !owner || !isValidDid(owner) || !cid) throw new InvalidRequest('invalid file path')
    const key = JSON.stringify(['config' in space ? space.config.space : null, url])
    const reader = await this.authorize(space, key, owner, cid)
    const cached = this.entries.get(key)
    if (cached) {
      this.entries.delete(key)
      this.entries.set(key, cached)
      try {
        const selection = select(cached.size, range)
        if (!selection) return { size: cached.size }
        const handle = await open(cached.path, 'r')
        try {
          const bytes = Buffer.alloc(selection.length)
          let offset = 0
          while (offset < bytes.length) {
            const part = await handle.read(bytes, offset, bytes.length - offset, selection.start + offset)
            if (!part.bytesRead) throw new Error('short file')
            offset += part.bytesRead
          }
          await this.authorize(space, key, owner, cid)
          return { ...selection, bytes, type: cached.type }
        } finally {
          await handle.close()
        }
      } catch (err) {
        if (err instanceof XrpcError) throw err
        if (this.entries.get(key) === cached) this.remove(key, cached)
        await this.authorize(space, key, owner, cid)
      }
    }
    let fetchFile = this.pending.get(key)
    if (!fetchFile) {
      fetchFile = reader.blob(owner, cid).then(response => download(response, cid))
        .finally(() => this.pending.delete(key))
      this.pending.set(key, fetchFile)
    }
    try {
      const result = await fetchFile
      await this.authorize(space, key, owner, cid) // a refresh may have withdrawn it during the fetch
      const size = result.bytes.length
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
      const selection = select(size, range)
      if (!selection) return { size }
      return { ...selection, type: result.type, bytes: result.bytes.subarray(selection.start, selection.start + selection.length) }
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

export function sendFile(res: ServerResponse, file: FileResult) {
  res.setHeader('accept-ranges', 'bytes')
  if (!file.bytes) {
    res.statusCode = 416
    res.setHeader('content-range', 'bytes */' + file.size)
    return void res.end()
  }
  const { bytes, start, size, type } = file
  res.setHeader('x-content-type-options', 'nosniff')
  res.setHeader('content-type', type)
  if (type === 'application/octet-stream') res.setHeader('content-disposition', 'attachment')
  if (file.partial) {
    res.statusCode = 206
    res.setHeader('content-range', `bytes ${start}-${start + bytes.length - 1}/${size}`)
  }
  res.setHeader('content-length', bytes.length)
  res.end(bytes)
}
