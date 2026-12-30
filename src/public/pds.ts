import { isValidDid } from '@atproto/syntax'
import { cidForLex } from '@atproto/lex-cbor'
import { lexToJson } from '@atproto/lex-json'
import { MemoryBlockstore, def, readCarWithRoot, verifyProofs, verifyRecords } from '@atproto/repo'
import { eventSidecarNsid, config } from '../contracts/contracts.js'
import { locationNsid } from '../contracts/items/contracts.js'
import { parseRecordAddress } from '../contracts/items/facets.js'
import { maxBytes, types } from '../space/records.js'
import { readPublic, type Read } from './network.js'

export const own = [...types.map(t => t.collection).filter(c => c !== config.communityEventCollection), locationNsid, eventSidecarNsid]
export const collections = [...own, config.communityEventCollection]
export interface Path { collection: string; rkey: string }
export interface Identity { server: string; key: string }
export interface Change extends Path {
  rev: string
  cid: string | null
  value: Record<string, unknown> | null
}

export class Inactive extends Error {}

const inactiveErrors = new Set([
  'AccountDeactivated', 'AccountTakedown', 'AccountSuspended',
  'RepoTakendown', 'RepoDeactivated', 'RepoSuspended', 'RepoDeleted', 'RepoNotFound',
])

function rpc(server: string, method: string, params: Record<string, string>) {
  const url = new URL('/xrpc/com.atproto.' + method, server)
  url.search = new URLSearchParams(params).toString()
  return url
}

function revision(rev: unknown) {
  if (typeof rev !== 'string' || !/^[234567abcdefghij][234567abcdefghijklmnopqrstuvwxyz]{12}$/.test(rev))
    throw new Error('bad revision')
  return rev
}

export class PublicPds {
  constructor(private plc: string, private read: Read = readPublic) {}

  private async json(url: URL) {
    const response = await this.read(url, 10_000_000)
    const body = await response.json()
    if (!response.ok) {
      if (url.pathname.startsWith('/xrpc/') && inactiveErrors.has(body?.error)) throw new Inactive()
      throw new Error('account lookup failed')
    }
    return body
  }

  async identity(did: string): Promise<Identity> {
    if (!isValidDid(did)) throw new Error('bad DID')
    let url: URL
    if (did.startsWith('did:plc:')) url = new URL('/' + did, this.plc)
    else if (/^did:web:[a-zA-Z0-9.-]+$/.test(did)) url = new URL('https://' + did.slice(8) + '/.well-known/did.json')
    else throw new Error('unknown DID method')
    const doc = await this.json(url)
    if (doc.id !== did) throw new Error('wrong DID document')
    const service = doc.service.find((s: { id: string }) => ['#atproto_pds', did + '#atproto_pds'].includes(s.id))
    const method = doc.verificationMethod.find((m: { id: string }) => ['#atproto', did + '#atproto'].includes(m.id))
    if (service?.type !== 'AtprotoPersonalDataServer' || !method?.publicKeyMultibase ||
        (method.controller && method.controller !== did)) throw new Error('bad DID document')
    const server = new URL(service.serviceEndpoint)
    if (server.protocol !== 'https:' || server.username || server.password) throw new Error('bad PDS')
    return { server: server.origin, key: 'did:key:' + method.publicKeyMultibase }
  }

  async blob(did: string, cid: string) {
    const { server } = await this.identity(did)
    return this.read(rpc(server, 'sync.getBlob', { did, cid }), maxBytes, 60_000)
  }

  async active(server: string, did: string) {
    const status = await this.json(rpc(server, 'sync.getRepoStatus', { did }))
    return status.did === did && status.active === true
  }

  async head(server: string, did: string) {
    return revision((await this.json(rpc(server, 'sync.getLatestCommit', { did }))).rev)
  }

  private async *pages(server: string, method: string, params: Record<string, string>) {
    const seen = new Set<string>()
    const listing = method === 'repo.listRecords'
    for (let pageNumber = 0; !listing || pageNumber < 100; pageNumber++) {
      const page = await this.json(rpc(server, method, params))
      const rows = listing ? page.records : page.repos
      if (!Array.isArray(rows) || rows.length > Number(params.limit)) throw new Error('bad page')
      if (!rows.length) return
      yield page
      if (page.cursor == null || page.cursor === '') return
      if (typeof page.cursor !== 'string' || page.cursor.length > 4096 || seen.has(page.cursor)) throw new Error('bad cursor')
      seen.add(page.cursor)
      params.cursor = page.cursor
    }
    throw new Error('page limit exceeded')
  }

  async *discover() {
    for (const collection of own) {
      for await (const page of this.pages('https://bsky.network', 'sync.listReposByCollection', { collection, limit: '1000' })) {
        for (const { did } of page.repos) if (typeof did === 'string' && isValidDid(did)) yield did as string
      }
    }
  }

  async *list(server: string, did: string, collection: string) {
    for await (const page of this.pages(server, 'repo.listRecords', { repo: did, collection, limit: '100' })) {
      for (const { uri, cid } of page.records) {
        const path = parseRecordAddress(uri)
        if (path?.repo !== did || path.collection !== collection || typeof cid !== 'string' || !cid || cid.length > 256)
          throw new Error('bad record listing')
        // Detach the key from the listing URI so a slice cannot retain a large response.
        yield { collection, rkey: Buffer.from(path.key).toString(), cid: cid as string }
      }
    }
  }

  async proof({ server, key }: Identity, did: string, { collection, rkey }: Path): Promise<Change> {
    const response = await this.read(rpc(server, 'sync.getRecord', { did, collection, rkey }), 5_000_000)
    if (!response.ok) {
      const error = (await response.json().catch(() => ({}))).error
      if (inactiveErrors.has(error)) throw new Inactive()
      throw new Error('missing proof')
    }
    const car = new Uint8Array(await response.arrayBuffer())
    const records = await verifyRecords(car, did, key)
    const record = records.find(r => r.collection === collection && r.rkey === rkey)?.record
    const cid = record ? await cidForLex(record) : null
    // An empty set of reachable records alone cannot establish absence.
    const result = await verifyProofs(car, [{ collection, rkey, cid }], did, key)
    if (!result.verified.length) throw new Error('unproven path')
    const { root, blocks } = await readCarWithRoot(car)
    const commit = await new MemoryBlockstore(blocks).readObj(root, def.commit)
    return {
      collection, rkey, rev: revision(commit.rev), cid: cid?.toString() ?? null,
      value: record ? lexToJson(record) as Record<string, unknown> : null,
    }
  }
}
