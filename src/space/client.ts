import { P256Keypair } from '@atproto/crypto'
import { createSpaceSigHeaders, encapsulate, formatMacRequest, RECORD_MAC_PROFILE } from '@atproto/space'
import { isValidDid, isValidRecordKey } from '@atproto/syntax'
import { locationNsid } from '../contracts/items/contracts.js'
import { types, type Row } from './records.js'

export interface SpaceConfig {
  space: string
  owner: string
  key: string
  accounts: string[]
}

export interface Reader {
  writers: Map<string, boolean>
  records(repo: string): Promise<Row[]>
  blob(repo: string, cid: string): Promise<Response>
}

export class SpaceGone extends Error {}
export class WriterGone extends Error {}

function required(value: unknown): string {
  if (typeof value !== 'string' || !value) throw new Error('invalid account server response')
  return value
}

async function json(response: Response) {
  const data = await response.json()
  if (response.status === 400 && data.error === 'SpaceNotFound') throw new SpaceGone()
  if (response.status === 400 && ['RepoNotFound', 'RepoSuspended', 'RepoDeactivated', 'RepoTakendown'].includes(data.error))
    throw new WriterGone()
  if (!response.ok || !data || typeof data !== 'object') throw new Error('account server error')
  return data
}

async function* pages(get: (cursor: string) => Promise<Record<string, unknown>>, field: string) {
  const seen = new Set<string>()
  let cursor = ''
  do {
    if (seen.has(cursor)) throw new Error('repeated page')
    seen.add(cursor)
    const page = await get(cursor)
    const rows = page[field]
    if (!Array.isArray(rows)) throw new Error('missing page')
    yield* rows
    cursor = page.cursor === undefined ? '' : required(page.cursor)
  } while (cursor)
}

export function accountServer(pds: string, plc: string, identifier: string, password: string, request = fetch) {
  const base = pds + '/xrpc/com.atproto.'
  const post = (method: string, body: object) => request(base + method, {
    method: 'POST', redirect: 'error', signal: AbortSignal.timeout(15_000),
    headers: { 'content-type': 'application/json' }, body: JSON.stringify(body),
  }).then(json)

  // Reuse the login across spaces and minutes. Each sync still gets a new credential.
  const signIn = () => post('server.createSession', { identifier, password }).then(v => required(v.accessJwt))
  let login: Promise<string> | undefined
  return async ({ space, owner }: SpaceConfig): Promise<Reader> => {
    const get = (method: string, params: Record<string, string>, headers: Record<string, string>) =>
      request(base + 'space.' + method + '?' + new URLSearchParams({ space, ...params }), {
        headers, redirect: 'error', signal: AbortSignal.timeout(30_000),
      })
    login ??= signIn()
    let token: string
    try {
      const session = login
      let response = await get('getDelegationToken', {}, { authorization: 'Bearer ' + await session })
      if (response.status === 401) {
        await response.body?.cancel()
        if (login === session) login = signIn()
        response = await get('getDelegationToken', {}, { authorization: 'Bearer ' + await login })
      }
      token = required((await json(response)).token)
    } catch (err) {
      login = undefined
      throw err
    }
    const keypair = await P256Keypair.create()
    const auth = await post('space.authorizeSpaceSync', { space, credentialKey: keypair.did(), delegationToken: token })
    const authorization = 'Atproto-Space-Credential ' + required(auth.credential)
    async function signed(audience: string, kem?: string) {
      const { headers } = await createSpaceSigHeaders({
        authorization, audience: audience as `did:${string}:${string}`, keypair,
      })
      if (kem) {
        const { keyShare } = await encapsulate(`did:key:${kem}`)
        headers['accept-signature'] = formatMacRequest(RECORD_MAC_PROFILE, keyShare)
      }
      return headers
    }

    const writers = new Map<string, boolean>()
    for await (const row of pages(async cursor =>
      get('listWriters', cursor ? { cursor } : {}, await signed(owner)).then(json), 'repos')) {
      const active = row.$type === 'com.atproto.space.defs#repoWrite'
      if (!isValidDid(required(row.repo)) || (!active && row.$type !== 'com.atproto.space.defs#repoRemoved'))
        throw new Error('invalid writer')
      writers.set(row.repo, active)
    }
    return {
      writers,
      async records(repo) {
        const doc = await request(plc + '/' + repo, { redirect: 'error', signal: AbortSignal.timeout(10_000) }).then(json)
        const kem = required(doc.verificationMethod.find((m: { id: string }) =>
          m.id === repo + '#atproto_kem' || m.id === '#atproto_kem')?.publicKeyMultibase)
        const rows: Row[] = []
        for await (const row of pages(async cursor =>
          get('listRecords', { repo, limit: '100', ...(cursor ? { cursor } : {}) }, await signed(repo, kem)).then(json), 'records')) {
          const { collection, rkey } = row
          if (!isValidRecordKey(required(rkey))) throw new Error('invalid key')
          required(collection)
          required(row.cid)
          if (collection !== locationNsid && !types.some(t => t.collection === collection)) continue
          // listRecords can omit values. Never use a space-qualified server URI.
          const record = row.value === undefined
            ? await get('getRecord', { repo, collection, rkey }, await signed(repo, kem)).then(json)
            : row
          if (!record.value || typeof record.value !== 'object' || Array.isArray(record.value)) throw new Error('missing value')
          rows.push({ collection, rkey, cid: required(record.cid), value: record.value })
        }
        return rows
      },
      async blob(repo, cid) {
        return get('getBlob', { repo, cid }, await signed(repo))
      },
    }
  }
}
