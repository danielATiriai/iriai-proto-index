import { lookup } from 'node:dns/promises'
import { get } from 'node:https'
import { BlockList, isIP } from 'node:net'
import type { IncomingMessage } from 'node:http'

const reserved = new BlockList()
for (const subnet of [
  '0.0.0.0/8', '10.0.0.0/8', '100.64.0.0/10', '127.0.0.0/8', '169.254.0.0/16',
  '172.16.0.0/12', '192.0.0.0/24', '192.0.2.0/24', '192.88.99.0/24', '192.168.0.0/16',
  '198.18.0.0/15', '198.51.100.0/24', '203.0.113.0/24', '224.0.0.0/3',
  '2001::/23', '2001:db8::/32', '2002::/16', '3fff::/20',
]) {
  const [ip, bits] = subnet.split('/')
  reserved.addSubnet(ip, Number(bits), isIP(ip) === 4 ? 'ipv4' : 'ipv6')
}
const globalV6 = new BlockList()
globalV6.addSubnet('2000::', 3, 'ipv6')

export function publicAddress(ip: string) {
  if (isIP(ip) === 4) return !reserved.check(ip)
  return isIP(ip) === 6 && globalV6.check(ip, 'ipv6') && !reserved.check(ip, 'ipv6')
}

const queues = new Map<string, Array<() => void>>()
async function limited<T>(host: string, work: () => Promise<T>) {
  const queue = queues.get(host) ?? []
  queues.set(host, queue)
  await new Promise<void>(resolve => {
    queue.push(resolve)
    if (queue.length <= 5) resolve()
  })
  try {
    return await work()
  } finally {
    queue.shift()
    queue[4]?.()
    if (!queue.length) queues.delete(host)
  }
}

export class ResponseTooLarge extends Error {}

export type Read = (url: URL, max: number, timeout?: number) => Promise<Response>

// Resolve once per hop and pin the checked address while retaining the original
// hostname for TLS. Don't reuse sockets or forward credentials across origins.
export function publicReader(resolve = lookup, request = get): Read {
  return async (url, max, timeout = 10_000) => {
    const signal = AbortSignal.timeout(timeout)
    if (url.protocol !== 'https:' || url.username || url.password) throw new Error('invalid public URL')
    const expired = new Promise<never>((_, reject) =>
      signal.addEventListener('abort', () => reject(signal.reason), { once: true }))
    for (let hop = 0; hop <= 4; hop++) {
      const host = url.hostname.replace(/^\[|\]$|\.$/g, '')
      const target = url
      const result = await Promise.race([expired, limited(host, async () => {
        signal.throwIfAborted()
        const { address, family } = await Promise.race([resolve(host), expired])
        if (!publicAddress(address)) throw new Error('non-public server')
        const response = await new Promise<IncomingMessage>((resolve, reject) => {
          request(target, {
            signal, agent: false, family,
            lookup: (_host, _options, callback) => callback(null, address, family),
          }, resolve).on('error', reject)
        })
        const status = response.statusCode!
        if ([301, 302, 303, 307, 308].includes(status) && response.headers.location) {
          response.destroy()
          return new URL(response.headers.location, target)
        }
        const chunks: Buffer[] = []
        let size = 0
        for await (const chunk of response) {
          size += chunk.length
          if (size > max) throw new ResponseTooLarge('response too large')
          chunks.push(chunk)
        }
        return new Response(status === 204 || status === 304 ? null : Buffer.concat(chunks), {
          status, headers: { 'content-type': response.headers['content-type'] ?? '' },
        })
      })])
      if (result instanceof Response) return result
      if (result.protocol !== 'https:' || result.username || result.password) throw new Error('invalid redirect')
      url = result
    }
    throw new Error('redirect limit')
  }
}

export const readPublic = publicReader()
