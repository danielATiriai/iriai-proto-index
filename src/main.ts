import { createServer } from 'node:http'
import { connect, migrate, searchWriterSeen } from './db.js'
import { Ingester } from './ingest/ingester.js'
import { Projector } from './ingest/projector.js'
import { createQueryServer } from './query/server.js'
import { SearchControl, controlPool } from './search/control.js'
import { PostgresBackend, searchPool } from './search/postgres.js'
import { SearchStats } from './search/stats.js'
import { Space } from './space/index.js'
import { accountServer } from './space/client.js'
import { FileCache } from './query/files.js'
import { itemSettings, loadSettings } from './settings.js'

// One image, two Railway services: ROLE=ingester reads Jetstream and keeps
// the index; ROLE=query serves getEvent and queryEvents. ROLE=all runs both
// in one process for local work.
const settings = loadSettings()
const log = (msg: string) => console.log(`[${settings.role}] ${msg}`)
const db = connect(settings.databaseUrl, log)
// From PR 2 neither role contacts Elasticsearch (spec 5.1, 5.2): search runs
// on Postgres, and Elasticsearch can sleep.
await waitFor('PostgreSQL', () => migrate(db))
log(
  (await searchWriterSeen(db))
    ? 'search: this service\'s connections are marked as writers of event_docs'
    : 'search: WARNING: iriai.search_writer is not set on this service\'s connections (a pooler may drop it); each ingestion write will clear Postgres\'s verification',
)

let ingester: Ingester | undefined
if (settings.role !== 'query') {
  const projector = new Projector({ db, plcUrl: settings.plcUrl, log })
  ingester = new Ingester(settings, db, projector, log)
  await ingester.start()
}

const stats = settings.role !== 'ingester' ? new SearchStats(db, log) : undefined
stats?.start()

const items = settings.role === 'ingester' ? undefined : itemSettings(process.env)
const spaces: Space[] = []
let cache: FileCache | undefined
let timer: NodeJS.Timeout | undefined
if (items) {
  const open = accountServer(items.pds, settings.plcUrl, items.identifier, items.password)
  cache = new FileCache()
  for (const config of items.spaces) spaces.push(new Space(config, open, log))
  const refresh = () => {
    for (const space of spaces) void space.refresh().then(() => cache?.prune()).catch(() => log('space upkeep failed'))
  }
  refresh()
  timer = setInterval(refresh, 60_000)
}

const ingestionHealth = () => (ingester ? { ingester: { healthy: ingester.healthy, ...ingester.status, scale: ingester.scale.last ?? null } } : {})
const server =
  settings.role === 'ingester'
    ? createServer((_req, res) => {
        // 503 once the stream has been down for a minute, so a monitor sees it.
        const ok = ingester!.healthy
        res.statusCode = ok ? 200 : 503
        res.setHeader('content-type', 'application/json')
        res.end(JSON.stringify({ ok, ...ingestionHealth() }))
      })
    : createQueryServer({
        db,
        search: {
          postgres: new PostgresBackend(db, searchPool(settings.databaseUrl, log)),
          control: new SearchControl(controlPool(settings.databaseUrl, log)),
          stats,
        },
        ...settings,
        health: ingestionHealth,
        spaces, cache,
      })
server.listen(settings.port, () => log(`listening on ${settings.port}`))

for (const signal of ['SIGTERM', 'SIGINT'] as const) {
  process.on(signal, async () => {
    log(`${signal}: stopping`)
    clearInterval(timer)
    server.close()
    cache?.close()
    await ingester?.stop()
    stats?.stop()
    await stats?.flush().catch(() => {})
    await db.end()
    process.exit(0)
  })
}

/** Waits for a dependency at start-up for as long as it takes, rather than crash-looping. */
async function waitFor(name: string, fn: () => Promise<unknown>): Promise<void> {
  for (let attempt = 1; ; attempt++) {
    try {
      await fn()
      return
    } catch (err) {
      log(`${name} not ready (${(err as Error).message}); retrying`)
      await new Promise((r) => setTimeout(r, Math.min(10_000, 1_000 * attempt)))
    }
  }
}
