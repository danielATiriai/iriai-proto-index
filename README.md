# iriai-proto-index

## Specs and plans

Do not add or maintain specs or plans in this repository. Open or update a PR in [iriai-spec](https://github.com/danielATiriai/iriai-spec) for product decisions, design, or implementation plans, and link the spec PR from the implementation PR. [Imported decisions and plans](https://github.com/danielATiriai/iriai-spec/blob/main/iriai-proto-index/legacy-specs/SPEC.md)

Iriai's PlaceProto ingestion, index and query API for YC (slices 1.4 and 1.5; BUILD-003, 004, 005). It reads community calendar events and `app.iriai.proto.event` sidecars from Bluesky's public Jetstream, keeps every complete event-plus-sidecar pair in PostgreSQL, searches them there, and serves them through `app.iriai.proto.getEvent` and `app.iriai.proto.queryEvents`. The contracts are [iriai-proto v0.1.0](https://github.com/danielATiriai/iriai-proto/releases/tag/v0.1.0); the behaviour follows the PlaceProto specification §§4, 5 and 9.

Event access is **interim** (D-14): open, with no key, and per-caller rate limits.

## Query API

Base URL: `https://query.iriai.app` (Railway service `query` in the `placeproto` project).

**Staging copy:** `https://query.staging.iriai.app` runs the `staging` branch, to try a change before its release. It has its own ingester, database and cursor key, and no copy of production's data: it reads the steward's events in full at its first start and then follows the public stream, so events other accounts published before that are missing. It has no `GITHUB_ALERT_TOKEN`, so its alerts are only logged, and no Elasticsearch.

```
GET /xrpc/app.iriai.proto.queryEvents?latitude=37.785054&longitude=-122.429827
GET /xrpc/app.iriai.proto.queryEvents?sort=startsAt&windowStart=2026-10-15T00:00:00-07:00
GET /xrpc/app.iriai.proto.getEvent?uri=at://did:plc:kd5s7zyp7nje43ievnqhgzrr/app.iriai.proto.event/3mxrq3w4c2l2y
GET /xrpc/_health
```

`queryEvents` takes `latitude` and `longitude` (decimal-degree strings), `radiusMeters`, a box (`west`, `south`, `east`, `north`; west > east crosses the antimeridian), `windowStart` and `windowEnd`, `author` (up to 25 DIDs), `eventUri`, `sort` (`distance`, the default with a coordinate, or `startsAt`), `limit` (1 to 100, default 50) and `cursor`. It returns `{ events, cursor? }`. Each event is an `app.iriai.proto.defs#eventView` with its `version` (both record CIDs).

- **Distance** is great-circle (arc) distance in meters. Resolved locations come first, nearest first. Ties go by sidecar AT-URI. Unresolved locations (addresses and bare Foursquare ids, until provider lookup in slice 4.3) come last. Any geographic bound excludes them.
- **Time** filtering is interval overlap with inclusive starts and exclusive ends. An event with no end is a point in time. An event with no start never matches a time filter.
- **Cursors** are opaque and encrypted. Each one is bound to the query's parameters and to a point-in-time snapshot. A cursor expires after 15 idle minutes or one hour (`CursorExpired`), and one used with different parameters gets `InvalidCursor`. Results that were deleted or orphaned after the snapshot are dropped, so a page can be short while still returning a cursor.
- **Errors:** `InvalidRequest`, `InvalidCursor` and `CursorExpired` (400). `SidecarNotFound` and `EventNotFound` (404). `RateLimitExceeded` (429, with `Retry-After`). `ServiceUnavailable` (503, never an empty page when the index is down).

The method lexicons (`getEvent`, `queryEvents`) are published in contracts v0.2.0 (BUILD-013). This service answers the shapes in the specification.

## Public items

The ingester collects public records by default on both copies. The query service opens public reads only with `ITEM_MODE=public`. The same item queries and file paths described below use public data when the Authorization header is absent. A valid bearer key selects only its space. An invalid key always returns 401 while reads are enabled.

- The listener discovers accounts from Iriai posts, places, Locations and event sidecars at startup and daily through Bluesky's collection directory. Jetstream also reports new publishers. A community event alone does not qualify its author. If the last qualifying record changes, the listener compares the account and checks up to 100 additional candidates for a valid replacement before publishing.
- The stream saves new publishers before advancing its cursor. Up to ten background workers check accounts, one worker per account. An inactive account is hidden immediately. Startup compares all saved publishers again.
- Each report prompts a signed record or absence check at the current account server. The listener checks heads every five minutes and compares listings on change, on return, on a move and daily. Only verified differences affect the public projection. A record absent from both the stream and the listing can go undiscovered. Each collection listing stops after 100 pages. Workers stop starting requests after four minutes per account and retry incomplete comparisons without publishing a partial result.
- The existing `records` table stores verified copies under an `item:` prefix, separate from event ingestion. The added tables `item_accounts` and `items` store account state and up to 5,000 items per author in descending record-key order. Health at `/xrpc/_health` lists public accounts, their last check and `capped` under `publicItems`.
- The listener checks at most five proofs at once per account. It keeps at most 64,000 UTF-8 JSON bytes per record value and 16,000,000 across the account, in descending key order, reserving room for a qualifying record. Values that exceed either budget are omitted whole and set `capped`. A NUL in a key or string also excludes the record. Other updates and deletions still apply. A later comparison can admit a smaller replacement.
- A proven item deletion suppresses its old Location until the Location is removed or replaced. When both deletion and reuse happen between checks and no deletion was verified, the current signed pair counts as an edit, even if the creation time changed.
- Older proofs cannot undo a deletion. A server whose latest revision is older than what the index has seen, for example after a restore from a backup, changes nothing and does not hide the account. It can make deleted records public again once it signs a newer revision. Rebuilding an empty database loses revision history and reflects current servers immediately.
- An area search without `author` covers every served account. Unknown authors and those without a successful check for a day give empty lists or 404 by address. Inactive and hidden authors are omitted, with 403 if all requested authors are excluded. Public cursors continue past the last sort value and address. Deduplicate by URI when items change during paging.
- `checkedAt` reports the latest stream progress or successful check round. Before initial discovery completes or after an hour without either source of progress, public reads return 503 `NotReady`. Keyed reads have their own clock.
- Public files come from the writer's current server over HTTPS. The shared cache checks visibility on every request. Only recognized image and video types are served inline. SVG and other formats download as attachments.
- Public file responses share 100 MB of buffer space until they finish or disconnect. Callers share one 50 MB reservation per running download. After verification the reservation shrinks to the bytes retained for delivery. Verification can use temporary copies. Up to 256 requests can wait for space for 30 seconds. A full queue or expired wait returns 503 with `Retry-After: 1`. A response that makes no write progress for 15 seconds closes. Cached HEAD requests use only metadata.
- Per address, public reads allow 600 queries and 3,000 files per minute. Excess requests receive 429. `ITEM_GB_PER_DAY` defaults to 5 decimal GB across public queries and files. Files stop at 80% and queries at 100%, each with a logged alert and 503 until midnight UTC. The counter resets on restart. Keyed reads are independent.

### Controls and rollback

Enabling public reads requires Daniel's separate approval for each environment. Production also needs release approval. No settings change with this build. On query, `ITEM_HIDDEN` takes comma-separated DIDs and item URIs. Restart to apply it. Unset `ITEM_MODE` to restore key-only access, or set it to `off` to return 503 for all item reads. On ingester, `off` stops public collection and comparisons. Re-enabling triggers discovery and comparison. Event queries keep working. A code revert can leave the additive tables in place.

Record the Railway projection before enabling, check again after a day, weekly until launch and on each daily-limit alert. Production's $10 monthly increase is a stopping point. At $8 projected increase, switch off the affected item services and notify Daniel that day. On staging above $10 total, disable public reads and collection first, notify Daniel and check again a day later before stopping all three services if still over. Obtain approval before restarting. Restarts and rejected traffic can still increase costs.

## Private items on staging

The query process reads each enabled space at startup and every minute. It uses a read-only member of that space on the staging PDS. The ingester and Postgres have no role in these reads. Leave space settings empty in production. With no key configured, the space reader makes no requests.

Send the space key in the `Authorization: Bearer` header on every GET, including files. Keep it out of URLs. Responses use `Cache-Control: private, no-store`. Each caller address can make 600 authenticated queries and 3,000 file requests per minute.

- `/xrpc/app.iriai.proto.queryItems` returns `{ items, checkedAt, cursor? }`. Supply a radius with a point, a box, or an author. The coordinate, radius, box and author limits match `queryEvents`. All filters apply together. Repeat `author` or `kind` to select multiple DIDs or kinds (`post`, `place`, `event`). Only the attached Location puts an item in an area. A point alone can sort a box or account list.
- `sort` accepts `newest`, `start` or `distance` (requires a point). An event-only request defaults to start order, other requests to newest. Missing values sort last and addresses break ties. `endingAfter` excludes events ending before the given datetime, using the start if the end is absent and keeping unscheduled events. `limit` defaults to 50 and accepts 1–100. Repeat the filters with the returned cursor. Restart paging on `CursorExpired` after a change or restart.
- `/xrpc/app.iriai.proto.getItem?uri=at://did:plc:example/app.iriai.proto.post/example` returns one item or 404 `ItemNotFound`. The writer DID, collection and record key form the entire URI. The key selects the space even when the same URI exists in both.
- An item has `uri`, `cid`, `owner`, `kind`, the original `value`, optional `location` with its own `uri`, `cid` and `value`, and `files`. Each file has a `cid` and a relative `url` under `/files/<writer DID>/<cid>`. Files support single byte ranges. The query service verifies the CID on first download and keeps up to 2 GB on temporary disk, evicting least recently used copies first. Files over 50 MB or no longer referenced return 404. Failed downloads or a CID mismatch return 502.

Set `ITEM_READER` and `ITEM_PASSWORD` for the reader account. Use its main password because an app password cannot get a delegation token. `ITEM_PDS_URL` defaults to `https://pds.staging.iriai.app`. `PLC_URL` supplies the writer DID documents. Configure the test space first, then the real space, only after operator approval.

| Setting | Test data | Real content |
|---|---|---|
| Space reference | `ITEM_TEST_SPACE` | `ITEM_REAL_SPACE` |
| Space owner's DID | `ITEM_TEST_OWNER` | `ITEM_REAL_OWNER` |
| Allowed writer DIDs, comma-separated | `ITEM_TEST_ACCOUNTS` | `ITEM_REAL_ACCOUNTS` |
| Distinct secret bearer key | `ITEM_TEST_KEY` | `ITEM_REAL_KEY` |

Each read replaces one in-memory list. A failed read keeps the previous list. Health reports `spaces` with a `checkedAt` and an alert after ten minutes per active space. The acceptance script requires each read to be under two minutes old. Until the first read and after an hour without success, queries and files return 503 `NotReady`. A confirmed removal or an unconfigured writer returns 403 `AccountNotServed`. To withdraw service, empty the account lists first and leave keys, space references and owners in place for seven days so clients can clear their copies.

## Change stream

Iriai runs no stream of its own in YC (D-13). To follow PlaceProto events as they are written, read Bluesky's public Jetstream filtered to the two PlaceProto collections: the [stream recipe](docs/stream-recipe.md) explains how, with a runnable script (`node scripts/stream-recipe.mjs`) that resumes from a saved cursor inside Jetstream's 36-hour lookback. [Hosted feed status](docs/change-feed.md) is available alongside the public recipe. The **Stream check** workflow (spike 3) proves stop, restart and replay on the public stream.

## How it works

- **Ingester** (`ROLE=ingester`) subscribes to Jetstream for `community.lexicon.calendar.event` and `app.iriai.proto.event`, plus Iriai posts, places and Locations while public collection is enabled. Events are handled in order, and the cursor is checkpointed only after handling. A record is never replaced by an older repository revision, and a replay of the same revision is applied and projected again, so whatever failed the first time is redone. Each change is re-assembled into complete pairs:
  - A sidecar whose base event hasn't been seen fetches that event from the author's PDS. A timeout keeps it pending, never deleted.
  - Invalid records are kept out of the index and never repaired.
  - An inactive account's events leave search at once. A returning account's events come back only after a rebuild from its PDS succeeds; while its PDS can't be reached they stay out of search, and the rebuild is retried every minute.
  - Approved accounts (`APPROVED_ACCOUNTS`, by default the steward events.iriai.app) are listed in full at start, before the stream, so seeds written before ingestion began are indexed.
  - A failed event closes the connection and is replayed on reconnect, with backoff up to 30 s. Postgres and network outages are retried for as long as they last. An event that fails three times for any other reason is skipped and recorded in `skipped_events`.
  - A connection that sends nothing for a minute, or never opens, is replaced, even if it never reports closing. Account events arrive every second whatever the filter, so silence means the connection is dead.
  - The ingester's `/health` answers 503 once Jetstream has been disconnected for a minute.
  - Locations resolve locally: geo coordinates, and H3 cell centres.
- **Search on Postgres** (proposal "Search without Elasticsearch" v14, build 5e80472, with the packet amendment to D2 and D3 that Daniel chose on Nov 19: turn Elasticsearch off only; spec, approval and amendment in [the search decision record](https://github.com/danielATiriai/iriai-spec/tree/main/iriai-proto-index/legacy-specs/references/iriai-proto-index/docs/search-without-elasticsearch)). Every index change goes to Postgres's `event_docs` only; nothing writes to, reads from or connects to Elasticsearch. On its first start, and again whenever code that does not keep `event_docs` changes or truncates an ingestion table, the ingester fills `event_docs` and `index_state` from every stored sidecar, then compares both with the sidecars assembled again from the stored records (any difference is read again in a fresh snapshot, in full, before it counts). A comparison that still differs clears verification and voids the fill, so the next upkeep, within 10 minutes, fills again and compares. A database PR 1 verified is filled and compared once at the first start, keeping its verification meanwhile. Health shows the result (`search.pgVerified`). The comparison is assembled from the same stored rows as the projection, so it catches missed or stale rows, not an assembly bug.
  - **Writing ingestion tables by hand takes search down.** Any change to `records`, `accounts` or `index_state` from a connection without `iriai.search_writer=1` (psql, say) clears verification, and search answers 503 until the next upkeep fills and compares again, about 10 minutes. `checkpoints` and `skipped_events` can be changed safely.
  - **Scale check.** The query service records each day's calls and Postgres search timings, and every 10 minutes the ingester records the event count (`search_stats`, kept 90 days). It opens a GitHub issue, at most one per cause in 23 hours, when the scale trigger is met: `SEARCH_ON_EVENTS` events, or 3 days that each have at least `SEARCH_ON_MIN_CALLS` calls and a p95 of at least `SEARCH_ON_P95_MS` or a timeout rate over `SEARCH_ON_TIMEOUT_RATE`. It also opens one after a failed comparison and after 3 checks in a row find Postgres unverified. Switching a search engine back on is a later, separate change; this check only says when it is due. Query health shows the last check (`search.scale`). `SEARCH_ON_P95_MS` must be a histogram bucket edge (a multiple of 10 up to 500, or of 50 up to 2,000).
- **Query** (`ROLE=query`) serves the API from Postgres once it is verified; otherwise the answer is `ServiceUnavailable`. Every cursor Elasticsearch issued answers `CursorExpired`. It checks PostgreSQL to suppress results that stopped being complete. Rate limits are per caller, by the `X-Real-IP` address Railway's edge sets. `query.iriai.app` stays DNS-only on Cloudflare, since proxying it would make every caller a Cloudflare address. A paging session counts against the hourly limit only when an answer returns a cursor.
- **Health** (`/xrpc/_health`) reports the query service's deployed commit (`revision`, from Railway's `RAILWAY_GIT_COMMIT_SHA`; null without it), ingestion lag, sidecar counts by state, inactive accounts and accounts awaiting a rebuild, skipped events, the backend serving new sessions with its size (`index`), and the search state behind that choice (`search`).

## Configuration

| Variable | Used by | Default |
|---|---|---|
| `DATABASE_URL` | both | required |
| `ROLE` | both | `all` (both in one process) |
| `CURSOR_KEY` | query | required: 32 random bytes, base64 |
| `JETSTREAM_URL` | ingester | `wss://jetstream2.us-east.bsky.network/subscribe` |
| `JETSTREAM_START_CURSOR` | ingester | live, when no checkpoint is stored |
| `APPROVED_ACCOUNTS` | ingester | the steward, `did:plc:kd5s7zyp7nje43ievnqhgzrr` |
| `RATE_LIMIT_PER_MINUTE`, `PAGING_SESSIONS_PER_HOUR` | query | 120, 60 |
| `SERVICE_ID` | query | `query.iriai.app` |
| `GITHUB_ALERT_TOKEN` | ingester | none: search issues are only logged |
| `GITHUB_ALERT_REPO` | ingester | `danielATiriai/iriai-proto-index` |
| `SEARCH_ON_EVENTS`, `SEARCH_ON_MIN_CALLS`, `SEARCH_ON_P95_MS`, `SEARCH_ON_TIMEOUT_RATE` | ingester | 500000, 500, 250, 0.01 |

`SEARCH_BACKEND_FORCE` and `ELASTICSEARCH_URL` are no longer read. A revert to the PR 1 code is an emergency step only, not a recovery: it serves while PR 1 keeps verification and needs `SEARCH_BACKEND_FORCE=postgres` still set (PR 1 otherwise serves Elasticsearch, which has had no writes since this version deployed) and the Elasticsearch service deployed (PR 1 fails an event when Elasticsearch cannot be written). Once anything clears verification under PR 1, it can verify only against that stale index, so search answers 503 until a fix forward. The undo for a defect here is a fix forward.

## Development

```
npm ci
npm test                                   # unit tests
TEST_DATABASE_URL=postgres://… npm test   # everything, as CI runs it
npm run check-contracts                    # vendored contracts match the v0.1.0 release
node scripts/acceptance.mjs [base URL] [--commit <full hash>]   # live check of a deployed query service
node scripts/stream-check.mjs [host]       # spike 3: stop, restart and replay on public Jetstream
```

The **Acceptance** workflow runs the live check from GitHub against `https://query.iriai.app` (or another URL): it lists every sidecar the steward has published from its PDS, then checks that queryEvents near Peace Plaza returns exactly those events, nearest first and earliest first, a few per page, and that getEvent and the health report answer. The check fails when `ingestion.lagSeconds` is over 300, null or missing. Run by hand with `--commit`, it also fails unless `revision` is that commit.

`contracts/` is vendored from the v0.1.0 release bundle (SHA-256 in `contracts/SOURCE.json`). `src/contracts/location.ts` and `sidecar.ts` are copies of the release's source files. CI checks both against the release. To move to a new contracts release, replace them and update `SOURCE.json`.

The separate item contracts under `src/contracts/items/` come from [iriai-proto 5e8de4f3](https://github.com/danielATiriai/iriai-proto/tree/5e8de4f34662c49d52a9a2fc72fa1ab818cf2b76). The contract check compares the schema files, matcher and Location helper to that commit. The local `contracts.ts` loads only the schemas used here. The item tests use invented data and print elapsed time and RSS change for a 1,000-item read.


The database tests include signed account servers, simulated stream reports, a 5,001-item cap check and timing diagnostics for a search and a check round over 50,000 items of 1,000 accounts. Use a throwaway PostgreSQL server only. Before merge the driver also checks discovery and signed records against the network with a local database and follows Jetstream for ten minutes. Record the accounts and timings on the PR. After enabling reads, the acceptance script checks public health, a list and, when available, an item and file. Verify publication and deletion separately with approved test data.
