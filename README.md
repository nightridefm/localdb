# localdb

Reactive local-first SQLite for the browser. localdb syncs Postgres data
through a pluggable sync transport (such as `@nightride/localsync`) into an
OPFS-backed [sqlite-wasm](https://sqlite.org/wasm) database and serves live
queries from worker threads. The main thread subscribes, receives UTF-8
JSON bytes, and parses only when a result actually changed.

## Guarantees

- **Off the main thread.** One writer worker owns sync; a pool of reader
  workers runs queries. A slow query never blocks sync, and a sync burst
  never blocks reads.
- **Raw SQLite SQL.** Queries are plain SQL strings with `?` params.
- **Change-driven.** A commit re-runs only the queries that read the
  touched tables, and a result that did not change ships nothing.
- **Consistent screens.** In the default `fence` mode every query in a
  tick reads one committed snapshot, and a read issued after a commit
  reflects it.
- **Atomic sync.** The transport writes each transaction inside the
  write fence, so readers never see half of one, and stores its sync
  position in the same transaction, so sync resumes from the last commit.
- **Crash-safe by resync.** A tab that dies in the middle of a commit
  leaves a broken file; the next writer detects that and syncs the database
  from scratch.
- **Multi-tab.** One tab syncs, every tab reads the same OPFS file, and
  leadership fails over automatically.
- **Fails loudly.** A failing query delivers an `error`; an environment
  that cannot run (no OPFS, workers that keep dying) reports a terminal
  `unsupported` status instead of spinning.
- **Disposable cache.** The local database can always be wiped and
  re-synced. Durability is Postgres's job.

## Browser support

The writer probes OPFS at boot and picks a connection mode:

| Mode     | Browsers              | Topology |
| -------- | --------------------- | -------- |
| `multi`  | Chrome/Edge 121+      | Writer + N readers, each with its own handle. Multi-tab. |
| `baton`  | Safari 16.4+, Firefox | Readers share read-only handles; the writer takes an exclusive handle per commit. Multi-tab. |
| `single` | Older OPFS browsers   | One connection on the writer worker. Single tab. |

## Install

```
pnpm add @nightride/localdb
```

The package ships compiled JS + type declarations and is consumed through a
bundler (Vite, esbuild, webpack). `@sqlite.org/sqlite-wasm` is its only
runtime dependency; React (for the hook) and `@prisma/internals` (for the
codegen CLI) are optional peers.

Release tarballs are attached to each GitHub release. Installing from git
(`github:nightridefm/localdb`) also works: `prepare` builds `dist/`. pnpm
10+ blocks git-dependency build scripts by default, so allow it once in the
consumer's `pnpm-workspace.yaml`:

```yaml
onlyBuiltDependencies:
  - '@nightride/localdb'
```

## Quick start

**1. Generate model metadata** (optional, recommended). From a Prisma schema:

```
pnpm exec localdb-generate-models schema.prisma src/gen/models.ts
```

The module holds per-model column metadata, SQLite DDL, row types and
bound SQL helpers. Metadata is what makes booleans, JSON columns, scalar
lists and timestamps arrive correctly typed; tables without such columns
work without it.

**2. Register the sync transport** in your writer worker entry:

```ts
// writer.worker.ts
import { registerSyncTransport } from '@nightride/localdb/writer.worker';
import { localsyncTransport } from '@nightride/localsync';
registerSyncTransport('localsync', localsyncTransport);
```

**3. Create the database.**

```ts
import { LocalDb } from '@nightride/localdb';
import { models, ddlFor } from './gen/models.ts';

const db = new LocalDb(
  {
    dbName: 'app.db',
    schemaVersion: 3, // bump to start a fresh file + resync
    schemaSql:
      ddlFor('artist', 'track') +
      `CREATE INDEX IF NOT EXISTS idx_track_artist ON track(artist_id);`,
    models,
    sync: {
      transport: 'localsync',
      options: { url: 'wss://example.com/sync', tokenUrl: '/sync-token', wants: [{ rule: 'tracks' }] },
    },
    fts: [{ table: 'track', columns: ['title'] }],
  },
  {
    writer: new Worker(new URL('./writer.worker.ts', import.meta.url), { type: 'module' }),
    spawnReader: () =>
      new Worker(new URL('@nightride/localdb/reader.worker', import.meta.url), { type: 'module' }),
  }
);
```

`options` go to the transport as they are (they must be
structured-cloneable).

**4. Read.**

```ts
// Live: fires with the first result, then only on change.
const stop = db.subscribe(
  { sql: 'SELECT * FROM track WHERE artist_id = ? ORDER BY created_at DESC', params: [id] },
  (result) => render(result.rows)
);

// One-shot (route loaders). Calls in the same microtask share one
// worker message and one snapshot.
const rows = await db.query('SELECT count(*) AS n FROM track');
```

React:

```tsx
import { useLiveQuery } from '@nightride/localdb/react';

function Tracks({ artistId }: { artistId: string }) {
  const { rows, isLoading, error } = useLiveQuery<TrackRow>(db, {
    sql: 'SELECT * FROM track WHERE artist_id = ? ORDER BY created_at DESC',
    params: [artistId],
  });
  // ...
}
```

## API

### `LocalDb`

| Member | Purpose |
| ------ | ------- |
| `new LocalDb(config, { writer, spawnReader })` | Boot the writer and the reader pool. |
| `subscribe(spec, listener)` | Live query; returns an unsubscribe. Identical `(sql, params)` share one execution. |
| `query(sql, params?)` | One-shot read; rejects on SQL error. |
| `peek(spec)` | Last snapshot of a query that is live or was within `gcTimeMs`, or null. |
| `ready()` | Resolves when sync and the read topology are up; rejects on `unsupported`. |
| `onSyncStatus(listener)` | `connecting`, `live`, `paused`, `error`, `failed`, `unsupported`. The current state is replayed to late listeners. |
| `pauseSync()` / `resumeSync()` | Stop and restart this tab's sync; reads keep serving local data. |
| `syncCommand(payload)` | Send a command to the active sync transport, in whichever tab it runs. The last one is repeated to every transport that starts later. |
| `analyze()` | Time, EXPLAIN and size every query recorded this session against the local data. |
| `onAdvice(listener)` | Index-advisor findings (with `advise: true`). |
| `getConnMode()` | `'multi' \| 'baton' \| 'single'`, or null before ready. |
| `destroy()` | Terminate workers and settle everything pending. |

A `QuerySpec` is `{ sql, params?, delta?, deltaKey?, priority?, minIntervalMs?, gcTimeMs? }`.
`delta: true` ships only changed rows (keyed by `deltaKey`, default `id`)
and keeps unchanged row objects referentially identical, which suits large
lists with small churn. A failing query delivers a result with `error`
set and the last good `rows`; the next success clears it.
A query subscribed again within `gcTimeMs` (default 30 s) shows its last
snapshot at once, and the fresh result replaces it; `gcTimeMs: 0` starts
from loading instead.

### Configuration

All fields of `LocalDbConfig` (full doc comments in `src/types.ts`):

| Field                 | Default          | Purpose |
| --------------------- | ---------------- | ------- |
| `dbName`              | required         | Database name; the OPFS file is `<dbName>@v<schemaVersion>`. |
| `schemaSql`           | required         | DDL applied to the database. |
| `schemaVersion`       | required         | Bump to start a fresh file and resync. Open tabs on another version keep theirs. |
| `sync`                | required         | `{ transport, options }`: the registered sync transport and its options. |
| `models`              | -                | Model metadata for typed delivery. |
| `fts`                 | -                | FTS5 trigram mirrors to maintain. |
| `readMode`            | `'fence'`        | `'fence'` or experimental `'seqlock'` (see `docs/design.md`). |
| `alignCommits`        | off              | Run all live queries on one reader so a render never mixes commits. |
| `attach`              | -                | Read-only ATTACH of other localdb files for cross-database joins. |
| `attachReaders`       | 1                | Pool members that open the attached files. |
| `maxUpdateHz`         | 10               | Ceiling for reactive delivery. |
| `readers`             | cores - 2, max 4 | Reader pool size. |
| `advise`              | off              | Report unindexed full-table scans per new query. |
| `parkHiddenAfterMs`   | 0 (off)          | Tear down the reader pool after the tab is hidden this long. |
| `pauseSyncWhenHidden` | off              | Pause sync while every tab of this database is hidden. |
| `forceConnMode`       | -                | Testing override for the connection-mode probe. |

### Sync transports

A transport (`SyncTransport`, `SyncTransportFactory`, `TransportContext`
in `src/sync/transport.ts`) is the only way data reaches the database. The
leader tab's writer calls its factory with a context and the config's
`options`:

- `run(fn)` gives exclusive write access inside the write fence; the
  writer flushes before `run` resolves.
- `committed(tables, rows)` broadcasts a committed transaction to every
  reader.
- `status(s)` reports `connecting`, `live`, `error` or `failed`. The FTS
  mirrors are built when `live` first arrives, before the app sees it.

`start()` and `stop()` follow leadership and pausing; `command(payload)`
receives `LocalDb.syncCommand`: the last command replaces the ones before
it, and a transport that starts later gets it after `start()`. The
transport writes values in their stored form (below).

### Frames (several panes in one window)

Same-origin iframes can run on the top-level document's workers instead of
starting their own. In the window, serve each database; in every document,
use the window's when there is one:

```ts
// top-level document
const db = new LocalDb(config, workers);
const stop = serveFrames(db); // call stop() when db is destroyed

// frame
const remote = framePort(config.dbName); // null in a top-level document
const db = new LocalDb(config, remote ? { remote } : workers());
```

A remote client behaves like any other `LocalDb`: live queries, one-shots,
deltas and sync status are the same, and a query several panes share runs
once per commit. `pauseSync`, `resumeSync` and `syncCommand` act on the
window's writer, so they affect every pane.

- Only connect to a host that outlives the client: a frame to its top-level
  document. A popped-out window is its own host.
- Both sides must use the same database name, `schemaVersion`, `schemaSql`,
  `models`, `attach`, `attachReaders`, `fts` and read settings. Otherwise the
  client gets a terminal `unsupported` status with reason `host-mismatch`:
  reload the window. Reason `host-closed` means the window destroyed its
  `LocalDb`.
- Without `framePort`/`serveFrames`: pass one end of a `MessageChannel` as
  `remote` and give the other to `db.accept(port)`.

### Other exports

- `bindModels(models)` -> `{ rowJson, ddlFor }` (the
  generated module re-exports these), `jsonBool(expr)`, `ftsName(table)`.
- `validateModels`, `validateAttach`: the boot-time checks, for tests.
- `queryKey`, `hashString`.
- `trigramSimilarity`, `wordSimilarity`, `searchSimilarity`,
  `registerSimilarityUdf`: the trigram scorers behind the SQL UDFs.

## Query dialect

- **Timestamps are ISO-8601 UTC text**, as the transport writes them. Compare with
  `strftime('%Y-%m-%dT%H:%M:%fZ','now')`, never bare `datetime('now')`.
- **Booleans** are stored as 1/0 (so `WHERE is_active` works) and
  delivered as `true`/`false` when model metadata declares them.
- **JSON and scalar-list columns** are stored as JSON text and delivered
  parsed.
- **`__json` aliasing:** a select item whose value is JSON text (a
  `rowJson(...)` subselect, a `json_group_array(...)`) must be aliased
  `AS <name>__json`; it is embedded as a real JSON value under `<name>`:

  ```ts
  const sql = `
    SELECT t.*,
      (SELECT ${rowJson('artist', 'a')} FROM artist a WHERE a.id = t.artist_id) AS artist__json
    FROM track t
  `;
  // rows are { ...track, artist: { ...artist } | null }
  ```

- **FTS5 trigram search:** with `fts: [{ table, columns }]`, query the
  mirror: `t.rowid IN (SELECT rowid FROM track_fts WHERE title LIKE '%syn%')`.
  Commits to the base table invalidate mirror queries.
- **Fuzzy search:** every connection has pg_trgm-compatible UDFs.
  `similarity(a, b)` follows pg_trgm, for letters of any script; `word_similarity(query, text)`
  scores the best word window, for ranking; `search_similarity(query, text)`
  requires every query word to match, for filters (adding a word only
  narrows the result).
- **Cross-database joins:** with
  `attach: [{ alias: 'tenant', dbName: 'tenant.db', schemaVersion: 3 }]` (the
  version the tenant database's own `LocalDb` uses), name the alias in the SQL (`JOIN tenant.standard_line s ...`). Not
  available in `single` mode, and not transactional across files.

## How it works

One writer worker per database (elected across tabs with a Web Lock)
runs the sync transport, which applies each transaction inside the write
fence; the writer flushes and broadcasts a commit notice naming the
touched tables. Reader workers hold their own handles on the same OPFS
file; each knows its queries' table dependencies (from SQLite's
authorizer), re-runs the dirty ones on a throttled tick under a shared
Web Lock, builds each result as one JSON string inside SQLite, hashes it
in the wasm heap, and transfers the bytes only when the hash changed.

Details, guarantees and measurements: [docs/design.md](docs/design.md).
Benchmarks: [bench/README.md](bench/README.md).

Headline numbers (headless Chrome, 4 readers under continuous writes):
0.24 ms read p50 at 100k rows, ~13,000 reads/s, 3 ms commit-to-subscriber
p50, 0 staleness violations.

## Development

```
pnpm install
pnpm check      # tsc --noEmit + format check
pnpm lint       # oxlint --type-aware
pnpm test       # node tests (TZ=America/New_York) + codegen drift check
pnpm smoke      # headless Chrome e2e across multi / baton / single
pnpm build      # publishable dist/
pnpm harness    # serve http://127.0.0.1:8077/smoke/ and /bench/concurrency.html
pnpm bench      # node type-fidelity (delivery) bench
```

CI runs check, lint, test, build and the browser smoke. A `v*` tag whose
version matches `package.json` publishes the packed tarball to a GitHub
release.

## License

MIT
