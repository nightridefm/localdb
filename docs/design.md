# localdb design

How localdb works and why it is built this way. The README covers what it
is and how to use it; this document covers the mechanisms, their
guarantees, and the measurements behind the choices.

## Topology

```
each tab   hooks / signals -- LocalDb client (subscriptions, snapshots, delta cache)
                 | one batched postMessage per tick (UTF-8 bytes, parse on change only)
           reader worker pool - own OPFS handles, query registry,
                 throttled scheduler, hash dedupe, priority lanes
                 ^ commit notices via BroadcastChannel (cross-tab)
ONE tab    writer worker (Web Locks leader election; idle standbys elsewhere)
           sync transport -> fenced transactions -> flush -> notice
           FTS mirrors built at the first 'live'
```

Three kinds of thread, one job each:

- **Writer worker** (`src/worker/writer.worker.ts`): the only writer. Runs
  the sync transport, which commits in fenced transactions, and broadcasts
  a `CommitNotice` (`{seq, tables, rows}`) after every commit.
- **Reader workers** (`src/worker/reader.worker.ts` + `ReadService`): own
  connections on the same file. Each keeps a registry of live queries and
  their table dependencies, re-runs the dirty ones on a throttled tick, and
  ships only results whose hash changed.
- **Main thread** (`src/client/LocalDb.ts`): routing and snapshots only. No
  SQL, no diffing; it parses a result once, when it changed.

The local database is a disposable cache. Durability is Postgres's job, so
the writer runs `synchronous=OFF` with an in-memory journal, and every
recovery path is "start over and resync": a new file on a `schemaVersion`
bump, the same file emptied after a crash (below).

## Connection modes

The writer probes OPFS at boot (`resolveConnMode`) and the client builds
the matching topology:

| Mode     | Requires                                         | Browsers              | Topology |
| -------- | ------------------------------------------------ | --------------------- | -------- |
| `multi`  | two `readwrite-unsafe` sync access handles       | Chrome/Edge 121+      | Writer + N readers, each with a persistent handle on the shared file. Multi-tab. |
| `baton`  | two `read-only` handles                          | Safari 16.4+, Firefox | Readers hold read-only handles inside read windows; the writer opens the exclusive readwrite handle only inside its write fence. Multi-tab. |
| `single` | OPFS SAHPool                                     | Older OPFS browsers   | One connection; the writer worker hosts the read service. Single tab. |

`multi` and `baton` share the `opfs-modes` VFS (`src/worker/vfs.ts`): every
worker holds its own access handle, SQLite-level locking is a no-op, and
the commit fence is the only cross-worker coordination. Readers enforce
read-only at the SQLite layer (`query_only`). The writer flushes its handle
after every commit, before the notice goes out: with `synchronous=OFF`
SQLite never calls `xSync`, and writes through one handle are not reliably
visible to another until `flush()`.

The probes use a private scratch file name per call. A shared name lets
concurrent tabs delete each other's probe file, misdetect, and boot into
different modes on the same database.

No OPFS (or Safari Private Browsing) is a terminal `unsupported` status,
not a spinner. Reader pools that keep crashing (more than 3 respawns
without a healthy pool) end the same way.

## The commit fence

A Web Lock per database (`ldb:fence:<dbName>`): the writer holds it
exclusive for a whole transaction, readers hold it shared per read window
(one tick, or one one-shot batch). It is not a freshness mechanism; it
exists so a reader never walks a half-written B-tree, which would return
silently wrong rows or `SQLITE_CORRUPT`. Web Locks queue fairly, so reads
cannot starve the writer. Measured overhead is about 0.05 ms per read.

Reader boot, the writer's open and dependency extraction take the fence
too: an unfenced open or prepare can read a schema page mid-commit (from
another tab's writer, for the writer's open), and in fence mode nothing
repairs a poisoned pager. The writer loads the wasm module before taking
the fence, so a booting tab does not stall the others for the download.

## Crash recovery

With the journal in memory, a worker that dies mid-commit (a closed tab, a
crashed renderer) leaves a half-written file that nothing can roll back. It
may fail to open, or open normally with a broken index. So every write
window is bracketed by a **write marker**, a one-byte file beside the
database (`<file>-dirty`): set and flushed before the first page is written,
cleared after the last one is flushed. Windows hold the exclusive fence, so
a marker found set at the start of one means the last writer died in its
own. That window then empties the file, applies the schema, and sends a
`reset` notice; a transport that was already running restarts and syncs from
scratch.

- The file is emptied, not deleted: other tabs' readers hold handles on it.
  On `reset` they reopen their connection, because pages cached from the
  broken file stay valid to SQLite if the change counters happen to match.
- A file that reports corruption while the writer opens it is started over
  too, marker or not: under the fence it cannot be a torn read.
- Not a journal file: SQLite would roll it back on open and save the resync,
  but SAHPool (`single`) answers every reserved-lock check with "locked", so
  a leftover journal is never replayed there.
- Measured in Chrome (tmpfs), tabs killed during back-to-back 4,000-row
  commits: 9 of 120 files broken without the marker, 0 of 180 with it. It
  costs one extra flush per window, about 1.2 ms on an NVMe disk.

## Write path: sync transports

There is one sync write path. `LocalDbConfig.sync` names a transport
registered in the app's writer worker entry
(`registerSyncTransport(name, factory)` from
`@nightride/localdb/writer.worker`), so localdb never depends on a
transport package. The leader's writer calls the factory with a context
and the config's `options`; the contract (`src/sync/transport.ts`) is
small:

- **`ctx.run(fn)`** runs `fn` with exclusive write access inside the
  fence, and flushes the handle before resolving, so a transaction the
  transport commits there is visible to every reader before it is
  announced. The transport owns its transactions and its sync position;
  storing the position in the same transaction as the rows (as localsync
  does) makes a crash resume from the last good commit.
- **`ctx.committed(tables, rows)`** broadcasts the commit notice that
  dirties readers' queries.
- **`ctx.status(s)`** reports `connecting`, `live`, `error` or `failed`.
  Statuses are forwarded in order, and the first `live` waits for the FTS
  mirrors (below), so search works once the app sees it.
- **`start()` / `stop()`** follow leadership, `pauseSync` and the
  visibility census; a stopped transport's late statuses are dropped.
- **`command(payload)`** receives `LocalDb.syncCommand`. A command is state
  ("sync this from now on"), not an event: a standby forwards it to the
  leader over the status channel, every tab's writer remembers the last one,
  and a transport that starts later (boot, resume, failover) gets it after
  `start()`. If two tabs disagree, the last command wins.

The transport writes values in their stored form: timestamps as ISO-8601
UTC text (the one format local SQL compares against), booleans as 1/0,
JSON and scalar lists as JSON text. Model metadata only drives delivery.

**FTS mirrors** (`fts`) are built when the transport first reports
`live`: an external-content FTS5 table, its three sync triggers and one
`rebuild`, so the initial load inserts without trigger maintenance. A
commit notice then re-runs searches that failed for lack of it, and the
triggers keep the mirror current.

## Read path

- **Dependencies are structural.** A reader extracts each query's table
  set with `sqlite3_set_authorizer` at prepare time. Commit notices carry
  touched tables, so a commit dirties exactly the queries that read them.
  FTS mirror tables map back to their base table. If extraction fails the
  query depends on everything, and the failure is not cached.
- **One JSON string per result.** Every query is wrapped as
  `WITH r(c0, c1, ...) AS (<sql>) SELECT json_group_array(json_object(...))
  FROM r`, so the result crosses the wasm boundary once. Columns go by
  position, because names repeat in joins (`SELECT t.*, u.*`); the last of
  two equal names wins, as in SQLite drivers. `json_object` feeds `json_group_array`
  directly: routing it through a subquery column drops the JSON subtype
  and forces a re-parse per row (measured 2x the wrapper cost on a
  20k-row result, byte-identical output).
- **Hash in the heap, copy on change.** The result bytes are hashed in
  place in the wasm heap and copied out only when the hash differs from
  the last shipped one. "Dirty but unchanged" (the common re-run outcome)
  allocates nothing. Bytes are transferred to the main thread, never
  decoded to a JS string in the worker.
- **Delta mode** (`delta: true`): each row is hashed by its key column and
  only changed rows ship, plus the key order when it changed. Unchanged
  row objects keep referential identity on the main thread. A 1-row
  change in a 2,051-row list ships 83 B instead of 107 KB.
- **Scheduling.** The reader tick is a leading-edge throttle at
  `maxUpdateHz` (default 10): a commit after an idle period runs at once,
  only sustained churn waits for the interval. Hidden tabs tick at 1 Hz.
  `visible` queries run before `background` ones. Queries mounted together
  share one read window: each one's dependencies are extracted right before
  its first run.
- **Remounts.** The client keeps an unsubscribed query's snapshot for
  `gcTimeMs`. A remount shows it at once and gets a fresh full result;
  nothing runs in between. 60 queries remounted at once show rows after
  0.3 ms instead of 1.3 ms (headless Chrome).
- **Routing.** Subscriptions are pinned to a reader by the first table in
  their SQL, so same-table queries share one warm page cache. One-shot
  queries issued in one microtask are batched, split across the
  least-loaded readers, and each share runs in one read window. With
  `alignCommits`, every live query runs on reader 0, so one tick reads them
  all in one snapshot and one render never mixes commits.
- **Delivery.** The client coalesces results arriving from several readers
  into one listener pass per turn (`setTimeout(0)`, which runs after
  already-queued messages and still fires in hidden tabs).

## Read consistency

**`fence` (default).** Every query in a tick runs inside one shared fence
hold, so all of them see one committed snapshot: a list and its counter
never disagree, and a read issued after a commit reflects it. Reads can
wait behind a commit and vice versa (sub-millisecond at small sizes,
milliseconds at millions of rows).

**`seqlock` (experimental).** Readers take no lock. A tick samples
`PRAGMA data_version` before and after; a change, or a corruption-class
error from a torn page walk, discards the result and retries per query,
reopening a poisoned connection, and falls back to the fence after 4
attempts. At multi-million-row scale `data_version` was measured lagging
about 114 ms behind commits on this VFS, which lets a stale read pass
validation. Keep `fence` wherever a stale row costs a wrong decision.
`baton` and `single` always use `fence`: handles only exist inside fence
windows.

## Multi-tab

Every tab spawns the writer worker; a never-released exclusive Web Lock
elects one sync leader per database. Other tabs' writers are standbys: they
load no SQLite and relay the leader's status (a new tab asks for the
current status on a BroadcastChannel). Reads need no election: the OPFS file is shared, so a
new tab's readers see the full dataset at once, and commit notices ride a
BroadcastChannel. When the leader closes, the lock transfers and the new
leader loads SQLite, opens the database and starts the transport, which
resumes from what it stored. If that open fails, it passes the lock on and
tries again later; its reads keep working.

A standby's readers may start once the tables exist, which the leader
confirms in its answer when it applied the same schema SQL. Without a
confirmation (SQL that changed without a version bump, no answer within
3 s) the standby opens the database and applies its schema itself.
In `single` mode the writer hosts the reads, so it always opens.

`pauseSyncWhenHidden` uses a census of shared Web Locks, one per visible
tab; the leader pauses when none is held. Crashed tabs release their locks,
so the census cannot wedge.

**Schema versions.** Each `schemaVersion` has its own file,
`<dbName>@v<schemaVersion>`, and every lock and channel is named after the
file. During a deploy, tabs on the old and the new app version therefore
each sync and read their own copy, with a leader each, and share nothing.
A tab that becomes leader deletes the other versions' files whose writer
lock is free: a live tab's version always has a leader or a candidate for
it, so a free lock means nobody uses the file. The cost is a second sync
and a second copy on disk until the old tabs close and a new leader boots.

## Remote clients (frames)

A frame cannot outlive its top-level document, so that document can own the
workers for every frame in it. A remote client is a `LocalDb` with a port
instead of workers:

```
top-level document (host)              frame (remote client)
  LocalDb  writer                        LocalDb, no workers
    reader 0..n <------ MessagePort -------
    LocalDb <------- control port --------
```

- **Reads bypass the host's main thread.** Each pool member serves the
  client on a port of its own. `ReadService` keeps a set of subscribed
  channels per query: a shared query runs once per commit, one channel gets
  the transferred buffer and the others copies. A new subscriber resets the
  query's ship state, so the earlier ones receive one redundant full result.
- **The control port carries the rest:** the handshake, every sync status,
  sync controls, and the pool's lifecycle. When the host's pool goes (crash,
  park), its clients run the same `repool` with the same arguments, and get
  ports to the next pool once it is ready.
- **A Web Lock marks the client's life.** Its document holds it from before
  it connects; the host and the readers request it, and being granted it
  means the document is gone, however it went.
- **The handshake compares the config** that shapes results. A frame from
  another deploy is refused (`host-mismatch`) rather than served rows of
  another schema.
- Not a SharedWorker: OPFS sync access handles exist only in dedicated
  workers.

## Cross-database joins (`attach`)

Readers can ATTACH other localdb files read-only, so a per-project
database can join a shared tenant database. Each file keeps its own
`LocalDb`, writer, transport and `schemaVersion` (which `attach` must name,
since it is part of the file name); writers never attach.

- Dependencies from the authorizer are schema-qualified (`tenant.x`), and
  each reader subscribes to every attached database's commit channel, so a
  tenant-only commit re-runs exactly the queries that read it.
- Reads hold the shared fence of every database involved (sorted, so no
  lock cycle). In `seqlock`, every schema's `data_version` is summed.
- Only `attachReaders` (default 1) pool members open the attached files:
  each costs a second handle and a second fence hold per read window, and
  that fence belongs to the other database's writer. Cross-db queries are
  recognised by the `alias.` qualifier in the SQL text and routed to those
  readers; a query that reaches an attached table only through a view is
  not recognised and fails with "no such table" on a reader without the
  attach.
- `single` mode cannot attach (SAHPool handles are exclusive per file);
  cross-db queries fail there with that reason, single-db queries work.
- Cross-file joins are not transactional: two writers commit
  independently, so a join briefly sees the intermediate state until both
  have committed.

## Performance

Headless Chrome, 1M-row seed unless noted; reproduce with `bench/`
(`bench/README.md`). Treat ratios and zero-counts as the signal; absolute
numbers vary with hardware.

| Metric                                           | Result |
| ------------------------------------------------ | ------ |
| Reader p50, 4 readers under continuous writes    | 0.24 ms (100k rows), 2.9 ms (1M) |
| Aggregate read qps, 4 readers                    | ~13,000 (100k-row seed) |
| Writer batch commit (1,000 rows, incl. flush)    | ~19 ms |
| Reactive delivery p50 (commit -> subscriber)     | 3 ms (100k), 23 ms (1M) |
| Delta shipping, 1-row change in a 2,051-row list | 83 B vs 107 KB full |
| Staleness violations (fence mode, all runs)      | 0 |

Cross-database `attach`: same 100k rows and join, partitioned into two
files vs one (`bench/concurrency.html?attach=1`, 4 readers, every reader
attached, the worst case):

| Metric (4 readers, 100k rows)  | `fence`                 | `seqlock`              |
| ------------------------------ | ----------------------- | ---------------------- |
| Read p50, one file -> attached | 0.25 -> 0.33 ms (+32%)  | 0.20 -> 0.20 ms (+0%)  |
| Aggregate qps under writes     | 13,400 -> 10,752 (-20%) | 10,587 -> 10,167 (-4%) |
| Writer lock wait p50           | 0.3 -> 0.3 ms           | 0.2 -> 0.2 ms          |
| Reactive delivery p50          | 3 -> 3 ms               | 4 -> 4 ms              |
| Staleness violations           | 0                       | 0                      |

The cost is the second shared-fence acquisition per read window, so it
lands on `fence` mode; `seqlock` pays one extra `data_version` sample.

At 10M rows (~2 GB OPFS) results stay correct (0 staleness, integrity ok);
latency is then dominated by per-query cost and fence hold time.

Measured hot-path results that shaped the code (node, in-memory
sqlite-wasm unless noted):

- Result wrapper without the subquery re-parse: 20k rows 51.8 -> 25.1 ms,
  small query 1.43 -> 1.32 ms.
- Trigram UDFs on typed-array scratch with generation stamps instead of a
  Set per word per row: 50k-row scan `search_similarity` 198 -> 134 ms,
  `word_similarity` 277 -> 106 ms, `similarity` 143 -> 93 ms (the UDF call
  and string decode floor is 76 ms).
- `useLiveQuery` reads its snapshot by a precomputed key (`peekKey`):
  React calls `getSnapshot` 3x per component per update, and rebuilding
  the key cost 0.67 us per call; 1000 mounted hooks, update 8-10 -> 6.3-8.3
  ms (headless Chrome).
- Not worth changing (measured): VFS per-read view allocation (I/O bound).

## Known limits

- `baton` mode is verified on Chromium via `forceConnMode: 'baton'`; real
  WebKit (handle caps, acquisition latency) is not yet measured.
- `parkHiddenAfterMs` is off by default: unparking replays every live
  subscription at once, which has not been measured with dozens of tables.
- Secondary indexes declared in `schemaSql` are maintained during the
  initial load. Measured with localsync's bulk insert (in-memory
  sqlite-wasm, 8 indexes): dropping them and recreating them after the
  load would save 15 to 21% (100k rows: 1.2 s to 0.95 s), so it is not
  built; it belongs in the transport's apply, inside the frame's
  transaction, if a load on OPFS with an app's real schema asks for it.
