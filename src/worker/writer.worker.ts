// Writer worker entry. Sole owner of the write path: runs the registered
// sync transport named by LocalDbConfig.sync, gives it fenced write access,
// and broadcasts a CommitNotice for every transaction it commits.
//
// Connection-mode resolution happens HERE (workers can probe OPFS): the
// ready message carries it so the client knows whether to spawn reader
// workers ('multi') or route reads to this worker's embedded ReadService
// ('single', where SAHPool means one connection per file).

import type { FromReader, FromWriter, ToReader, ToWriter, WriterInit } from '../protocol.ts'
import type { SyncStatus } from '../types.ts'

import {
	commitChannel,
	fenceName,
	statusChannel,
	visChannel,
	visibleLockName,
	writerLockName,
} from '../protocol.ts'
import {
	syncTransport,
	type SqlValue,
	type SyncTransport,
	type TransportDb,
} from '../sync/transport.ts'
import {
	openEngine,
	resolveConnMode,
	warmModule,
	type ConnMode,
	type Engine,
	type Sqlite3Stmt,
} from './engine.ts'
import { withWriteFence } from './fence.ts'
import { ReadService } from './read-service.ts'
import { opfsAvailable } from './vfs.ts'

const post = (m: FromWriter | FromReader, transfer?: Transferable[]) =>
	(postMessage as (m: unknown, t?: Transferable[]) => void)(m, transfer)

let engine: Engine | null = null
let commits: BroadcastChannel | null = null
let readService: ReadService | null = null // single-connection mode only

/**
 * Exclusive fence + (baton) handle window around a db operation. In
 * multi/single, acquire/release are no-ops and this is exactly
 * withWriteFence - so every writer-side db touch goes through here and
 * the baton invariant (no db op without a held handle) holds by
 * construction.
 */
async function withWriteDb<T>(fn: () => T): Promise<T> {
	return withWriteFence(fence, async () => {
		await engine!.acquire()
		try {
			return fn()
		} finally {
			engine!.release()
		}
	})
}
let fence = ''
let seq = 0

// ── FTS5 trigram mirrors (LocalDbConfig.fts) ────────────────────────────────
// `<table>_fts` external-content FTS5 + three sync triggers. Built (and
// filled with one 'rebuild') when the transport first reports 'live', so
// the initial load inserts without trigger maintenance; from then on the
// triggers keep it current. A schema-version wipe drops it with the table.
const ftsSpecs = new Map<string, string[]>() // table -> columns
// One db probe per table per boot: 'live' recurs (reconnects, pause and
// resume), and in baton mode a probe needs a fence window.
const ftsBuilt = new Set<string>()

function ftsExists(table: string): boolean {
	return !!engine!.db.selectValue(
		`SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = '${table.replaceAll("'", "''")}_fts'`
	)
}

function ftsCreate(table: string, cols: string[]): void {
	const e = engine!
	const t = table.replaceAll('"', '""')
	const colList = cols.map((c) => `"${c.replaceAll('"', '""')}"`).join(', ')
	const newVals = cols.map((c) => `new."${c.replaceAll('"', '""')}"`).join(', ')
	const oldVals = cols.map((c) => `old."${c.replaceAll('"', '""')}"`).join(', ')
	e.db.exec(`
		CREATE VIRTUAL TABLE "${t}_fts" USING fts5(${colList}, content="${t}", content_rowid='rowid', tokenize='trigram');
		CREATE TRIGGER IF NOT EXISTS "${t}_fts_ai" AFTER INSERT ON "${t}" BEGIN
			INSERT INTO "${t}_fts"(rowid, ${colList}) VALUES (new.rowid, ${newVals});
		END;
		CREATE TRIGGER IF NOT EXISTS "${t}_fts_ad" AFTER DELETE ON "${t}" BEGIN
			INSERT INTO "${t}_fts"("${t}_fts", rowid, ${colList}) VALUES ('delete', old.rowid, ${oldVals});
		END;
		CREATE TRIGGER IF NOT EXISTS "${t}_fts_au" AFTER UPDATE ON "${t}" BEGIN
			INSERT INTO "${t}_fts"("${t}_fts", rowid, ${colList}) VALUES ('delete', old.rowid, ${oldVals});
			INSERT INTO "${t}_fts"(rowid, ${colList}) VALUES (new.rowid, ${newVals});
		END;
		INSERT INTO "${t}_fts"("${t}_fts") VALUES ('rebuild');
	`)
}

async function buildFtsMirrors(): Promise<void> {
	const e = engine!
	for (const [table, cols] of ftsSpecs) {
		if (ftsBuilt.has(table)) continue
		await withWriteDb(() => {
			if (ftsExists(table)) return
			e.db.exec('BEGIN')
			try {
				ftsCreate(table, cols)
				e.db.exec('COMMIT')
				// Planner stats for the freshly loaded table (no-op when nothing
				// changed).
				e.db.exec('PRAGMA optimize')
				e.flush()
			} catch (err) {
				e.db.exec('ROLLBACK')
				throw err
			}
		})
		ftsBuilt.add(table)
	}
}

function broadcastCommit(tables: string[], rows: number): void {
	seq++
	const notice = { seq, tables, rows }
	commits!.postMessage(notice)
	// BroadcastChannel does NOT loop back to the posting context - notify
	// the embedded read service (single mode) directly.
	readService?.onCommit(notice)
	post({ t: 'commit', notice })
}

// ── Multi-tab: exactly ONE sync engine per dbName ───────────────────────────
// Every tab spawns this worker; leadership is a never-released exclusive Web
// Lock. Non-leaders idle as hot standbys: if the leader tab closes, the lock
// transfers and the new leader starts the transport, which resumes from
// whatever it stored in the database. The read path needs NO election: the OPFS file is shared
// storage and commit notices ride BroadcastChannel, both cross-tab already.
// SyncStatus is re-broadcast on a status channel so every tab's client sees
// the leader's state.
let isLeader = false
let statusBc: BroadcastChannel | null = null

// ── pauseSyncWhenHidden: cross-tab visibility census ────────────────────────
// Every tab's writer worker holds a SHARED Web Lock while its page is
// visible and releases it when hidden; the leader pauses the transport
// only when NO tab holds the lock. Web Locks give the census
// crash-safety for free: a closed or crashed tab's lock releases itself.
let pauseWhenHidden = false
let visLockRelease: (() => void) | null = null
let visBc: BroadcastChannel | null = null
let syncRunning = false
let syncConfig: WriterInit | null = null
// Manual pause (LocalDb.pauseSync). Per-tab: it stops THIS tab's sync
// engine and overrides the visibility census until resumeSync. A standby
// just records the flag and honours it if promoted.
let manualPause = false

function setVisibleLock(visible: boolean, dbName: string): void {
	if (visible && !visLockRelease) {
		void navigator.locks.request(
			visibleLockName(dbName),
			{ mode: 'shared' },
			() => new Promise<void>((res) => (visLockRelease = res))
		)
	} else if (!visible && visLockRelease) {
		visLockRelease()
		visLockRelease = null
	}
}

async function anyTabVisible(dbName: string): Promise<boolean> {
	const q = await navigator.locks.query()
	return (q.held ?? []).some((l) => l.name === visibleLockName(dbName))
}

// ── The sync transport (LocalDbConfig.sync) ────────────────────────────────
// The one sync write path: the transport writes inside the write fence
// (run), reports each commit (committed) and its status.
let transport: SyncTransport | null = null
// Bumped by every start and stop, so a stopped transport's late statuses
// are dropped.
let transportGen = 0

function transportDb(e: Engine): TransportDb {
	// Statements cached by SQL text: the transport re-runs the same few.
	const stmts = new Map<string, Sqlite3Stmt>()
	const stmt = (sql: string) => {
		let s = stmts.get(sql)
		if (!s) {
			s = e.db.prepare(sql)
			stmts.set(sql, s)
		}
		return s
	}
	return {
		exec(sql: string, bind?: SqlValue[]) {
			if (!bind?.length) {
				e.db.exec(sql)
				return
			}
			const s = stmt(sql)
			try {
				s.bind(bind).stepReset()
			} catch (err) {
				s.reset()
				throw err
			}
		},
		all(sql: string, bind?: SqlValue[]) {
			const s = stmt(sql)
			const out: SqlValue[][] = []
			try {
				if (bind?.length) s.bind(bind)
				while (s.step()) {
					const row: SqlValue[] = []
					for (let i = 0; i < s.columnCount; i++) row.push(s.get(i) as SqlValue)
					out.push(row)
				}
			} finally {
				s.reset()
			}
			return out
		},
	}
}

function startSync(): void {
	if (syncRunning || !syncConfig) return
	const { transport: name, options } = syncConfig.sync
	const factory = syncTransport(name)
	if (!factory) {
		post({ t: 'error', error: `sync transport '${name}' is not registered in this writer worker` })
		return
	}
	syncRunning = true
	postStatus({ state: 'connecting' })
	const e = engine!
	const db = transportDb(e)
	const gen = ++transportGen
	// 'live' waits for the FTS mirrors, so search works once it is
	// reported. Statuses go through one chain to keep their order (a
	// 'failed' right after 'live' must not overtake it).
	let chain = Promise.resolve()
	const status = (s: SyncStatus) => {
		chain = chain.then(async () => {
			if (gen !== transportGen) return
			if (s.state === 'live') {
				try {
					await buildFtsMirrors()
				} catch (err) {
					post({ t: 'error', error: `fts build: ${String((err as Error)?.stack || err)}` })
				}
				if (gen !== transportGen) return
			}
			postStatus(s)
		})
	}
	transport = factory(
		{
			run: (fn) =>
				withWriteDb(() => {
					const out = fn(db)
					// Make the transport's commits visible to reader workers'
					// handles BEFORE it reports them - see vfs.flushPreopened.
					e.flush()
					return out
				}),
			committed: (tables, rows) => broadcastCommit(tables, rows),
			status,
			log: (message) => post({ t: 'error', error: message }),
		},
		options
	)
	transport.start()
}

function stopSync(): void {
	if (!syncRunning) return
	syncRunning = false
	transportGen++
	transport?.stop()
	transport = null
	postStatus({ state: 'paused' })
}

async function evaluatePause(): Promise<void> {
	if (!isLeader || !pauseWhenHidden || !syncConfig || manualPause) return
	// Give the visibility lock transfer a beat to settle before querying.
	await new Promise((r) => setTimeout(r, 50))
	const visible = await anyTabVisible(syncConfig.dbName)
	if (visible) startSync()
	else stopSync()
}

// The leader's latest status, replayed to tabs that open later (a broadcast
// reaches only the tabs already listening).
let leaderStatus: SyncStatus | null = null
const tabId = crypto.randomUUID()

function postStatus(status: SyncStatus): void {
	post({ t: 'status', status })
	if (isLeader) {
		leaderStatus = status
		statusBc?.postMessage(status)
	}
}

// ── Boot: who opens the database ────────────────────────────────────────────
// The leader opens it, because it writes. A standby only relays status, so
// it loads no SQLite: it tells its client the tables exist (its readers can
// open the file) once the leader confirms the stored schema is this tab's
// own. Without that confirmation (another app version, a leader that does
// not answer) it opens the database and applies its schema itself, which is
// always correct and only costs the memory.
type Ask = { ask: string; schemaVersion: number; schemaSql: string }
type Answer = { to: string; status: SyncStatus; schemaReady: boolean }

/** How long a standby waits for the leader before opening by itself. */
const ANSWER_TIMEOUT_MS = 3000
/** Pause before a standby that failed to take over tries again. */
const LEASE_RETRY_MS = 5000

let connMode: ConnMode = 'single'
/** The open in flight or done, shared by every caller; resolves to `wiped`. */
let opening: Promise<boolean> | null = null
let booted = false // 'ready' was posted
let bootFailed = false // terminal: 'unsupported' was posted
let hasLease = false

/** Open the engine and apply the schema. Resolves to whether it wiped. */
async function openDb(config: WriterInit): Promise<boolean> {
	// Load the wasm module first: the exclusive fence blocks every tab's
	// reads and commits, so it must not span a fetch and compile.
	await warmModule()
	try {
		// The open reads the header and schema pages, and another tab's writer
		// may be committing to the same file: a torn read fails the open with
		// SQLITE_CORRUPT. In baton mode the fence also makes the exclusive
		// handle available, released here until the next write window.
		await withWriteFence(fence, async () => {
			engine = await openEngine({
				dbName: config.dbName,
				role: 'writer',
				connMode,
				models: config.models,
			})
			engine.release()
		})
		return await applySchema(config)
	} catch (err) {
		// A later attempt starts from a fresh connection and handle.
		engine?.close()
		engine = null
		throw err
	}
}

function storedSchemaVersion(): number | null {
	const v = engine!.db.selectValue(`SELECT value FROM _ldb_meta WHERE key='schema_version'`)
	return v === undefined || v === null ? null : Number(v)
}

/** Idempotent and fenced, so any tab can run it at any time. */
async function applySchema(config: WriterInit): Promise<boolean> {
	let wiped = false
	await withWriteDb(() => {
		engine!.db.exec(`
			CREATE TABLE IF NOT EXISTS _ldb_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
			-- Electric sync bookkeeping nothing reads any more; _ldb_ tables
			-- survive the schema wipe, so existing databases shed them here.
			DROP TABLE IF EXISTS _ldb_shape;
			DROP TABLE IF EXISTS _ldb_row_tag;
		`)
		const stored = storedSchemaVersion()
		if (stored !== null && stored !== config.schemaVersion) {
			// During a deploy rollout, tabs on DIFFERENT app versions wipe on
			// every boot until the old tabs reload - loud so a wipe loop in the
			// console reads as "stale tab open", not data loss.
			console.warn(
				`[localdb] ${config.dbName}: schema version ${stored} != ${config.schemaVersion} - wiping local cache (a tab on another app version will wipe it back until reloaded)`
			)
			engine!.dropUserTables()
			wiped = true
		}
		engine!.db.exec(config.schemaSql)
		engine!.db.exec(
			`INSERT INTO _ldb_meta VALUES ('schema_version','${config.schemaVersion}')
			 ON CONFLICT(key) DO UPDATE SET value=excluded.value`
		)
		engine!.flush()
	})
	return wiped
}

function postReady(wiped: boolean): void {
	if (booted) return
	booted = true
	post({ t: 'ready', wiped, connMode })
	post({ t: 'status', status: { state: 'connecting' } })
}

function askLeader(config: WriterInit): void {
	const ask: Ask = {
		ask: tabId,
		schemaVersion: config.schemaVersion,
		schemaSql: config.schemaSql,
	}
	statusBc!.postMessage(ask)
}

/**
 * Leader side. The version is read from the database, not from this tab's
 * config: a tab on another app version may have wiped it since. The SQL is
 * compared too, for a schema that grew without a version bump.
 */
async function answer(m: Ask, config: WriterInit): Promise<void> {
	const schemaReady =
		m.schemaSql === config.schemaSql && (await withWriteDb(storedSchemaVersion)) === m.schemaVersion
	const reply: Answer = { to: m.ask, status: leaderStatus!, schemaReady }
	statusBc!.postMessage(reply)
}

/** Open the database in this worker and report it. False when that failed. */
async function boot(config: WriterInit): Promise<boolean> {
	if (bootFailed) return false
	try {
		opening ??= openDb(config)
		const wiped = await opening
		if (!booted) {
			if (connMode === 'single') {
				readService = new ReadService(engine!, fence, post, {
					readMode: config.readMode,
					advise: config.advise,
					maxUpdateHz: config.maxUpdateHz,
				})
			}
			postReady(wiped)
			askLeader(config)
		}
		return true
	} catch (err) {
		opening = null
		const error = String((err as Error)?.message ?? err)
		if (booted) {
			// The readers work without this connection. Only a standby taking
			// over needs it, and it tries again (seekLease).
			if (hasLease) {
				post({ t: 'status', status: { state: 'error', error, retryInMs: LEASE_RETRY_MS } })
			} else postError(err)
			return false
		}
		bootFailed = true
		setVisibleLock(false, config.dbName) // a dead tab must not keep sync awake
		post({
			t: 'status',
			status: {
				state: 'unsupported',
				reason: 'storage-failed',
				error:
					error +
					(connMode === 'single'
						? ' (single-connection mode: the local DB may be held open by another tab)'
						: ''),
			},
		})
		return false
	}
}

/**
 * Leadership: granted immediately in a single tab; otherwise this tab is a
 * standby until the current leader's tab closes. Once the database is open
 * the callback promise never resolves, so the lock is held for the worker's
 * lifetime; a tab that cannot open it returns, passing the lock on.
 */
function seekLease(config: WriterInit): void {
	void navigator.locks
		.request(writerLockName(config.dbName), { mode: 'exclusive' }, async () => {
			hasLease = true
			if (!(await boot(config))) {
				hasLease = false
				if (!bootFailed) setTimeout(() => seekLease(config), LEASE_RETRY_MS)
				return
			}
			isLeader = true
			console.info(`[localdb] ${config.dbName}: sync leader - THIS tab runs the sync transport`)
			if (manualPause || (pauseWhenHidden && !(await anyTabVisible(config.dbName)))) {
				postStatus({ state: 'paused' })
			} else {
				startSync()
			}
			return new Promise<never>(() => {})
		})
		.catch(postError)
}

function onStatusMessage(m: SyncStatus | Ask | Answer, config: WriterInit): void {
	if (bootFailed) return
	if ('ask' in m) {
		// Before its first status the leader has nothing to answer; that
		// status is broadcast, and makes the waiting tabs ask again.
		if (isLeader && leaderStatus) void answer(m, config).catch(postError)
	} else if ('to' in m) {
		if (isLeader || m.to !== tabId) return
		if (!booted && !m.schemaReady) {
			void boot(config)
			return
		}
		postReady(false)
		post({ t: 'status', status: m.status })
	} else if (!isLeader) {
		// Standby tabs relay the leader's status to their own client.
		if (booted) post({ t: 'status', status: m })
		else askLeader(config)
	}
}

async function init(config: WriterInit) {
	for (const f of config.fts ?? []) ftsSpecs.set(f.table, f.columns)
	pauseWhenHidden = config.pauseSyncWhenHidden ?? false
	syncConfig = config
	// Fail LOUD, not with an infinite spinner: no OPFS (unsupported browser,
	// Safari Private Browsing) or a storage-init failure is TERMINAL - post
	// the status and stop; the app surfaces it to the user.
	if (!(await opfsAvailable())) {
		post({
			t: 'status',
			status: {
				state: 'unsupported',
				reason: 'no-opfs',
				error: 'OPFS is unavailable (unsupported browser, or Safari Private Browsing)',
			},
		})
		return
	}
	connMode = config.forceConnMode ?? (await resolveConnMode())
	console.info(
		`[localdb] ${config.dbName}: connMode=${connMode}${config.forceConnMode ? ' (forced)' : ''}, schemaVersion=${config.schemaVersion}`
	)
	fence = fenceName(config.dbName)
	commits = new BroadcastChannel(commitChannel(config.dbName))
	statusBc = new BroadcastChannel(statusChannel(config.dbName))
	statusBc.onmessage = (e) => onStatusMessage(e.data as SyncStatus | Ask | Answer, config)
	visBc = new BroadcastChannel(visChannel(config.dbName))
	visBc.onmessage = () => void evaluatePause()
	// Until told otherwise, assume this tab is visible (the client pushes the
	// real initial state right after boot).
	setVisibleLock(true, config.dbName)
	if (connMode === 'single') {
		// This worker hosts the reads, so it needs the database whether it
		// leads or not.
		if (!(await boot(config))) return
	}
	seekLease(config)
	if (booted) return
	askLeader(config)
	setTimeout(() => {
		if (!booted) void boot(config)
	}, ANSWER_TIMEOUT_MS)
	// If the lease wasn't granted promptly, another tab is leading - say so,
	// loudly enough that "why is/isn't this tab syncing" is answerable from
	// the console alone (a later promotion logs itself).
	setTimeout(() => {
		if (!hasLease) {
			console.info(
				`[localdb] ${config.dbName}: standby - another tab holds the sync lease; this tab reads the shared DB only`
			)
		}
	}, 300)
}

function postError(err: unknown): void {
	post({ t: 'error', error: String((err as Error)?.stack || err) })
}

onmessage = (ev: MessageEvent<ToWriter | Exclude<ToReader, { t: 'r-init' }>>) => {
	const m = ev.data
	if (m.t === 'init') {
		void init(m.config).catch(postError)
	} else if (m.t === 'pause') {
		manualPause = true
		// Leader: stop the transport now (stopSync posts 'paused'; a no-op if
		// the census already paused them). Standby: the flag alone suffices -
		// it is honoured on promotion.
		if (isLeader) stopSync()
	} else if (m.t === 'resume') {
		manualPause = false
		if (isLeader) {
			// Hand the decision back to the census when it is active; otherwise
			// restart directly.
			if (pauseWhenHidden) void evaluatePause()
			else startSync()
		}
	} else if (m.t === 'sync-command') {
		transport?.command?.(m.payload)
	} else if (m.t === 'subscribe') {
		// single mode: reads are hosted here (SAHPool allows one connection).
		if (readService) void readService.subscribe(m.key, m.spec).catch(postError)
		else
			post({
				t: 'r-error',
				key: m.key,
				error: 'no read service on this worker (multi mode routes reads to reader workers)',
			})
	} else if (m.t === 'visibility') {
		readService?.setHidden(m.hidden)
		if (syncConfig) {
			setVisibleLock(!m.hidden, syncConfig.dbName)
			visBc?.postMessage(null) // poke every leader candidate to re-census
			void evaluatePause()
		}
	} else if (m.t === 'unsubscribe') {
		readService?.unsubscribe(m.key)
	} else if (m.t === 'analyze') {
		if (readService) void readService.analyze(m.id, m.queries).catch(postError)
		else post({ t: 'r-analyze', id: m.id, report: [] })
	} else if (m.t === 'query') {
		if (readService) void readService.oneShot(m.queries).catch(postError)
		else {
			post({
				t: 'r-query-results',
				results: m.queries.map((q) => ({ id: q.id, error: 'no read service on this worker' })),
			})
		}
	}
}

// Apps register their sync transport from their writer worker entry (see
// sync/transport.ts).
export { registerSyncTransport } from '../sync/transport.ts'
