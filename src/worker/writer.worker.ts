// Writer worker entry. Sole owner of the write path: runs the registered
// sync transport named by LocalDbConfig.sync, gives it fenced write access,
// and broadcasts a CommitNotice for every transaction it commits.
//
// Connection-mode resolution happens HERE (workers can probe OPFS): the
// ready message carries it so the client knows whether to spawn reader
// workers ('multi') or route reads to this worker's embedded ReadService
// ('single', where SAHPool means one connection per file).

import type { FromReader, FromWriter, ToReader, ToWriter, WriterInit } from '../protocol.ts'
import type { CommitNotice, SyncStatus } from '../types.ts'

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
import { deleteOtherVersions, openWriteMarker, opfsAvailable, type WriteMarker } from './vfs.ts'

const post = (m: FromWriter | FromReader, transfer?: Transferable[]) =>
	(postMessage as (m: unknown, t?: Transferable[]) => void)(m, transfer)

let engine: Engine | null = null
let commits: BroadcastChannel | null = null
let readService: ReadService | null = null // single-connection mode only

/** SQLITE_CORRUPT and SQLITE_NOTADB. */
const isCorrupt = (err: unknown): boolean => {
	const rc = Number((err as { resultCode?: unknown } | null)?.resultCode) & 0xff
	return rc === 11 || rc === 26
}

/**
 * The write window: exclusive fence, write marker and (baton) handle around
 * a db operation. Every writer-side db touch goes through here, so the baton
 * invariant (no db op without a held handle) holds by construction, and so
 * does crash recovery: a marker found set means the last writer died in its
 * window, and the file is started over before anything else touches it.
 */
async function withWriteDb<T>(fn: () => T): Promise<T> {
	const config = syncConfig!
	return withWriteFence(fence, async () => {
		const marker = await openWriteMarker(
			config.dbName,
			connMode === 'multi' ? 'readwrite-unsafe' : 'readwrite'
		)
		try {
			let wiped = marker.isSet()
			if (engine && wiped) {
				engine.close()
				engine = null
			}
			if (engine) await engine.acquire()
			else wiped = await openDb(config, marker, wiped)
			const e = engine!
			try {
				marker.set()
				try {
					if (wiped) onWiped(config)
					return fn()
				} finally {
					if (e.inTransaction()) e.db.exec('ROLLBACK')
					// Commits must be visible to the readers' handles before anyone
					// hears of them - see vfs.flushPreopened. If this or the rollback
					// throws, the marker stays set.
					e.flush()
					marker.clear()
				}
			} finally {
				e.release()
			}
		} finally {
			marker.close()
		}
	})
}

/**
 * Open the engine and apply the schema (idempotent, so any tab can), inside
 * a write window. Nothing else writes meanwhile, so a corrupt file here is
 * really broken, not torn: it is started over. Returns whether it was.
 */
async function openDb(config: WriterInit, marker: WriteMarker, wipe: boolean): Promise<boolean> {
	for (;;) {
		try {
			engine = await openEngine({
				dbName: config.dbName,
				role: 'writer',
				connMode,
				models: config.models,
				wipe,
			})
			marker.set()
			engine.db.exec(config.schemaSql)
			return wipe
		} catch (err) {
			// A later attempt starts from a fresh connection and handle.
			engine?.close()
			engine = null
			if (!wipe && isCorrupt(err)) {
				wipe = true
				continue
			}
			// Bad schema SQL leaves a sound file behind; a wipe that did not
			// finish has to be repeated.
			if (!wipe) marker.clear()
			throw err
		}
	}
}

/** The file is empty but for the schema. Everyone who knew it starts over. */
function onWiped(config: WriterInit): void {
	post({
		t: 'error',
		error: `${config.dbName}: a writer died mid-commit or the file was corrupt; syncing it from scratch`,
	})
	ftsBuilt.clear()
	const notice: CommitNotice = { seq: ++seq, tables: [], rows: 0, reset: true }
	commits!.postMessage(notice)
	if (!syncRunning) return
	// The running transport knows a position this file no longer has.
	setTimeout(() => {
		if (!syncRunning) return
		haltTransport()
		startSync()
	})
	throw new Error('localdb: the database was started over; sync restarts')
}
let fence = ''
let seq = 0

// ── FTS5 trigram mirrors (LocalDbConfig.fts) ────────────────────────────────
// `<table>_fts` external-content FTS5 + three sync triggers. Built (and
// filled with one 'rebuild') when the transport first reports 'live', so
// the initial load inserts without trigger maintenance; from then on the
// triggers keep it current.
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
	for (const [table, cols] of ftsSpecs) {
		if (ftsBuilt.has(table)) continue
		await withWriteDb(() => {
			const e = engine!
			if (ftsExists(table)) return
			e.db.exec('BEGIN')
			try {
				ftsCreate(table, cols)
				e.db.exec('COMMIT')
				// Planner stats for the freshly loaded table (no-op when nothing
				// changed).
				e.db.exec('PRAGMA optimize')
			} catch (err) {
				if (e.inTransaction()) e.db.exec('ROLLBACK')
				throw err
			}
		})
		ftsBuilt.add(table)
		// Searches subscribed before the mirror existed failed; run them again.
		broadcastCommit([table], 0)
	}
}

function broadcastCommit(tables: string[], rows: number): void {
	seq++
	const notice: CommitNotice = { seq, tables, rows }
	commits!.postMessage(notice)
	// BroadcastChannel does NOT loop back to the posting context - notify
	// the embedded read service (single mode) directly.
	readService?.onCommit(notice)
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
	const stmts = new Map<string, { s: Sqlite3Stmt; params: number }>()
	const stmt = (sql: string, bound: number) => {
		let c = stmts.get(sql)
		if (!c) {
			const s = e.db.prepare(sql)
			stmts.set(sql, (c = { s, params: s.parameterCount }))
		}
		// What this run leaves unbound is NULL, not the last run's value.
		if (bound < c.params) c.s.clearBindings()
		return c.s
	}
	return {
		exec(sql: string, bind?: SqlValue[]) {
			if (!bind?.length) {
				e.db.exec(sql)
				return
			}
			const s = stmt(sql, bind.length)
			try {
				s.bind(bind).stepReset()
			} catch (err) {
				s.reset()
				throw err
			}
		},
		all(sql: string, bind?: SqlValue[]) {
			const s = stmt(sql, bind?.length ?? 0)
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
					// `db` holds statements of the connection it was made for.
					if (engine !== e) throw new Error('localdb: this sync transport was replaced')
					return fn(db)
				}),
			committed: (tables, rows) => broadcastCommit(tables, rows),
			status,
			log: (message) => post({ t: 'error', error: message }),
		},
		options
	)
	transport.start()
	runCommand()
}

function haltTransport(): void {
	syncRunning = false
	transportGen++
	transport?.stop()
	transport = null
}

/**
 * The last LocalDb.syncCommand of any tab. Every tab's writer keeps it, so
 * a transport starting later, here or after a failover, gets it too.
 */
let lastCommand: { payload: unknown } | null = null

/** Give the last command to this worker's transport, if it runs one. */
function runCommand(): void {
	if (!lastCommand) return
	try {
		transport?.command?.(lastCommand.payload)
	} catch (err) {
		postError(err)
	}
}

function stopSync(): void {
	if (!syncRunning) return
	haltTransport()
	postStatus({ state: 'paused' })
}

async function evaluatePause(): Promise<void> {
	if (!isLeader || !pauseWhenHidden || !syncConfig || manualPause) return
	// Give the visibility lock transfer a beat to settle before querying.
	await new Promise((r) => setTimeout(r, 50))
	const visible = await anyTabVisible(syncConfig.dbName)
	if (manualPause) return // paused while this waited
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
// open the file) once the leader confirms it applied this tab's schema SQL.
// Without that confirmation (SQL that changed without a version bump, a
// leader that does not answer) it opens the database and applies its schema
// itself, which is always correct and only costs the memory.
type Ask = { ask: string; schemaSql: string }
type Answer = {
	to: string
	status: SyncStatus
	schemaReady: boolean
	command: { payload: unknown } | null
}
type Command = { command: { payload: unknown } }

/** How long a standby waits for the leader before opening by itself. */
const ANSWER_TIMEOUT_MS = 3000
/** Pause before a standby that failed to take over tries again. */
const LEASE_RETRY_MS = 5000

let connMode: ConnMode = 'single'
/** The open in flight or done, shared by every caller. */
let opening: Promise<void> | null = null
let booted = false // 'ready' was posted
let bootFailed = false // terminal: 'unsupported' was posted
let hasLease = false

function postReady(): void {
	if (booted) return
	booted = true
	post({ t: 'ready', connMode })
	post({ t: 'status', status: { state: 'connecting' } })
}

function askLeader(config: WriterInit): void {
	const ask: Ask = { ask: tabId, schemaSql: config.schemaSql }
	statusBc!.postMessage(ask)
}

/** Leader side: it has opened the database, so its own schema is applied. */
function answer(m: Ask, config: WriterInit): void {
	const reply: Answer = {
		to: m.ask,
		status: leaderStatus!,
		schemaReady: m.schemaSql === config.schemaSql,
		command: lastCommand,
	}
	statusBc!.postMessage(reply)
}

/** Open the database in this worker and report it. False when that failed. */
async function boot(config: WriterInit): Promise<boolean> {
	if (bootFailed) return false
	try {
		// Load the wasm module first: the exclusive fence blocks every tab's
		// reads and commits, so it must not span a fetch and compile.
		opening ??= warmModule().then(() => withWriteDb(() => {}))
		await opening
		if (!booted) {
			if (connMode === 'single') {
				readService = new ReadService(engine!, fence, post, {
					readMode: config.readMode,
					advise: config.advise,
					maxUpdateHz: config.maxUpdateHz,
				})
			}
			postReady()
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
			const hidden = pauseWhenHidden && !(await anyTabVisible(config.dbName))
			if (manualPause || hidden) {
				postStatus({ state: 'paused' })
			} else {
				startSync()
			}
			void deleteOtherVersions(config.baseName, config.dbName).catch(postError)
			return new Promise<never>(() => {})
		})
		.catch(postError)
}

function onStatusMessage(m: SyncStatus | Ask | Answer | Command, config: WriterInit): void {
	if (bootFailed) return
	if ('to' in m) {
		if (m.to === tabId) lastCommand ??= m.command
	} else if ('command' in m) {
		lastCommand = m.command
		runCommand()
		return
	}
	if ('ask' in m) {
		// Before its first status the leader has nothing to answer; that
		// status is broadcast, and makes the waiting tabs ask again.
		if (isLeader && leaderStatus) answer(m, config)
	} else if ('to' in m) {
		if (isLeader || m.to !== tabId) return
		if (!booted && !m.schemaReady) {
			void boot(config)
			return
		}
		postReady()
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
		`[localdb] ${config.dbName}: connMode=${connMode}${config.forceConnMode ? ' (forced)' : ''}`
	)
	fence = fenceName(config.dbName)
	commits = new BroadcastChannel(commitChannel(config.dbName))
	statusBc = new BroadcastChannel(statusChannel(config.dbName))
	statusBc.onmessage = (e) => onStatusMessage(e.data as SyncStatus | Ask | Answer | Command, config)
	// Sent while this tab was still booting.
	if (lastCommand) statusBc.postMessage({ command: lastCommand } satisfies Command)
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
		lastCommand = { payload: m.payload }
		statusBc?.postMessage({ command: lastCommand } satisfies Command)
		runCommand()
	} else if (m.t === 'visibility') {
		readService?.setHidden(m.hidden)
		if (syncConfig) {
			setVisibleLock(!m.hidden, syncConfig.dbName)
			visBc?.postMessage(null) // poke every leader candidate to re-census
			void evaluatePause()
		}
	} else if (m.t === 'r-port') {
		readService!.connect(ev.ports[0]!, m.lock)
	} else {
		// 'single' only: the client sends reads here in no other mode.
		void readService!.receive(m)
	}
}

// Apps register their sync transport from their writer worker entry (see
// sync/transport.ts).
export { registerSyncTransport } from '../sync/transport.ts'
