// Wire protocol between the main-thread client and the worker side.
// Results travel as transferable UTF-8 bytes: the whole result set is ONE
// JSON string built by SQLite (json_group_array(json_object(...)) wrapper),
// hashed in the worker, and only shipped when changed. The main thread pays
// exactly one JSON.parse per changed query per tick.
//
// Reader-side messages are 'r-' prefixed because in single-connection
// mode the writer worker hosts the read service on the same port - both
// families share one onmessage.

import type { ModelMeta, QuerySpec, SyncStatus } from './types.ts'

/** Default of QuerySpec.gcTimeMs, on both sides of the wire. */
export const DEFAULT_GC_MS = 30_000

/** Stable key for a (sql, params) pair. */
export type QueryKey = string

// main -> reader worker ('multi'/'baton'; in 'single' these go to the writer port)
export type ToReaderInit = {
	t: 'r-init'
	dbName: string
	connMode?: 'multi' | 'baton'
	readMode?: 'fence' | 'seqlock'
	advise?: boolean
	/** See LocalDbConfig.maxUpdateHz (drives the scheduler tick interval). */
	maxUpdateHz?: number
	/** See LocalDbConfig.models (drives typed result delivery). */
	models?: Record<string, ModelMeta>
	/**
	 * Read-only attached databases for THIS reader (see LocalDbConfig.attach).
	 * Only the "wide" pool members receive this - the client routes cross-db
	 * queries to them - so most readers still open exactly one file.
	 */
	attach?: Array<{ alias: string; dbName: string }>
}
export type ToReader =
	| ToReaderInit
	| { t: 'subscribe'; key: QueryKey; spec: QuerySpec }
	| { t: 'unsubscribe'; key: QueryKey }
	| { t: 'analyze'; id: number; queries: Array<{ sql: string; params?: QuerySpec['params'] }> }
	/**
	 * One-shot (loader) reads, BATCHED. The client coalesces every query
	 * issued within a microtask into one message, and the read service runs
	 * the whole batch inside ONE fence hold - in baton mode, one OPFS handle
	 * open/close pair (~0.3ms) for the batch instead of per query.
	 */
	| { t: 'query'; queries: Array<{ id: number; sql: string; params?: QuerySpec['params'] }> }
	| { t: 'visibility'; hidden: boolean }
	/**
	 * Serve one remote client (a LocalDb in a frame) on the transferred
	 * MessagePort, until the Web Lock its document holds is released.
	 */
	| { t: 'r-port'; lock: string }

// Control port between a host LocalDb and one remote client. Results never
// take it: they go from the read service to the client's own ports.
export type ToHost =
	| { t: 'connect'; config: Record<string, string>; lock: string }
	/** Sync controls, forwarded to the host's writer. */
	| { t: 'pause' }
	| { t: 'resume' }
	| { t: 'sync-command'; payload: unknown }
export type FromHost =
	/** A ready pool: one transferred MessagePort per member, in pool order. */
	| { t: 'ports'; connMode: 'multi' | 'baton' | 'single'; wide: number }
	/** The host's pool went away; same meaning as LocalDb.repool. */
	| { t: 'repool'; error: string | null; next: 'now' | 'later' }
	/** Every status of the host, terminal ones included. */
	| { t: 'status'; status: SyncStatus }

// read service -> main. `results` buffers are transferred, not cloned.
export type AnalyzeEntry = {
	sql: string
	/** Median of 3 timed runs (ms); -1 when the query errored. */
	ms: number
	/** Result JSON size in bytes. */
	bytes: number
	/** Full EXPLAIN QUERY PLAN detail lines. */
	plan: string[]
	/** Dependency tables with (bounded-at-1M) row counts. */
	deps: Array<{ table: string; rows: number }>
	error?: string
}

export type FromReader =
	| { t: 'r-ready' }
	/** This reader cannot serve (its open failed): the client replaces the pool. */
	| { t: 'r-failed'; error: string }
	| {
			t: 'r-results'
			batch: Array<{
				key: QueryKey
				version: number
				commitSeq: number
				bytes: Uint8Array
				/** Payload is a row-delta document, not a plain row array. */
				delta?: boolean
			}>
	  }
	| { t: 'r-advice'; key: QueryKey; sql: string; notes: string[] }
	| { t: 'r-analyze'; id: number; report: AnalyzeEntry[] }
	| {
			t: 'r-query-results'
			results: Array<{ id: number; bytes?: Uint8Array; error?: string }>
	  }
	| { t: 'r-error'; key?: QueryKey; error: string }

// main -> writer worker (visibility goes to the writer in EVERY mode - it
// drives the pause census; readers get it separately for tick throttling)
export type ToWriter =
	| { t: 'init'; config: WriterInit }
	| { t: 'visibility'; hidden: boolean }
	/**
	 * Manual sync pause/resume (LocalDb.pauseSync/resumeSync). Pause stops
	 * the sync transport (the data stays put); resume starts it again.
	 * Per-tab: a standby writer records the flag and honours it if later
	 * promoted to leader.
	 */
	| { t: 'pause' }
	| { t: 'resume' }
	/** LocalDb.syncCommand: forwarded to the active sync transport. */
	| { t: 'sync-command'; payload: unknown }

export type WriterInit = {
	dbName: string
	schemaSql: string
	schemaVersion: number
	/** LocalDbConfig.dbName, without the version (`dbName` here is the file). */
	baseName: string
	/** See LocalDbConfig.readMode (writer hosts reads in single mode). */
	readMode?: 'fence' | 'seqlock'
	/** See LocalDbConfig.advise. */
	advise?: boolean
	/** See LocalDbConfig.maxUpdateHz (writer hosts reads in single mode). */
	maxUpdateHz?: number
	/** See LocalDbConfig.fts. */
	fts?: Array<{ table: string; columns: string[] }>
	/** See LocalDbConfig.pauseSyncWhenHidden. */
	pauseSyncWhenHidden?: boolean
	/** See LocalDbConfig.models (typed delivery in single mode). */
	models?: Record<string, ModelMeta>
	/** Testing override: skip capability detection and force a tier. */
	forceConnMode?: 'multi' | 'baton' | 'single'
	/** See LocalDbConfig.sync. */
	sync: { transport: string; options?: unknown }
}

// writer worker -> main
export type FromWriter =
	| { t: 'ready'; connMode: 'multi' | 'baton' | 'single' }
	| { t: 'status'; status: SyncStatus }
	| { t: 'error'; error: string }

/**
 * The database file of one schema version. Every lock and channel below is
 * named after it, so tabs on different app versions never share anything.
 */
export const dbFileName = (dbName: string, schemaVersion: number) => `${dbName}@v${schemaVersion}`

/** BroadcastChannel name carrying CommitNotice from writer to readers. */
export const commitChannel = (dbName: string) => `ldb:commits:${dbName}`

/** Web Locks fence name - readers shared, writer exclusive. */
export const fenceName = (dbName: string) => `ldb:fence:${dbName}`

/** Cross-tab writer leadership lock - exactly one sync engine per dbName. */
export const writerLockName = (dbName: string) => `ldb:writer:${dbName}`

/** Shared lock each tab holds WHILE VISIBLE - the leader's pause census. */
export const visibleLockName = (dbName: string) => `ldb:visible:${dbName}`

/** Held by a remote client's document for as long as it lives. */
export const clientLockName = (dbName: string, id: string) => `ldb:client:${dbName}:${id}`

/** BroadcastChannel poked on any tab's visibility change (census recheck). */
export const visChannel = (dbName: string) => `ldb:vis:${dbName}`

/** BroadcastChannel relaying SyncStatus from the leader tab to all tabs. */
export const statusChannel = (dbName: string) => `ldb:status:${dbName}`

/** djb2-xor - fast and stable, for routing and key-order hashes. */
export function hashString(s: string): number {
	let h = 5381
	for (let i = 0; i < s.length; i++) h = ((h << 5) + h) ^ s.charCodeAt(i)
	return h >>> 0
}

/**
 * murmur3 over UTF-8 bytes: the result read path never materializes a JS
 * string, so change detection runs directly on the bytes. A collision means
 * a changed result is not delivered, so every input bit has to reach every
 * output bit: with a cheap mix like hashString's, the same edit in two rows
 * can cancel out. Only ever compared with hashes of the SAME query.
 *
 * Words are composed manually, so the value is independent of the buffer's
 * alignment - the same result bytes at a different wasm heap offset MUST
 * hash identically.
 */
export function hashBytes(b: Uint8Array): number {
	let h = 0
	const n = b.length
	let i = 0
	for (const n4 = n - 3; i < n4; i += 4) {
		let w = b[i]! | (b[i + 1]! << 8) | (b[i + 2]! << 16) | (b[i + 3]! << 24)
		w = Math.imul(w, 0xcc9e2d51)
		w = (w << 15) | (w >>> 17)
		h ^= Math.imul(w, 0x1b873593)
		h = (h << 13) | (h >>> 19)
		h = (Math.imul(h, 5) + 0xe6546b64) | 0
	}
	let t = 0
	for (let shift = 0; i < n; i++, shift += 8) t |= b[i]! << shift
	t = Math.imul(t, 0xcc9e2d51)
	t = (t << 15) | (t >>> 17)
	h ^= Math.imul(t, 0x1b873593)
	h ^= n
	h = Math.imul(h ^ (h >>> 16), 0x85ebca6b)
	h = Math.imul(h ^ (h >>> 13), 0xc2b2ae35)
	return (h ^ (h >>> 16)) >>> 0
}

export function queryKey(
	sql: string,
	params?: QuerySpec['params'],
	opts?: { delta?: boolean; deltaKey?: string }
): QueryKey {
	// delta changes the PAYLOAD FORMAT, so it must split the key - the same
	// SQL subscribed plain and in delta mode are different subscriptions.
	// Scheduling options (priority, minIntervalMs) deliberately do not split.
	const d = opts?.delta ? JSON.stringify(opts.deltaKey ?? 'id') : ''
	// The full text, not a hash: a collision between two DIFFERENT queries
	// would silently merge their subscriptions and serve one's rows to the
	// other's consumers - wrong data with no error. The JSON parts come
	// first because they delimit themselves; the SQL could contain anything.
	return `${params?.length ? JSON.stringify(params) : '[]'}${d} ${sql}`
}

/**
 * Cheap main-thread routing hint: the first table named by a FROM/JOIN.
 * Used ONLY to pick a reader worker - correctness never depends on it (any
 * reader can execute any query), so a miss just costs cache locality.
 *
 * Why not the authorizer's real dep set: that lives in the worker, and
 * routing has to happen before the query is ever sent to one. Grouping
 * same-table queries onto the same reader keeps that reader's page cache
 * hot for those pages instead of warming N copies across the pool; hashing
 * the TABLE (not the query key) still spreads distinct tables over the
 * pool. FTS mirrors collapse to their base table so `track` and
 * `track_fts` queries share a reader.
 */
const FROM_JOIN = /\b(?:from|join)\s+"?([a-z_][a-z0-9_]*)"?/i
export function routingTable(sql: string): string | null {
	const m = FROM_JOIN.exec(sql)
	if (!m) return null
	return m[1]!.replace(/_fts(_[a-z]+)?$/, '')
}

/**
 * Does `sql` reference any of `aliases` as a schema qualifier
 * (`tenant.standard_line`)? Used by the client to route cross-db queries
 * to a reader that has actually attached the file.
 *
 * Unlike routingTable this IS load-bearing: sending a cross-db query to a
 * reader without the attach yields "no such table". So it is deliberately
 * over-eager - quoting characters are blanked first, which turns
 * `"tenant"."upload"` into ` tenant . upload ` and still matches, and a
 * string literal containing 'tenant.' matches too. A false positive only
 * costs cache locality (the query runs on a wide reader); a false
 * negative would be an error, so the trade is one-sided.
 */
export function referencesAlias(sql: string, aliases: readonly string[]): boolean {
	if (!aliases.length) return false
	const bare = sql.replace(/["`[\]]/g, ' ')
	for (const a of aliases) {
		// Aliases are validated as bare identifiers (see validateAttach), so
		// they need no regex escaping.
		if (new RegExp(`\\b${a}\\s*\\.`, 'i').test(bare)) return true
	}
	return false
}
