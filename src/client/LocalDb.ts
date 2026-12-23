// Main-thread client. Thin by design: subscription bookkeeping and byte
// decoding only - all SQL, scheduling, and diffing happen in the workers.
//
// Boot sequence: reader workers are spawned IMMEDIATELY (their wasm compile
// overlaps the writer's OPFS probe + engine open + schema init), while the
// writer probes capabilities and reports its connection mode. 'multi' /
// 'baton' -> the pool is initialized against the shared file. 'single' ->
// no reader connections can exist (SAHPool is exclusive), so the pool is
// torn down and read traffic routes to the writer's embedded ReadService.
// Messages sent before the topology is known are queued.
//
// Read routing:
//   subscriptions - pinned by TABLE affinity, so queries over one table
//                   share a reader (and its warm page cache) for their
//                   whole lifetime;
//   one-shots     - batched per microtask, sent to the least-loaded reader
//                   as ONE message that runs in ONE fence/handle window.

import type {
	AnalyzeEntry,
	FromHost,
	FromReader,
	FromWriter,
	QueryKey,
	ToHost,
	ToReader,
	ToWriter,
} from '../protocol.ts'
import type {
	AttachDef,
	LocalDbConfig,
	ModelMeta,
	QueryResult,
	QuerySpec,
	SyncStatus,
	Unsubscribe,
} from '../types.ts'

import {
	DEFAULT_GC_MS,
	clientLockName,
	dbFileName,
	hashString,
	queryKey,
	referencesAlias,
	routingTable,
} from '../protocol.ts'
import { mergeAttachModels, validateAttach, validateModels } from '../sql.ts'

type Listener = (result: QueryResult) => void

/** Where a local client gets its workers. */
export type LocalWorkers = { writer: Worker; spawnReader: () => Worker }

/**
 * A remote client runs on the workers of another LocalDb (its host) and
 * starts none. `remote` is a port whose other end went to the host's
 * accept(); see framePort for frames. The host must outlive the client: a
 * frame may connect to its top-level document, a popped-out window is its
 * own host.
 */
export type RemoteSource = { remote: MessagePort }

/** Something that hosts a read service: a reader, the 'single' writer, or a port to either. */
type PoolMember = {
	postMessage: (m: ToReader, transfer?: Transferable[]) => void
	close: () => void
}

/**
 * What must be equal for a remote client to share a host's pool: the file
 * and its schema, and every setting that shapes results or their delivery.
 * By name, so a refusal can say what differs.
 */
function sharedConfig(c: LocalDbConfig): Record<string, string> {
	const shared = {
		dbName: c.dbName,
		schemaVersion: c.schemaVersion,
		schemaSql: c.schemaSql,
		models: c.models,
		attach: c.attach,
		attachReaders: c.attachReaders,
		fts: c.fts,
		readMode: c.readMode,
		alignCommits: c.alignCommits,
		maxUpdateHz: c.maxUpdateHz,
		advise: c.advise,
	}
	return Object.fromEntries(Object.entries(shared).map(([k, v]) => [k, JSON.stringify(v) ?? '']))
}

type Subscription = {
	key: QueryKey
	spec: QuerySpec
	listeners: Set<Listener>
	/** Last delivered snapshot - handed to new listeners synchronously. */
	snapshot: QueryResult | null
	/** Delta mode: key -> parsed row cache patched by delta documents. */
	deltaCache: Map<string, unknown> | null
	/** Delta mode: last key order ("k":null deliveries reuse it). */
	deltaOrder: string[] | null
}

const decoder = new TextDecoder()

/**
 * Call an app's listener. If it throws, the error surfaces as uncaught, and
 * the other listeners and this client's own bookkeeping still run.
 */
function notify<T>(listener: (value: T) => void, value: T): void {
	try {
		listener(value)
	} catch (err) {
		queueMicrotask(() => {
			throw err
		})
	}
}

/** Off by default; see LocalDbConfig.parkHiddenAfterMs for why. */
const DEFAULT_PARK_HIDDEN_MS = 0

export class LocalDb {
	/** null on a remote client. */
	private writer: Worker | null = null
	/** The read pool; in 'single' mode its one member is the writer. */
	private readers: PoolMember[] = []
	/** Host side: the control port of each remote client, with its lock. */
	private clients = new Map<MessagePort, string>()
	/** Remote client side: the control port to the host. */
	private host: MessagePort | null = null
	/** Resolves once 'connect' is sent; anything else has to follow it. */
	private connected: Promise<void> | null = null
	private releaseLock: (() => void) | null = null
	/** Remote client side: the host's wideCount(). */
	private hostWide = 0
	/** Outstanding one-shot queries per reader - least-loaded routing. */
	private readerLoad: number[] = []
	/** query id -> reader index, so completion can decrement readerLoad. */
	private queryReader = new Map<number, number>()
	private connMode: 'multi' | 'baton' | 'single' | null = null
	private subs = new Map<QueryKey, Subscription>()
	/**
	 * Unsubscribed queries whose snapshot is kept for gcTimeMs: a remount
	 * shows it at once while the reader computes a fresh result. Nothing runs
	 * for them meanwhile.
	 */
	private idle = new Map<QueryKey, { sub: Subscription; timer: ReturnType<typeof setTimeout> }>()
	/** Reader index a subscription is pinned to (table affinity). */
	private subReader = new Map<QueryKey, number>()
	private statusListeners = new Set<(s: SyncStatus) => void>()
	/** Last status seen - replayed to late onSyncStatus subscribers. */
	private lastStatus: SyncStatus | null = null
	/** Set on a terminal 'unsupported' status - all reads fail fast from then on. */
	private terminalError: Error | null = null
	private destroyed = false
	private adviceListeners = new Set<(a: { key: QueryKey; sql: string; notes: string[] }) => void>()
	private visibilityHandler: (() => void) | null = null
	private queryId = 0
	/** One-shots not answered yet, with what they asked (a park re-sends them). */
	private pendingQueries = new Map<
		number,
		{
			sql: string
			params?: QuerySpec['params']
			resolve: (rows: unknown[]) => void
			reject: (e: Error) => void
		}
	>()
	private pendingAnalyze = new Map<
		number,
		{ resolve: (report: AnalyzeEntry[]) => void; reject: (e: Error) => void }
	>()
	/**
	 * Every distinct query this session (subscriptions + one-shots), with
	 * the latest params - the corpus for analyze(). Capped; oldest evicted.
	 */
	private recorded = new Map<string, { sql: string; params?: QuerySpec['params'] }>()
	private recordQuery(sql: string, params?: QuerySpec['params']): void {
		const key = sql + '\u0000' + JSON.stringify(params ?? [])
		this.recorded.delete(key)
		this.recorded.set(key, { sql, params })
		if (this.recorded.size > 300) {
			this.recorded.delete(this.recorded.keys().next().value as string)
		}
	}
	private outbox: ToReader[] = []
	/** True once reads have somewhere to go (readers ready, or the single-mode writer). */
	private topologyReady = false
	private rr = 0
	private readyPromise: Promise<void>
	private readyResolve!: () => void
	private readyReject!: (e: Error) => void
	private readersReady = 0
	/**
	 * Reader-pool supervision. `poolGeneration` invalidates handlers of
	 * terminated workers (their queued events must not touch the fresh
	 * pool); `poolFailures` counts consecutive respawns without a full
	 * r-ready, capping the crash loop before declaring the environment
	 * unsupported.
	 */
	private poolGeneration = 0
	private poolFailures = 0

	// One-shot batching: queries issued within a microtask ship together.
	private oneShotQueue: Array<{ id: number; sql: string; params?: QuerySpec['params'] }> = []
	private oneShotScheduled = false

	// Delivery coalescing: snapshots update as messages land, but listeners
	// are notified once per turn so one commit spanning several readers
	// produces ONE render pass.
	private pendingDeliveries = new Set<Subscription>()
	private deliveryScheduled = false

	// Hidden-tab parking.
	private parkTimer: ReturnType<typeof setTimeout> | null = null
	private parked = false

	// ── Attached databases (LocalDbConfig.attach) ─────────────────────────
	/** Empty for the overwhelming majority of configs - all of this is off. */
	private readonly attach: readonly AttachDef[]
	private readonly attachAliases: readonly string[]
	/**
	 * Models handed to READERS: this db's, plus each attached db's under
	 * alias-prefixed keys. The writer gets only its own: it serves reads
	 * only in 'single' mode, which cannot attach.
	 */
	private readonly readerModels: Record<string, ModelMeta> | undefined

	constructor(
		public readonly config: LocalDbConfig,
		private source: LocalWorkers | RemoteSource
	) {
		this.attach = config.attach ?? []
		this.attachAliases = this.attach.map((a) => a.alias)
		validateAttach(this.attach, config.dbName)
		this.readerModels = mergeAttachModels(config.models, this.attach)
		// Name-global boolean/JSON delivery (engine.embedHints) requires
		// collision-free column naming across models - fail at boot, not with
		// silently mis-typed rows later. With attachments the merged set is
		// what the reader builds hints from, so it is the set that must be
		// collision-free: a column that is boolean in one db and text in
		// another cannot be delivered correctly by a name-global mapping.
		if (this.readerModels) validateModels(this.readerModels)
		this.readyPromise = new Promise<void>((res, rej) => {
			this.readyResolve = res
			this.readyReject = rej
		})
		// The registered handler marks a terminal rejection as handled for
		// apps that never await ready(); callers who do still see it.
		this.readyPromise.catch(() => {})
		if ('remote' in source) this.connectToHost(source.remote)
		else this.startWorkers(source)
	}

	private startWorkers(workers: LocalWorkers): void {
		const { config } = this
		const writer = (this.writer = workers.writer)
		// A writer worker that dies before reporting its mode (wasm load
		// failure, CSP, OOM) would otherwise leave the app on an infinite
		// spinner - surface it as the terminal unsupported status. Later on
		// this is an uncaught exception (a transport's timer, say) in a worker
		// that still runs, and reads do not depend on it.
		writer.onerror = (e: ErrorEvent) => {
			if (this.connMode) {
				console.error('[localdb writer] uncaught:', e.message)
				return
			}
			this.emitStatus({
				state: 'unsupported',
				reason: 'worker-failed',
				error: e.message || 'worker crashed',
			})
		}
		writer.onmessage = (e: MessageEvent<FromWriter | FromReader>) => {
			const m = e.data
			if (m.t === 'ready') {
				this.connMode = m.connMode
				if (m.connMode === 'multi' || m.connMode === 'baton') this.initReaders()
				else {
					// SAHPool: one connection per file, so the pre-spawned pool can
					// never open it. Tear it down and host reads on the writer.
					// It lives as long as this client, so closing the pool leaves it.
					this.terminatePool()
					this.addMember({
						postMessage: (m, transfer) => writer.postMessage(m, transfer ?? []),
						close: () => {},
					})
					this.flushOutbox()
				}
			} else if (m.t === 'status') {
				this.emitStatus(m.status)
			} else if (m.t === 'error') {
				console.error('[localdb writer]', m.error)
			} else {
				// single mode: reader-family messages arrive on the writer port.
				this.onReaderMessage(m)
			}
		}

		this.toWriter({
			t: 'init',
			config: {
				dbName: dbFileName(config.dbName, config.schemaVersion),
				baseName: config.dbName,
				pauseSyncWhenHidden: config.pauseSyncWhenHidden,
				forceConnMode: config.forceConnMode,
				schemaSql: config.schemaSql,
				schemaVersion: config.schemaVersion,
				readMode: config.alignCommits ? 'fence' : config.readMode,
				advise: config.advise,
				maxUpdateHz: config.maxUpdateHz,
				fts: config.fts,
				sync: config.sync,
				models: config.models,
			},
		})

		// Spawn the pool NOW, before the writer has reported its mode: worker
		// startup + sqlite-wasm fetch/compile (~150ms) is pure latency that
		// overlaps the writer's probe + open + schema init for free. The
		// r-init handshake waits for the mode; the wasm work does not.
		this.spawnPool()

		// Visibility throttling: hidden tabs deliver at 1Hz (sync continues at
		// full speed). Wired here so every read host - reader pool or
		// single-mode writer - follows the page's visibility.
		if (typeof document !== 'undefined') {
			this.visibilityHandler = () => {
				const msg: ToReader & ToWriter = { t: 'visibility', hidden: document.hidden }
				// Writer always gets it (drives the cross-tab pause census);
				// readers get it for delivery throttling.
				writer.postMessage(msg)
				if (this.connMode !== 'single') for (const r of this.readers) r.postMessage(msg)
				this.onVisibilityChange(document.hidden)
			}
			document.addEventListener('visibilitychange', this.visibilityHandler)
		}
	}

	private poolSize(): number {
		// Leave cores for the writer + main thread, cap at 4 (bench: near-linear
		// read scaling to 4 workers).
		const hw = typeof navigator !== 'undefined' ? (navigator.hardwareConcurrency ?? 4) : 4
		return Math.max(1, this.config.readers ?? Math.max(1, Math.min(4, hw - 2)))
	}

	/** Create the worker objects (no r-init yet - the mode isn't known). */
	private spawnPool(): void {
		if ('remote' in this.source) return // the host sends ports to its new pool
		// Handlers are bound to THIS pool generation: a terminated worker's
		// queued events (late results, a crash racing a repool) must never
		// touch the replacement pool's bookkeeping.
		const gen = this.poolGeneration
		const n = this.poolSize()
		for (let i = 0; i < n; i++) {
			const w = this.source.spawnReader()
			this.addMember({
				postMessage: (m, transfer) => w.postMessage(m, transfer ?? []),
				close: () => w.terminate(),
			})
			w.onmessage = (e: MessageEvent<FromReader>) => {
				if (gen !== this.poolGeneration) return
				if (e.data.t === 'r-ready') this.onReaderReady()
				else if (e.data.t === 'r-failed') this.onReaderFailure(gen, e.data.error)
				else this.onReaderMessage(e.data)
			}
			w.onerror = (e: ErrorEvent) => {
				this.onReaderFailure(gen, e.message || 'reader worker crashed')
			}
		}
	}

	private addMember(m: PoolMember): void {
		this.readers.push(m)
		this.readerLoad.push(0)
	}

	/** Close every pool member and invalidate their handlers. */
	private terminatePool(): void {
		this.poolGeneration++
		for (const r of this.readers) r.close()
		this.readers = []
		this.readerLoad = []
		this.subReader.clear()
		this.readersReady = 0
	}

	/**
	 * A reader worker died (boot failure or runtime crash). The pool is
	 * rebuilt wholesale - the same path a park/unpark takes - and live
	 * subscriptions are replayed onto the fresh workers. In-flight one-shots
	 * died with their worker and are rejected. Repeated failures without an
	 * intervening healthy pool mean the environment cannot run readers at
	 * all: give up loudly instead of crash-looping.
	 */
	private onReaderFailure(gen: number, error: string): void {
		if (this.destroyed || this.terminalError || gen !== this.poolGeneration) return
		if (this.parked || this.connMode === 'single') return
		console.error('[localdb] reader worker failed:', error)
		this.poolFailures++
		if (this.poolFailures > 3) {
			this.terminatePool()
			this.emitStatus({
				state: 'unsupported',
				reason: 'worker-failed',
				error: `reader workers failed repeatedly: ${error}`,
			})
			return
		}
		console.warn(`[localdb] respawning reader pool (attempt ${this.poolFailures}/3)`)
		this.repool(new Error('reader pool restarted'), 'now')
	}

	/**
	 * Terminate the reader pool and reject what it owed with `error` (null
	 * when nothing can be owed: the pool is already gone). `next` says when
	 * a new pool serves reads:
	 * - 'now': built here, live subscriptions replayed onto it. One-shots
	 *   already dispatched died with their worker (a crash, which they may
	 *   have caused, so they are not re-run); queued ones re-route to the
	 *   new pool.
	 * - 'later': parked until the tab is visible. Parking only saves
	 *   resources, so callers never see it: one-shots the pool was running
	 *   are queued again, and every queued one completes after unpark.
	 * - 'never': terminal or destroyed; queued work is dropped too.
	 */
	private repool(error: Error | null, next: 'now' | 'later' | 'never'): void {
		// Remote clients lose the same pool, so they do the same. ('never'
		// reaches them as the terminal status that caused it.)
		if (next !== 'never') this.toClients({ t: 'repool', error: error?.message ?? null, next })
		// New read traffic queues in the outbox until a pool is back.
		if (next !== 'never') this.topologyReady = false
		this.terminatePool()
		if (next === 'later') {
			const again = []
			for (const id of this.queryReader.keys()) {
				const p = this.pendingQueries.get(id)
				if (p) again.push({ id, sql: p.sql, params: p.params })
			}
			if (again.length) this.outbox.push({ t: 'query', queries: again })
		} else if (error) {
			for (const [id, p] of this.pendingQueries) {
				if (next === 'now' && !this.queryReader.has(id)) continue
				this.pendingQueries.delete(id)
				p.reject(error)
			}
		}
		if (error) {
			// Analyze runs on a specific reader - any in flight died with it.
			for (const [, p] of this.pendingAnalyze) p.reject(error)
			this.pendingAnalyze.clear()
		}
		this.queryReader.clear()
		if (next === 'never') this.outbox = []
		if (next !== 'now') return
		this.spawnPool()
		if (this.writer && this.connMode) this.initReaders()
		// The new workers have empty registries. Queued (un)subscribes were
		// aimed at no pool or a dead one - drop them so registry subscriber
		// counts stay 1:1 with client-side subscriptions, then replay. The
		// snapshots stay valid client-side until fresh results land.
		this.outbox = this.outbox.filter((m) => m.t !== 'subscribe' && m.t !== 'unsubscribe')
		for (const [key, sub] of this.subs) {
			this.routeReaderMsg({ t: 'subscribe', key, spec: sub.spec })
		}
	}

	/** Hand the pool its connection mode and wait for every member. */
	private initReaders(): void {
		this.readersReady = 0
		// Only the first `wide` readers attach the other files; the rest open
		// one file as before. Cross-db queries route to [0, wide).
		const wide = this.wideCount()
		const attach = this.attach.map((a) => ({
			alias: a.alias,
			dbName: dbFileName(a.dbName, a.schemaVersion),
		}))
		for (let i = 0; i < this.readers.length; i++) {
			this.readers[i]!.postMessage({
				t: 'r-init',
				dbName: dbFileName(this.config.dbName, this.config.schemaVersion),
				connMode: this.connMode === 'baton' ? 'baton' : 'multi',
				readMode: this.config.alignCommits ? 'fence' : this.config.readMode,
				advise: this.config.advise,
				maxUpdateHz: this.config.maxUpdateHz,
				models: this.readerModels,
				...(i < wide ? { attach } : {}),
			} satisfies ToReader)
		}
	}

	private onReaderReady(): void {
		if (++this.readersReady < this.readers.length) return
		this.poolFailures = 0 // the pool proved healthy - reset the crash cap
		// Push the INITIAL state (visible or hidden) so the census is seeded.
		this.visibilityHandler?.()
		this.flushOutbox()
	}

	private flushOutbox(): void {
		this.topologyReady = true
		const queued = this.outbox
		this.outbox = []
		for (const m of queued) this.routeReaderMsg(m)
		this.readyResolve()
		for (const client of this.clients.keys()) this.sendPorts(client)
	}

	// ── Remote clients: host side ─────────────────────────────────────────

	/**
	 * Serve a remote client (`new LocalDb(config, { remote })`) whose control
	 * port this is the other end of. It reads through this instance's pool
	 * over ports of its own and starts no worker. serveFrames calls this for
	 * same-origin frames.
	 */
	accept(port: MessagePort): void {
		port.onmessage = (e: MessageEvent<ToHost>) => {
			const m = e.data
			if (m.t !== 'connect') {
				if (!this.destroyed && this.clients.has(port)) this.toWriter(m)
				return
			}
			const refuse = (reason: 'host-mismatch' | 'host-closed', error: string) =>
				port.postMessage({
					t: 'status',
					status: { state: 'unsupported', reason, error },
				} satisfies FromHost)
			if (this.destroyed) return refuse('host-closed', 'the host LocalDb was destroyed')
			const own = sharedConfig(this.config)
			const differs = Object.keys(own).filter((k) => own[k] !== m.config[k])
			if (differs.length) {
				return refuse('host-mismatch', `the host has a different ${differs.join(', ')}`)
			}
			this.clients.set(port, m.lock)
			if (this.lastStatus) {
				port.postMessage({ t: 'status', status: this.lastStatus } satisfies FromHost)
			}
			if (this.topologyReady) this.sendPorts(port)
			// Granted once the client's document is gone (see clientLockName).
			void navigator.locks.request(m.lock, { mode: 'shared' }, () => {
				this.clients.delete(port)
				port.close()
			})
		}
	}

	private toClients(m: FromHost): void {
		for (const client of this.clients.keys()) client.postMessage(m)
	}

	/** Connect a client straight to every pool member. */
	private sendPorts(client: MessagePort): void {
		const lock = this.clients.get(client)!
		const ports = this.readers.map((r) => {
			const { port1, port2 } = new MessageChannel()
			r.postMessage({ t: 'r-port', lock }, [port1])
			return port2
		})
		client.postMessage(
			{ t: 'ports', connMode: this.connMode!, wide: this.wideCount() } satisfies FromHost,
			ports
		)
	}

	// ── Remote clients: client side ───────────────────────────────────────

	private connectToHost(host: MessagePort): void {
		this.host = host
		host.onmessage = (e: MessageEvent<FromHost>) => {
			if (this.destroyed || this.terminalError) return
			const m = e.data
			if (m.t === 'status') this.emitStatus(m.status)
			else if (m.t === 'repool') this.repool(m.error === null ? null : new Error(m.error), m.next)
			else {
				this.terminatePool()
				this.connMode = m.connMode
				this.hostWide = m.wide
				const gen = this.poolGeneration
				for (const port of e.ports) {
					this.addMember({
						postMessage: (r) => port.postMessage(r),
						close: () => port.close(),
					})
					port.onmessage = (r: MessageEvent<FromReader>) => {
						if (gen === this.poolGeneration) this.onReaderMessage(r.data)
					}
				}
				this.flushOutbox()
			}
		}
		// Held before connecting: the host and its workers take a grant of this
		// lock to mean this document is gone.
		const file = dbFileName(this.config.dbName, this.config.schemaVersion)
		const lock = clientLockName(file, crypto.randomUUID())
		this.connected = new Promise((connected) => {
			void navigator.locks.request(lock, () => {
				if (this.destroyed) return
				host.postMessage({
					t: 'connect',
					config: sharedConfig(this.config),
					lock,
				} satisfies ToHost)
				connected()
				return new Promise<void>((release) => (this.releaseLock = release))
			})
		})
	}

	// ── Hidden-tab parking ────────────────────────────────────────────────
	// A hidden tab still holds N reader workers, N page caches and N OPFS
	// handles. After parkHiddenAfterMs hidden the pool is terminated; the
	// client keeps serving its cached snapshots, and unhiding respawns the
	// pool and replays live subscriptions. Sync (writer) is untouched - that
	// is pauseSyncWhenHidden's job.
	private onVisibilityChange(hidden: boolean): void {
		if (this.connMode === 'single') return // reads live on the writer
		const after = this.config.parkHiddenAfterMs ?? DEFAULT_PARK_HIDDEN_MS
		if (this.parkTimer) {
			clearTimeout(this.parkTimer)
			this.parkTimer = null
		}
		if (hidden) {
			if (after > 0) this.parkTimer = setTimeout(() => this.park(), after)
		} else if (this.parked) {
			this.unpark()
		}
	}

	private park(): void {
		this.parkTimer = null
		if (this.parked || !this.readers.length) return
		this.parked = true
		this.repool(new Error('reader pool parked'), 'later')
		console.info('[localdb] reader pool parked (tab hidden); will respawn on unhide')
	}

	private unpark(): void {
		this.parked = false
		this.repool(null, 'now')
		console.info('[localdb] reader pool respawned (tab visible)')
	}

	/** Record + fan out a status; a terminal 'unsupported' fails all reads. */
	private emitStatus(status: SyncStatus): void {
		if (this.destroyed) return
		this.lastStatus = status
		this.toClients({ t: 'status', status })
		for (const l of this.statusListeners) notify(l, status)
		if (status.state === 'unsupported') this.onTerminal(status)
	}

	/**
	 * Terminal environment failure (no OPFS, storage init failed, workers
	 * keep dying): nothing will ever serve a read again. Settle everything
	 * that is waiting - ready(), pending one-shots and analyzes - and hand
	 * every live subscription an error result, so no caller is left on an
	 * infinite spinner.
	 */
	private onTerminal(status: SyncStatus & { state: 'unsupported' }): void {
		if (this.terminalError) return
		this.terminalError = new Error(
			`localdb unsupported (${status.reason})${status.error ? `: ${status.error}` : ''}`
		)
		this.readyReject(this.terminalError)
		this.repool(this.terminalError, 'never')
		for (const sub of this.subs.values()) this.deliverError(sub, this.terminalError.message)
	}

	/**
	 * Error delivery to a subscription: the previous good rows stay (a
	 * transient failure must not blank the screen), `error` is set, and the
	 * next successful result clears it by replacing the snapshot.
	 */
	private deliverError(sub: Subscription, error: string): void {
		const prev = sub.snapshot
		sub.snapshot = {
			rows: prev?.rows ?? [],
			version: prev?.version ?? 0,
			commitSeq: prev?.commitSeq ?? 0,
			byteLength: 0,
			error,
		}
		this.pendingDeliveries.add(sub)
		this.scheduleDelivery()
	}

	private onReaderMessage(m: FromReader): void {
		if (m.t === 'r-results') {
			for (const r of m.batch) {
				const sub = this.subs.get(r.key)
				if ((globalThis as { __ldbDebug?: boolean }).__ldbDebug) {
					console.debug(
						'[ldb r-results]',
						r.key,
						'v' + r.version,
						r.bytes?.byteLength ?? 0,
						'B',
						r.delta ? 'delta' : 'full',
						sub ? 'delivered' : 'DROPPED-no-sub'
					)
				}
				if (!sub) continue
				let rows: unknown[]
				if (r.delta) {
					// Delta document: {"k":[keys in order],"c":{key:row,...}}.
					// Patch the row cache, prune keys gone from k, rebuild in order.
					const doc = JSON.parse(decoder.decode(r.bytes)) as {
						k: string[] | null
						c: Record<string, unknown>
					}
					const cache = (sub.deltaCache ??= new Map())
					for (const [k, row] of Object.entries(doc.c)) cache.set(k, row)
					const order = doc.k ?? sub.deltaOrder ?? []
					if (doc.k) {
						sub.deltaOrder = doc.k
						const keep = new Set(doc.k)
						for (const k of cache.keys()) if (!keep.has(k)) cache.delete(k)
					}
					rows = order.map((k) => cache.get(k))
				} else {
					rows = JSON.parse(decoder.decode(r.bytes)) as unknown[]
				}
				// Snapshot updates immediately (peek() must never lag a delivered
				// result); the LISTENER call is what gets coalesced.
				sub.snapshot = {
					rows,
					version: r.version,
					commitSeq: r.commitSeq,
					byteLength: r.bytes.byteLength,
				}
				this.pendingDeliveries.add(sub)
			}
			this.scheduleDelivery()
		} else if (m.t === 'r-analyze') {
			const p = this.pendingAnalyze.get(m.id)
			if (p) {
				this.pendingAnalyze.delete(m.id)
				p.resolve(m.report)
			}
		} else if (m.t === 'r-advice') {
			for (const l of this.adviceListeners) notify(l, { key: m.key, sql: m.sql, notes: m.notes })
		} else if (m.t === 'r-query-results') {
			for (const res of m.results) {
				const ri = this.queryReader.get(res.id)
				if (ri !== undefined) {
					this.queryReader.delete(res.id)
					if (this.readerLoad[ri]! > 0) this.readerLoad[ri]!--
				}
				const p = this.pendingQueries.get(res.id)
				if (!p) continue
				this.pendingQueries.delete(res.id)
				if (res.error) p.reject(new Error(res.error))
				else p.resolve(JSON.parse(decoder.decode(res.bytes!)) as unknown[])
			}
		} else if (m.t === 'r-error') {
			console.error('[localdb reader]', m.key ?? '', m.error)
			// A keyed error belongs to a subscription - deliver it so the app
			// can react (useLiveQuery surfaces it) instead of loading forever.
			if (m.key) {
				const sub = this.subs.get(m.key)
				if (sub) this.deliverError(sub, m.error)
			}
		}
	}

	/**
	 * One commit can dirty queries pinned to DIFFERENT readers, arriving as
	 * several postMessages. Notifying listeners per message means several
	 * render passes for one logical change; batching to the end of the turn
	 * restores "one commit, one render".
	 *
	 * setTimeout(0), not requestAnimationFrame: message tasks already queued
	 * run before a freshly-scheduled timer, so sibling readers' results are
	 * absorbed at ~zero added latency, whereas rAF would add up to a frame
	 * to every update AND never fire in a hidden tab.
	 */
	private scheduleDelivery(): void {
		if (this.deliveryScheduled) return
		this.deliveryScheduled = true
		setTimeout(() => {
			this.deliveryScheduled = false
			const subs = [...this.pendingDeliveries]
			this.pendingDeliveries.clear()
			for (const sub of subs) {
				const snap = sub.snapshot
				if (!snap) continue
				for (const l of sub.listeners) notify(l, snap)
			}
		}, 0)
	}

	/**
	 * Route a reader-family message. Subscriptions pin to a pool member by
	 * TABLE affinity (same table -> same reader -> one warm page cache
	 * instead of N copies); one-shot batches go to the least-loaded reader.
	 */
	private routeReaderMsg(m: ToReader): void {
		// No pool will ever come back, and whoever waits was told so already.
		if (this.terminalError || this.destroyed) return
		if (!this.topologyReady) {
			this.outbox.push(m)
			return
		}
		// 'single' hosts reads on the writer connection, which has no
		// attachments and cannot get any (SAHPool handles are exclusive per
		// file). Fail cross-db reads with that reason rather than letting
		// SQLite answer "no such table: tenant.x".
		if (this.connMode === 'single' && this.attachAliases.length) {
			if (this.rejectCrossDbInSingleMode(m)) return
		}
		if (m.t === 'query') {
			// Cross-db members of the batch can only run on a wide reader; the
			// rest still spread over the whole pool. Two dispatches, so a loader
			// mixing both kinds keeps its parallelism.
			const cross = this.wideCount() ? m.queries.filter((q) => this.isCrossDb(q.sql)) : []
			if (cross.length) {
				const plain = m.queries.filter((q) => !this.isCrossDb(q.sql))
				this.dispatchBatch(cross, this.wideCount())
				if (plain.length) this.dispatchBatch(plain, this.readers.length)
			} else {
				this.dispatchBatch(m.queries, this.readers.length)
			}
		} else if (m.t === 'analyze') {
			// The recorded corpus may contain cross-db SQL, which only a wide
			// reader can prepare - and reader 0 is always wide.
			this.readers[this.attachAliases.length ? 0 : this.rr++ % this.readers.length]!.postMessage(m)
		} else if (m.t === 'subscribe') {
			this.readers[this.readerFor(m.key, m.spec.sql)]!.postMessage(m)
		} else if (m.t === 'unsubscribe') {
			// Must reach the SAME worker that holds the registry entry.
			const i = this.subReader.get(m.key)
			this.readers[i ?? hashString(m.key) % this.readers.length]!.postMessage(m)
			this.subReader.delete(m.key)
		}
	}

	/**
	 * Sticky reader index for a subscription, by table affinity. A cross-db
	 * query is confined to the wide lane - correctness, not locality: a
	 * reader without the attach cannot prepare it at all.
	 */
	private readerFor(key: QueryKey, sql: string): number {
		let idx = this.subReader.get(key)
		if (idx === undefined) {
			if (this.config.alignCommits) {
				// One reader for every live query: a tick reads them all in one
				// snapshot and posts them in one message, so a render never mixes
				// commits. Reader 0 is always wide (it can run cross-db queries).
				idx = 0
			} else {
				const wide = this.wideCount()
				const lane = wide && this.isCrossDb(sql) ? wide : this.readers.length
				const table = routingTable(sql)
				idx = (table ? hashString(table) : hashString(key)) % lane
			}
			this.subReader.set(key, idx)
		}
		return idx
	}

	private leastLoadedReader(limit = this.readerLoad.length): number {
		let best = 0
		for (let i = 1; i < limit; i++) {
			if (this.readerLoad[i]! < this.readerLoad[best]!) best = i
		}
		return best
	}

	/**
	 * Fan one microtask batch across readers [0, lane). SPLIT rather than
	 * sent to one reader: a worker is single-threaded, so one big batch
	 * serializes what the pool could run concurrently. Each reader still
	 * gets ONE message (= one fence hold, one baton handle window) for its
	 * share, so we keep the batching win AND the parallelism. Measured: 8
	 * concurrent one-shots 0.41ms round-robin (1 window each) -> 0.54ms
	 * single batch -> 0.30ms split batches.
	 */
	private dispatchBatch(
		queries: Array<{ id: number; sql: string; params?: QuerySpec['params'] }>,
		lane: number
	): void {
		const n = Math.min(lane, queries.length)
		const start = this.leastLoadedReader(lane)
		for (let c = 0; c < n; c++) {
			const share = queries.filter((_, qi) => qi % n === c)
			if (!share.length) continue
			const i = (start + c) % lane
			this.readerLoad[i]! += share.length
			for (const qq of share) this.queryReader.set(qq.id, i)
			this.readers[i]!.postMessage({ t: 'query', queries: share } satisfies ToReader)
		}
	}

	/**
	 * How many pool members opened the attached files. Wide readers are
	 * always the FIRST `k` of the pool, so `% k` lands inside the lane and
	 * reader 0 is wide whenever anything is attached.
	 */
	private wideCount(): number {
		if (this.host) return this.hostWide
		if (!this.attach.length || this.connMode === 'single') return 0
		return Math.max(1, Math.min(this.config.attachReaders ?? 1, this.readers.length))
	}

	/** Does this SQL address an attached db (and so need a wide reader)? */
	private isCrossDb(sql: string): boolean {
		return this.attachAliases.length > 0 && referencesAlias(sql, this.attachAliases)
	}

	/** Returns true when the message was answered with the single-mode error. */
	private rejectCrossDbInSingleMode(m: ToReader): boolean {
		const why =
			`localdb: cross-database queries are unavailable in 'single' connection mode ` +
			`(attached: ${this.attachAliases.join(', ')}) - OPFS SAHPool access handles are exclusive per file`
		if (m.t === 'subscribe' && this.isCrossDb(m.spec.sql)) {
			this.onReaderMessage({ t: 'r-error', key: m.key, error: why })
			return true
		}
		if (m.t === 'query') {
			const bad = m.queries.filter((q) => this.isCrossDb(q.sql))
			if (!bad.length) return false
			this.onReaderMessage({
				t: 'r-query-results',
				results: bad.map((q) => ({ id: q.id, error: why })),
			})
			const rest = m.queries.filter((q) => !this.isCrossDb(q.sql))
			if (rest.length) this.dispatchBatch(rest, 1)
			return true
		}
		return false
	}

	/** Resolves once sync + read topology are up (first paint can await this). */
	ready(): Promise<void> {
		return this.readyPromise
	}

	/** Resolved connection tier ('multi' | 'baton' | 'single'); null before ready. */
	getConnMode(): 'multi' | 'baton' | 'single' | null {
		return this.connMode
	}

	/**
	 * Reactive subscription. The callback fires with the current snapshot as
	 * soon as it exists (right away for a query unsubscribed less than
	 * gcTimeMs ago: its last snapshot, until the fresh one lands), then on
	 * every CHANGED result (worker-side hash
	 * dedupe), debounced to the scheduler tick. Identical (sql, params)
	 * subscriptions share one registry entry and one execution.
	 */
	subscribe<Row = unknown>(
		spec: QuerySpec,
		listener: (result: QueryResult<Row>) => void
	): Unsubscribe {
		const key = queryKey(spec.sql, spec.params, spec)
		this.recordQuery(spec.sql, spec.params)
		let sub = this.subs.get(key)
		if (!sub) {
			const kept = this.idle.get(key)
			if (kept) {
				clearTimeout(kept.timer)
				this.idle.delete(key)
			}
			sub = {
				key,
				spec,
				listeners: new Set(),
				snapshot: kept?.sub.snapshot ?? null,
				deltaCache: kept?.sub.deltaCache ?? null,
				deltaOrder: kept?.sub.deltaOrder ?? null,
			}
			this.subs.set(key, sub)
			if (this.terminalError) this.deliverError(sub, this.terminalError.message)
			else if (this.destroyed) this.deliverError(sub, 'LocalDb destroyed')
			else this.routeReaderMsg({ t: 'subscribe', key, spec })
		}
		sub.listeners.add(listener as Listener)
		if (sub.snapshot) (listener as Listener)(sub.snapshot)
		return () => {
			sub.listeners.delete(listener as Listener)
			// Identity check, not just size: a second call of this function after
			// the key was re-subscribed would otherwise tear down the NEW
			// subscription and unsubscribe the worker entry it relies on.
			if (sub.listeners.size === 0 && this.subs.get(key) === sub) {
				this.subs.delete(key)
				this.pendingDeliveries.delete(sub)
				this.keepIdle(sub)
				this.routeReaderMsg({ t: 'unsubscribe', key })
			}
		}
	}

	private keepIdle(sub: Subscription): void {
		const keepMs = sub.spec.gcTimeMs ?? DEFAULT_GC_MS
		// An error is worth a fresh try, not a replay.
		if (keepMs <= 0 || !sub.snapshot || sub.snapshot.error !== undefined || this.destroyed) return
		const timer = setTimeout(() => this.idle.delete(sub.key), keepMs)
		this.idle.set(sub.key, { sub, timer })
	}

	/** Last snapshot of a query that is live, or was within gcTimeMs (hook fast path). */
	peek<Row = unknown>(spec: QuerySpec): QueryResult<Row> | null {
		return this.peekKey<Row>(queryKey(spec.sql, spec.params, spec))
	}

	/**
	 * peek() by an already-computed queryKey. @internal - for useLiveQuery,
	 * whose getSnapshot React calls 3x per component per update: rebuilding
	 * the key there (hash of the SQL + JSON.stringify of the params) was
	 * ~0.67us per call, ~2ms per update with 1000 hooks mounted.
	 */
	peekKey<Row = unknown>(key: QueryKey): QueryResult<Row> | null {
		const sub = this.subs.get(key) ?? this.idle.get(key)?.sub
		return (sub?.snapshot as QueryResult<Row>) ?? null
	}

	/**
	 * One-shot query (loader path). Same engine and fence as live queries.
	 * Calls issued in the same microtask are batched into ONE worker message
	 * and executed inside ONE fence/handle window - a route loader firing six
	 * queries pays one acquisition, not six.
	 */
	query<Row = unknown>(sql: string, params?: QuerySpec['params']): Promise<Row[]> {
		if (this.terminalError) return Promise.reject(this.terminalError)
		if (this.destroyed) return Promise.reject(new Error('LocalDb destroyed'))
		this.recordQuery(sql, params)
		const id = ++this.queryId
		return new Promise<Row[]>((resolve, reject) => {
			this.pendingQueries.set(id, {
				sql,
				params,
				resolve: resolve as (rows: unknown[]) => void,
				reject,
			})
			this.oneShotQueue.push({ id, sql, params })
			if (!this.oneShotScheduled) {
				this.oneShotScheduled = true
				queueMicrotask(() => {
					this.oneShotScheduled = false
					const queries = this.oneShotQueue
					this.oneShotQueue = []
					if (queries.length) this.routeReaderMsg({ t: 'query', queries })
				})
			}
		})
	}

	/**
	 * Debug/ops: run every query recorded this session against the LOCAL
	 * data with timing + EXPLAIN plans + dependency sizes. Expose it on the
	 * console and run it against PRODUCTION-sized data - dev-sized tables
	 * cannot validate index choices.
	 */
	analyze(): Promise<AnalyzeEntry[]> {
		if (this.terminalError) return Promise.reject(this.terminalError)
		if (this.destroyed) return Promise.reject(new Error('LocalDb destroyed'))
		const queries = [...this.recorded.values()]
		const id = ++this.queryId
		return new Promise<AnalyzeEntry[]>((resolve, reject) => {
			this.pendingAnalyze.set(id, { resolve, reject })
			this.routeReaderMsg({ t: 'analyze', id, queries })
		})
	}

	/** Index-advisor findings (config.advise). Dev tooling, not control flow. */
	onAdvice(l: (a: { key: QueryKey; sql: string; notes: string[] }) => void): Unsubscribe {
		this.adviceListeners.add(l)
		return () => this.adviceListeners.delete(l)
	}

	onSyncStatus(l: (s: SyncStatus) => void): Unsubscribe {
		this.statusListeners.add(l)
		// Replay the current state so a listener attached after a status
		// landed (including a terminal 'unsupported') still sees it. Async so
		// the subscribe call returns before the first invocation.
		if (this.lastStatus) {
			const s = this.lastStatus
			queueMicrotask(() => {
				if (this.statusListeners.has(l)) l(s)
			})
		}
		return () => this.statusListeners.delete(l)
	}

	/**
	 * Pause sync for THIS tab's writer (reads keep serving the local data).
	 * If this tab is the sync leader, the transport stops; a standby records
	 * the flag and honours it if promoted. Overrides pauseSyncWhenHidden's
	 * census until resumeSync(). A remote client pauses its host's writer, so
	 * the whole tab; likewise resumeSync and syncCommand.
	 */
	pauseSync(): void {
		this.toWriter({ t: 'pause' })
	}

	resumeSync(): void {
		this.toWriter({ t: 'resume' })
	}

	/**
	 * Sends a command to the active sync transport (LocalDbConfig.sync), e.g.
	 * `{ want: [...] }` to change what localsync syncs. The transport may run
	 * in another tab, and the last command is given to every transport that
	 * starts later (after boot, a pause or a failover).
	 */
	syncCommand(payload: unknown): void {
		this.toWriter({ t: 'sync-command', payload })
	}

	destroy(): void {
		if (this.destroyed) return
		this.toClients({
			t: 'status',
			status: {
				state: 'unsupported',
				reason: 'host-closed',
				error: 'the host LocalDb was destroyed',
			},
		})
		this.clients.clear()
		this.destroyed = true
		if (this.visibilityHandler)
			document.removeEventListener('visibilitychange', this.visibilityHandler)
		if (this.parkTimer) clearTimeout(this.parkTimer)
		this.writer?.terminate()
		this.releaseLock?.()
		this.host?.close()
		// Settle every outstanding promise - nothing can answer them now.
		this.repool(new Error('LocalDb destroyed'), 'never')
		this.subs.clear()
		for (const { timer } of this.idle.values()) clearTimeout(timer)
		this.idle.clear()
		this.pendingDeliveries.clear()
		this.statusListeners.clear()
		this.adviceListeners.clear()
	}

	/** To this tab's writer: directly, or through the host's control port. */
	private toWriter(m: ToWriter): void {
		if (this.writer) this.writer.postMessage(m)
		else void this.connected!.then(() => this.host!.postMessage(m))
	}
}
