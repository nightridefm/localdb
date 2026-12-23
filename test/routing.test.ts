// Wide-lane routing: which reader a query is sent to.
//
// This is correctness, not cache locality. A cross-database query sent to
// a reader that did not ATTACH the file fails with "no such table", so the
// lane arithmetic has to be exact - and it is the one part of the attach
// work that browser smoke can only catch by luck.
//
// LocalDb takes its workers by injection, so the REAL client runs here
// against fakes: no browser, no OPFS, no sqlite. Everything asserted below
// is the shipped routing path, not a reimplementation of it.

import assert from 'node:assert/strict'

import type { FromReader, ToReader } from '../src/protocol.ts'
import type { LocalDbConfig, ModelMeta } from '../src/types.ts'

import { LocalDb } from '../src/client/LocalDb.ts'
import { queryKey } from '../src/protocol.ts'

class FakeWorker {
	onmessage: ((e: MessageEvent<FromReader>) => void) | null = null
	onerror: ((e: ErrorEvent) => void) | null = null
	sent: ToReader[] = []
	postMessage(m: ToReader): void {
		this.sent.push(m)
	}
	terminate(): void {}
	deliver(m: FromReader): void {
		this.onmessage?.({ data: m } as MessageEvent<FromReader>)
	}
}
const asWorker = (w: FakeWorker) => w as unknown as Worker

const model = (over: Partial<ModelMeta> = {}): ModelMeta => ({
	table: 't',
	primaryKey: ['id'],
	columns: ['id'],
	boolColumns: [],
	jsonColumns: [],
	listColumns: [],
	ddl: '',
	...over,
})

type Harness = { db: LocalDb; writer: FakeWorker; readers: FakeWorker[] }

/** Build a client and drive it to topology-ready. `boot:false` leaves it queueing. */
function harness(
	cfg: Partial<LocalDbConfig> = {},
	connMode: 'multi' | 'baton' | 'single' = 'multi',
	boot = true
): Harness {
	const writer = new FakeWorker()
	const readers: FakeWorker[] = []
	const db = new LocalDb(
		{
			dbName: 'project.db',
			schemaSql: '',
			schemaVersion: 1,
			sync: { transport: 'test' },
			readers: 4,
			...cfg,
		},
		{
			writer: asWorker(writer),
			spawnReader: () => {
				const w = new FakeWorker()
				readers.push(w)
				return asWorker(w)
			},
		}
	)
	const h = { db, writer, readers }
	if (boot) bootReady(h, connMode)
	return h
}

function bootReady(h: Harness, connMode: 'multi' | 'baton' | 'single'): void {
	h.writer.deliver({ t: 'ready', connMode } as unknown as FromReader)
	if (connMode !== 'single') for (const r of h.readers) r.deliver({ t: 'r-ready' })
}

const ATTACH = [{ alias: 'tenant', dbName: 'tenant.db', schemaVersion: 1 }]
const tick = () => new Promise((r) => setTimeout(r, 0))

/** Reader indexes that received a subscribe for each of `sqls`. */
function subIndexes(h: Harness, sqls: string[]): number[] {
	return sqls.map((sql) => {
		const i = h.readers.findIndex((r) =>
			r.sent.some((m) => m.t === 'subscribe' && m.spec.sql === sql)
		)
		assert.notEqual(i, -1, `no reader received: ${sql}`)
		return i
	})
}

// Cross-db queries whose FIRST from/join table is LOCAL, so routingTable()
// hashes on a different table for each one. If the lane were not applied
// these would scatter across the pool - which the control case below
// asserts they actually do.
const LOCALS = ['link', 'item', 'note', 'part', 'cell', 'edge']
const crossSql = (t: string) => `SELECT x FROM ${t} l JOIN tenant.upload u ON u.id = l.upload_id`
const plainSql = (t: string) => `SELECT x FROM ${t} l JOIN upload u ON u.id = l.upload_id`

// ── r-init: only the wide readers are told to attach ────────────────────
{
	for (const [attachReaders, readerCount, wantWide] of [
		[undefined, 4, 1], // default
		[2, 4, 2],
		[9, 2, 2], // clamped to the pool size
		[0, 3, 1], // floored at 1
	] as const) {
		const h = harness({
			readers: readerCount,
			attach: ATTACH,
			...(attachReaders === undefined ? {} : { attachReaders }),
		})
		const withAttach = h.readers.map((r) =>
			r.sent.some((m) => m.t === 'r-init' && m.attach !== undefined)
		)
		assert.deepEqual(
			withAttach,
			Array.from({ length: readerCount }, (_, i) => i < wantWide),
			`attachReaders=${attachReaders} readers=${readerCount}`
		)
		h.db.destroy()
	}
}
console.log('r-init: attach reaches exactly the first K readers ok')

// ── r-init carries the MERGED models, writer keeps its own ──────────────
{
	const h = harness({
		attach: [
			{ alias: 'tenant', dbName: 'tenant.db', schemaVersion: 1, models: { Upload: model() } },
		],
		models: { Link: model() },
	})
	const init = h.readers[0]!.sent.find((m) => m.t === 'r-init')!
	assert.deepEqual(Object.keys(init.models!).sort(), ['Link', 'tenant:Upload'])
	const winit = h.writer.sent.find((m) => (m as { t: string }).t === 'init') as unknown as {
		config: { models: Record<string, ModelMeta> }
	}
	assert.deepEqual(Object.keys(winit.config.models), ['Link'], 'writer gets only its own models')
	h.db.destroy()
}
console.log('r-init: merged models to readers, own models to writer ok')

// ── subscriptions: cross-db confined to the lane ────────────────────────
{
	const h = harness({ readers: 4, attach: ATTACH, attachReaders: 1 })
	const sqls = LOCALS.map(crossSql)
	for (const sql of sqls) h.db.subscribe({ sql }, () => {})
	assert.deepEqual(
		subIndexes(h, sqls),
		sqls.map(() => 0),
		'every cross-db subscription must land on the single wide reader'
	)
	h.db.destroy()
}
{
	// CONTROL: the same corpus without the alias scatters over the pool, so
	// the assertion above is really the lane and not an artefact of hashing.
	const h = harness({ readers: 4, attach: ATTACH, attachReaders: 1 })
	const sqls = LOCALS.map(plainSql)
	for (const sql of sqls) h.db.subscribe({ sql }, () => {})
	const idx = subIndexes(h, sqls)
	assert.ok(new Set(idx).size > 1, `single-db queries should spread, got ${JSON.stringify(idx)}`)
	assert.ok(
		idx.every((i) => i >= 0 && i < 4),
		'and stay inside the pool'
	)
	h.db.destroy()
}
{
	const h = harness({ readers: 4, attach: ATTACH, attachReaders: 2 })
	const sqls = LOCALS.map(crossSql)
	for (const sql of sqls) h.db.subscribe({ sql }, () => {})
	const idx = subIndexes(h, sqls)
	assert.ok(
		idx.every((i) => i < 2),
		`attachReaders=2 confines to readers 0-1, got ${JSON.stringify(idx)}`
	)
	h.db.destroy()
}
console.log('subscribe: cross-db confined to the wide lane (with scatter control) ok')

// ── unsubscribe must reach the reader that holds the entry ──────────────
{
	const h = harness({ readers: 4, attach: ATTACH, attachReaders: 1 })
	const sql = crossSql('link')
	const off = h.db.subscribe({ sql }, () => {})
	const subOn = subIndexes(h, [sql])[0]!
	off()
	const unsubOn = h.readers.findIndex((r) => r.sent.some((m) => m.t === 'unsubscribe'))
	assert.equal(unsubOn, subOn, 'unsubscribe must reach the subscribing reader (registry leak)')
	h.db.destroy()
}
console.log('unsubscribe: routed to the same reader ok')

// ── queued-before-ready subscriptions route the same way ────────────────
{
	const h = harness({ readers: 4, attach: ATTACH, attachReaders: 1 }, 'multi', false)
	const sqls = LOCALS.map(crossSql)
	for (const sql of sqls) h.db.subscribe({ sql }, () => {})
	assert.ok(
		h.readers.every((r) => !r.sent.some((m) => m.t === 'subscribe')),
		'nothing dispatched before topology is ready'
	)
	bootReady(h, 'multi')
	assert.deepEqual(
		subIndexes(h, sqls),
		sqls.map(() => 0),
		'outbox replay honours the lane too'
	)
	h.db.destroy()
}
console.log('outbox replay: lane honoured ok')

// ── one-shot batches: mixed batch splits by lane ────────────────────────
{
	const h = harness({ readers: 4, attach: ATTACH, attachReaders: 1 })
	const cross = LOCALS.slice(0, 3).map(crossSql)
	const plain = LOCALS.slice(3).map(plainSql)
	for (const sql of [...cross, ...plain]) void h.db.query(sql).catch(() => {})
	await tick()
	const batched = h.readers.map((r) =>
		r.sent.filter((m) => m.t === 'query').flatMap((m) => m.queries.map((q) => q.sql))
	)
	for (let i = 1; i < batched.length; i++) {
		assert.ok(
			batched[i]!.every((s) => !cross.includes(s)),
			`reader ${i} is not wide and must get no cross-db one-shot`
		)
	}
	assert.deepEqual([...batched[0]!].filter((s) => cross.includes(s)).sort(), [...cross].sort())
	assert.ok(
		batched.slice(1).some((b) => b.length > 0),
		'single-db members still spread across the pool'
	)
	h.db.destroy()
}
console.log('one-shot: mixed batch split by lane ok')

// ── analyze goes somewhere that can prepare cross-db SQL ────────────────
{
	const h = harness({ readers: 4, attach: ATTACH, attachReaders: 1 })
	void h.db.analyze().catch(() => {})
	void h.db.analyze().catch(() => {})
	const gotAnalyze = h.readers.map((r) => r.sent.filter((m) => m.t === 'analyze').length)
	assert.deepEqual(gotAnalyze, [2, 0, 0, 0], 'analyze must not round-robin onto narrow readers')
	h.db.destroy()
}
console.log('analyze: pinned to a wide reader ok')

// ── no attach configured: dispatch is exactly as before ─────────────────
{
	const h = harness({ readers: 4 })
	const sqls = LOCALS.slice(0, 4).map(plainSql)
	for (const sql of sqls) void h.db.query(sql).catch(() => {})
	await tick()
	const counts = h.readers.map((r) =>
		r.sent.filter((m) => m.t === 'query').reduce((n, m) => n + m.queries.length, 0)
	)
	assert.deepEqual(counts, [1, 1, 1, 1], '4 one-shots split one per reader, as before attach')
	// analyze still round-robins when nothing is attached.
	void h.db.analyze().catch(() => {})
	void h.db.analyze().catch(() => {})
	const an = h.readers.map((r) => r.sent.filter((m) => m.t === 'analyze').length)
	assert.equal(
		an.filter((n) => n > 0).length,
		2,
		'without attach, analyze round-robins over the pool'
	)
	h.db.destroy()
}
console.log('no-attach: dispatch unchanged ok')

// ── single mode: cross-db fails closed, single-db keeps working ─────────
{
	const h = harness({ readers: 4, attach: ATTACH }, 'single')
	assert.equal(h.db.getConnMode(), 'single')
	let crossErr: string | undefined
	h.db.subscribe({ sql: crossSql('link') }, (r) => {
		crossErr = r.error
	})
	h.db.subscribe({ sql: plainSql('link') }, () => {})
	const crossQ: Promise<string> = h.db.query(crossSql('item')).then(
		() => 'RESOLVED - a cross-db one-shot must reject in single mode',
		(e: Error) => e.message
	)
	await tick()
	assert.match(crossErr ?? '', /'single' connection mode/, 'cross-db subscription errors')
	assert.match(await crossQ, /'single' connection mode/, 'cross-db one-shot rejects')
	const toWriter = h.writer.sent.filter((m) => (m as { t: string }).t === 'subscribe')
	assert.equal(toWriter.length, 1, 'the single-db subscription still reaches the writer')
	assert.equal(
		(toWriter[0] as { spec: { sql: string } }).spec.sql,
		plainSql('link'),
		'and it is the single-db one'
	)
	h.db.destroy()
}
console.log('single mode: cross-db fails closed, single-db unaffected ok')

// ── unsubscribe is idempotent across a re-subscribe of the same key ─────
{
	const h = harness({ readers: 2 })
	const spec = { sql: plainSql('link') }
	const stopOld = h.db.subscribe(spec, () => {})
	stopOld()
	h.db.subscribe(spec, () => {})
	// A stale second call (double cleanup) must not touch the live sub.
	stopOld()
	const count = (t: string) => h.readers.flatMap((r) => r.sent).filter((m) => m.t === t).length
	assert.equal(count('subscribe'), 2)
	assert.equal(count('unsubscribe'), 1, 'stale unsubscribe sends nothing')
	const r = h.readers.find((w) => w.sent.some((m) => m.t === 'subscribe'))!
	const key = (r.sent.find((m) => m.t === 'subscribe') as { key: string }).key
	r.deliver({
		t: 'r-results',
		batch: [{ key, version: 1, commitSeq: 1, bytes: new TextEncoder().encode('[]') }],
	})
	assert.ok(h.db.peek(spec), 'the live subscription still receives results')
	h.db.destroy()
}
console.log('unsubscribe: idempotent across re-subscribe ok')

// ── remount: the last snapshot shows at once ────────────────────────────
{
	const h = harness({ readers: 1 })
	const mount = (gcTimeMs?: number) => {
		const spec = { sql: plainSql('link'), ...(gcTimeMs === undefined ? {} : { gcTimeMs }) }
		const got: unknown[] = []
		return { spec, got, stop: h.db.subscribe(spec, (r) => got.push(r.error ?? r.rows)) }
	}
	const key = queryKey(plainSql('link'))
	const result = (rows: unknown[]) =>
		h.readers[0]!.deliver({
			t: 'r-results',
			batch: [
				{ key, version: 1, commitSeq: 1, bytes: new TextEncoder().encode(JSON.stringify(rows)) },
			],
		})
	const a = mount()
	result([1])
	a.stop()
	assert.deepEqual(h.db.peek(a.spec)?.rows, [1], 'peek (the hook) sees it before subscribing')
	result([99]) // in flight when the query was unsubscribed
	const b = mount()
	assert.deepEqual(b.got, [[1]], 'synchronously')
	result([2])
	await tick()
	assert.deepEqual(b.got.at(-1), [2], 'the fresh result replaces it')
	const sent = h.readers[0]!.sent.map((m) => m.t).filter((t) => t.endsWith('subscribe'))
	assert.deepEqual(sent, ['subscribe', 'unsubscribe', 'subscribe'], 'nothing runs in between')

	h.readers[0]!.deliver({ t: 'r-error', key, error: 'bad' })
	b.stop()
	assert.equal(h.db.peek(b.spec), null, 'an error is not kept')
	const c = mount(0)
	result([3])
	c.stop()
	assert.equal(h.db.peek(c.spec), null, 'gcTimeMs 0 keeps nothing')
	const d = mount(30)
	result([4])
	d.stop()
	assert.ok(h.db.peek(d.spec))
	await new Promise((r) => setTimeout(r, 60))
	assert.equal(h.db.peek(d.spec), null, 'dropped after gcTimeMs')
	h.db.destroy()
}
console.log('remount snapshot ok')

// ── repool: crash respawn, park/unpark, terminal ────────────────────────
// The pool is rebuilt three ways; each must settle what the old pool owed
// and leave the new one with exactly one registry entry per live key.
{
	const h = harness({ readers: 2 })
	h.db.subscribe({ sql: plainSql('link') }, () => {})
	const inFlight = h.db.query('SELECT 1').catch((e: Error) => e.message)
	await tick()
	h.readers[0]!.onerror!({ message: 'boom' } as ErrorEvent)
	assert.equal(await inFlight, 'reader pool restarted', 'in-flight one-shot rejected')
	const fresh = h.readers.slice(2)
	assert.equal(fresh.length, 2, 'a new pool was spawned')
	for (const r of fresh) r.deliver({ t: 'r-ready' })
	const subs = fresh.flatMap((r) => r.sent).filter((m) => m.t === 'subscribe')
	assert.equal(subs.length, 1, 'the live subscription replayed once')
	h.db.destroy()
}
{
	const h = harness({ readers: 2 })
	const db = h.db as unknown as { park(): void; unpark(): void }
	h.db.subscribe({ sql: plainSql('link') }, () => {})
	db.park()
	// Subscribed while parked: queued, then also covered by the replay.
	h.db.subscribe({ sql: plainSql('song') }, () => {})
	db.unpark()
	const fresh = h.readers.slice(2)
	for (const r of fresh) r.deliver({ t: 'r-ready' })
	const keys = fresh
		.flatMap((r) => r.sent)
		.filter((m) => m.t === 'subscribe')
		.map((m) => (m as { key: string }).key)
	assert.equal(keys.length, 2, 'one subscribe per live key after unpark')
	assert.equal(new Set(keys).size, 2)
	h.db.destroy()
}
{
	const h = harness({ readers: 2 })
	let terminated = 0
	for (const r of h.readers) r.terminate = () => void terminated++
	let subError: string | undefined
	h.db.subscribe({ sql: plainSql('link') }, (res) => (subError = res.error))
	const pending = h.db.query('SELECT 1').catch((e: Error) => e.message)
	await tick()
	h.writer.deliver({
		t: 'status',
		status: { state: 'unsupported', reason: 'worker-failed', error: 'x' },
	} as unknown as FromReader)
	assert.match(String(await pending), /localdb unsupported/, 'pending one-shot rejected')
	await tick()
	assert.match(subError ?? '', /localdb unsupported/, 'subscription gets the error')
	assert.equal(terminated, 2, 'the pool is terminated')
	h.db.destroy()
}
{
	// Parking only saves resources: no one-shot fails because of it. One in
	// flight when the pool parks runs again after unpark, one issued while
	// parked waits, and both resolve with their rows.
	const h = harness({ readers: 2 })
	const db = h.db as unknown as { park(): void; unpark(): void }
	const outcome = (p: Promise<unknown[]>) =>
		p.then(
			(rows) => rows,
			(e: Error) => e.message
		)
	const inFlight = outcome(h.db.query('SELECT 1 AS a'))
	await tick()
	assert.ok(
		h.readers.some((r) => r.sent.some((m) => m.t === 'query')),
		'dispatched before the park'
	)
	db.park()
	const whileParked = outcome(h.db.query('SELECT 2 AS a'))
	await tick()
	db.unpark()
	const fresh = h.readers.slice(2)
	for (const r of fresh) r.deliver({ t: 'r-ready' })
	const sent = fresh.flatMap((r) => r.sent).filter((m) => m.t === 'query') as Array<{
		queries: Array<{ id: number; sql: string }>
	}>
	const queries = sent.flatMap((m) => m.queries)
	assert.deepEqual(queries.map((q) => q.sql).sort(), ['SELECT 1 AS a', 'SELECT 2 AS a'])
	const enc = new TextEncoder()
	for (const r of fresh)
		for (const m of r.sent.filter((x) => x.t === 'query') as typeof sent)
			r.deliver({
				t: 'r-query-results',
				results: m.queries.map((q) => ({ id: q.id, bytes: enc.encode(`[{"sql":"${q.sql}"}]`) })),
			} as unknown as FromReader)
	assert.deepEqual(
		await inFlight,
		[{ sql: 'SELECT 1 AS a' }],
		'in flight at park: re-run, resolved'
	)
	assert.deepEqual(await whileParked, [{ sql: 'SELECT 2 AS a' }], 'issued while parked: resolved')
	h.db.destroy()
}
console.log('repool: crash, park/unpark, terminal ok')

// ── a reader that cannot open its database ──────────────────────────────
{
	const h = harness({ readers: 2 }, 'multi', false)
	h.writer.deliver({ t: 'ready', connMode: 'multi' } as unknown as FromReader)
	let state = ''
	h.db.onSyncStatus((s) => (state = s.state))
	const ready = h.db.ready().then(
		() => 'ready',
		() => 'rejected'
	)
	h.readers[0]!.deliver({ t: 'r-failed', error: 'SQLITE_CANTOPEN' })
	assert.equal(h.readers.length, 4, 'the pool is replaced')
	for (let i = 0; i < 3; i++) h.readers.at(-1)!.deliver({ t: 'r-failed', error: 'x' })
	assert.equal(state, 'unsupported', 'and given up on when it keeps failing')
	assert.equal(await ready, 'rejected', 'ready() settles')
	h.db.destroy()
}
console.log('reader open failure ok')

// ── subscriptions outlive the pool ──────────────────────────────────────
{
	const h = harness({ readers: 2 })
	const stop = h.db.subscribe({ sql: plainSql('link') }, () => {})
	h.writer.deliver({
		t: 'status',
		status: { state: 'unsupported', reason: 'worker-failed' },
	} as unknown as FromReader)
	stop() // a React unmount after the terminal screen
	h.db.destroy()
	let error: string | undefined
	h.db.subscribe({ sql: plainSql('song') }, (r) => (error = r.error))()
	const live = harness({ readers: 2 }).db
	live.destroy()
	live.subscribe({ sql: plainSql('song') }, (r) => (error = r.error))
	await tick()
	assert.match(error ?? '', /destroyed/, 'subscribing after destroy() reports an error')
}
console.log('subscribe and unsubscribe after the end ok')

// ── an app's exceptions stay the app's ──────────────────────────────────
{
	const h = harness({ readers: 2 })
	const uncaught: string[] = []
	const onUncaught = (e: Error) => void uncaught.push(e.message)
	process.on('uncaughtException', onUncaught)
	let delivered = 0
	h.db.subscribe({ sql: plainSql('link') }, () => {
		throw new Error('listener bug')
	})
	h.db.subscribe({ sql: 'SELECT 2 FROM link' }, () => delivered++)
	const keys = h.readers.flatMap((r) => r.sent).flatMap((m) => (m.t === 'subscribe' ? [m.key] : []))
	h.readers[0]!.deliver({
		t: 'r-results',
		batch: keys.map((key) => ({
			key,
			version: 1,
			commitSeq: 1,
			bytes: new TextEncoder().encode('[]'),
		})),
	})
	await tick()
	assert.equal(delivered, 1, 'the other listener is served')

	h.db.onSyncStatus(() => {
		throw new Error('status bug')
	})
	// An uncaught exception in a booted writer: the worker still runs.
	h.writer.onerror!({ message: 'timer bug' } as ErrorEvent)
	const pending = h.db.query('SELECT 1').catch((e: Error) => e.message)
	await tick()
	assert.ok(
		h.readers.some((r) => r.sent.some((m) => m.t === 'query')),
		'reads go on'
	)
	h.writer.deliver({
		t: 'status',
		status: { state: 'unsupported', reason: 'worker-failed' },
	} as unknown as FromReader)
	assert.match(String(await pending), /unsupported/, 'a throwing status listener blocks nothing')
	await tick()
	assert.deepEqual(uncaught, ['listener bug', 'status bug'], 'and both errors surface')
	process.off('uncaughtException', onUncaught)
	h.db.destroy()
}
console.log('throwing listeners ok')

console.log('routing.test.ts: all assertions passed')
