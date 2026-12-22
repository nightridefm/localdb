// Remote clients: a LocalDb running on another LocalDb's pool over
// MessagePorts. Real clients, real ReadServices and real ports; only the
// workers are in-process and the engine is a stub, whose one table holds a
// list of rows and a commit counter.
import assert from 'node:assert/strict'

import type { FromReader, FromWriter, ToReader, ToWriter } from '../src/protocol.ts'
import type { LocalDbConfig, QueryResult, SyncStatus } from '../src/types.ts'
import type { Engine } from '../src/worker/engine.ts'

import { LocalDb } from '../src/client/LocalDb.ts'
import { ReadService } from '../src/worker/read-service.ts'

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))
async function until(ok: () => boolean, what: string): Promise<void> {
	for (let i = 0; i < 200; i++) {
		if (ok()) return
		await sleep(10)
	}
	assert.fail(`timeout: ${what}`)
}

// Web Locks: a FIFO queue per name, shared holders together.
type Req = { shared: boolean; run: () => void }
const held = new Map<string, { shared: number; exclusive: boolean; queue: Req[] }>()
function pump(name: string): void {
	const l = held.get(name)!
	while (l.queue.length) {
		const next = l.queue[0]!
		if (l.exclusive || (!next.shared && l.shared)) return
		l.queue.shift()
		if (next.shared) l.shared++
		else l.exclusive = true
		next.run()
	}
}
function request(name: string, a: unknown, b?: () => unknown): Promise<unknown> {
	const fn = (b ?? a) as () => unknown
	const shared = !!b && (a as { mode?: string }).mode === 'shared'
	if (!held.has(name)) held.set(name, { shared: 0, exclusive: false, queue: [] })
	const l = held.get(name)!
	return new Promise((resolve, reject) => {
		const run = () =>
			void Promise.resolve()
				.then(fn)
				.then(resolve, reject)
				.finally(() => {
					if (shared) l.shared--
					else l.exclusive = false
					pump(name)
				})
		l.queue.push({ shared, run })
		pump(name)
	})
}
Object.defineProperty(globalThis, 'navigator', {
	configurable: true,
	value: { locks: { request } },
})

// ── In-process workers ──────────────────────────────────────────────────
let rows: Array<{ id: string; v: number }> = []
const runs = new Map<string, number>()
let slow: Promise<void> | null = null // a pending one makes one-shots hang

function stubEngine(): Engine {
	const enc = new TextEncoder()
	const result = (sql: string, params?: readonly unknown[]) =>
		enc.encode(
			JSON.stringify(params?.length ? [{ got: params[0] }] : rows.map((r) => ({ ...r, sql })))
		)
	return {
		baton: false,
		acquire: async () => {
			if (slow) await slow
		},
		release: () => {},
		tablesRead: () => new Set(['t']),
		explainScans: () => ['SCAN t'],
		approxRows: () => 100,
		explainPlan: () => ['SCAN t'],
		execJsonBytes: (sql: string, params?: readonly unknown[]) => result(sql, params),
		execJsonHashed: (sql: string, _p: unknown, prev: number | null) => {
			if (sql.includes('broken')) throw new Error('no such table')
			runs.set(sql, (runs.get(sql) ?? 0) + 1)
			const bytes = result(sql)
			const hash = bytes.reduce((h, b) => (Math.imul(h, 31) + b) | 0, 7)
			return { hash, bytes: hash === prev ? null : bytes }
		},
		execRows: (sql: string, _k: string, _p: unknown, prev?: (k: string) => number | undefined) => {
			runs.set(sql, (runs.get(sql) ?? 0) + 1)
			return rows.map((r) => [r.id, r.v, prev?.(r.id) === r.v ? null : JSON.stringify(r)])
		},
	} as unknown as Engine
}

class FakeWorker {
	onmessage: ((e: MessageEvent) => void) | null = null
	onerror: ((e: ErrorEvent) => void) | null = null
	svc: ReadService | null = null
	alive = true
	control: ToWriter[] = []
	emit(m: FromReader | FromWriter): void {
		// A real worker's message is a later task, with buffers cloned.
		setTimeout(
			() => this.alive && this.onmessage?.({ data: structuredClone(m) } as MessageEvent),
			0
		)
	}
	host(advise = false): void {
		this.svc = new ReadService(stubEngine(), 'fence', (m) => this.emit(m), { advise })
	}
	postMessage(m: ToReader | ToWriter, transfer: Transferable[] = []): void {
		if (!this.alive) return
		if (m.t === 'r-init') {
			this.host(m.advise)
			this.emit({ t: 'r-ready' })
		} else if (m.t === 'r-port') this.svc!.connect(transfer[0] as MessagePort, m.lock)
		else if (m.t === 'init' || m.t === 'pause' || m.t === 'resume' || m.t === 'sync-command')
			this.control.push(m)
		else void this.svc?.receive(m as ToReader)
	}
	terminate(): void {
		this.alive = false
	}
}

const CONFIG: LocalDbConfig = {
	dbName: 'app.db',
	schemaSql: 'CREATE TABLE t',
	schemaVersion: 1,
	sync: { transport: 'test' },
	readers: 2,
}

function startHost(cfg: Partial<LocalDbConfig> = {}, connMode: 'multi' | 'single' = 'multi') {
	const writer = new FakeWorker()
	const readers: FakeWorker[] = []
	const db = new LocalDb(
		{ ...CONFIG, ...cfg },
		{
			writer: writer as unknown as Worker,
			spawnReader: () => {
				const w = new FakeWorker()
				readers.push(w)
				return w as unknown as Worker
			},
		}
	)
	if (connMode === 'single') writer.host()
	writer.emit({ t: 'ready', connMode })
	const status = (s: SyncStatus) => writer.emit({ t: 'status', status: s })
	const commit = () => {
		for (const w of [writer, ...readers]) {
			if (w.alive) w.svc?.onCommit({ seq: 1, tables: ['t'], rows: 1 })
		}
	}
	return { db, writer, readers, status, commit }
}
type Host = ReturnType<typeof startHost>

function connect(h: Host, cfg: Partial<LocalDbConfig> = {}) {
	const { port1, port2 } = new MessageChannel()
	h.db.accept(port2)
	const db = new LocalDb({ ...CONFIG, ...cfg }, { remote: port1 })
	const statuses: string[] = []
	db.onSyncStatus((s) => statuses.push(s.state === 'unsupported' ? s.reason : s.state))
	return { db, statuses }
}

type Row = { id: string; v: number }
function live(db: LocalDb, sql: string, opts: object = {}) {
	const s: { last: QueryResult<Row> | null; n: number; stop: () => void } = {
		last: null,
		n: 0,
		stop: () => {},
	}
	s.stop = db.subscribe<Row>({ sql, ...opts }, (r) => {
		s.last = r
		s.n++
	})
	return s
}
const values = (s: { last: QueryResult<Row> | null }) => s.last?.rows.map((r) => r.v).join()
const reset = () => {
	rows = [
		{ id: 'a', v: 1 },
		{ id: 'b', v: 2 },
	]
	runs.clear()
}

// Shared query: one run per commit, every client served, buffers readable.
{
	reset()
	const h = startHost()
	const one = connect(h)
	const two = connect(h)
	await Promise.all([h.db.ready(), one.db.ready(), two.db.ready()])
	assert.equal(one.db.getConnMode(), 'multi')
	const subs = [h.db, one.db, two.db].map((db) => live(db, 'SELECT * FROM t'))
	await until(() => subs.every((s) => values(s) === '1,2'), 'initial results')
	await sleep(150)
	const before = runs.get('SELECT * FROM t')!
	rows[0]!.v = 10
	h.commit()
	await until(() => subs.every((s) => values(s) === '10,2'), 'commit reaches every client')
	assert.equal(runs.get('SELECT * FROM t'), before + 1, 'one run for three clients')

	// One leaves: the others keep updating. All leave: it stops running.
	subs[1]!.stop()
	await sleep(120)
	rows[0]!.v = 11
	h.commit()
	await until(() => values(subs[0]!) === '11,2' && values(subs[2]!) === '11,2', 'others update')
	assert.equal(values(subs[1]!), '10,2')
	subs[0]!.stop()
	subs[2]!.stop()
	await sleep(120)
	const idle = runs.get('SELECT * FROM t')
	h.commit()
	await sleep(150)
	assert.equal(runs.get('SELECT * FROM t'), idle, 'no subscribers, no runs')
	console.log('shared query: one run, fan-out, unsubscribe ok')
}

// Late joiner on a delta query: full result, and both stay exact.
{
	reset()
	const h = startHost()
	const one = connect(h)
	const two = connect(h)
	const first = live(one.db, 'SELECT id, v FROM t', { delta: true })
	await until(() => values(first) === '1,2', 'first delta client')
	rows = [rows[1]!, { id: 'c', v: 3 }]
	h.commit()
	await until(() => values(first) === '2,3', 'delta patch')
	const late = live(two.db, 'SELECT id, v FROM t', { delta: true })
	await until(() => values(late) === '2,3', 'late joiner gets every row')
	assert.equal(values(first), '2,3')
	rows = [...rows, { id: 'd', v: 4 }]
	await sleep(120)
	h.commit()
	await until(() => values(first) === '2,3,4' && values(late) === '2,3,4', 'both patched')
	console.log('delta late joiner ok')
}

// Replies go to the client that asked, though ids repeat across clients.
{
	reset()
	const h = startHost({ advise: true })
	const one = connect(h, { advise: true })
	const two = connect(h, { advise: true })
	const got = await Promise.all(
		[h.db, one.db, two.db].map((db, i) => db.query<{ got: number }>('SELECT ?', [i]))
	)
	assert.deepEqual(
		got.map((r) => r[0]!.got),
		[0, 1, 2]
	)
	const advice = [0, 0]
	h.db.onAdvice(() => advice[0]!++)
	one.db.onAdvice(() => advice[1]!++)
	const bad = live(one.db, 'SELECT * FROM broken')
	const badToo = live(two.db, 'SELECT * FROM broken')
	await until(() => !!bad.last?.error && !!badToo.last?.error, 'query error reaches subscribers')
	assert.deepEqual(advice, [0, 1], 'advice goes to the client that subscribed')
	assert.ok((await one.db.analyze()).length, 'analyze answers the client')
	console.log('replies per client ok')
}

// The client's document goes away: its lock is released, nothing else.
{
	reset()
	const h = startHost()
	const one = connect(h)
	const s = live(one.db, 'SELECT v FROM t')
	await until(() => !!s.last, 'subscribed')
	const release = (one.db as unknown as { releaseLock: () => void }).releaseLock
	release()
	await sleep(120)
	const n = runs.get('SELECT v FROM t')
	h.commit()
	await sleep(150)
	assert.equal(runs.get('SELECT v FROM t'), n, 'subscriptions of a gone client are dropped')
	assert.equal((h.db as unknown as { clients: Map<unknown, unknown> }).clients.size, 0)
	console.log('released lock drops the client ok')
}

// Host reader crash: in-flight one-shots reject, subscriptions replay.
{
	reset()
	const h = startHost()
	const one = connect(h)
	const s = live(one.db, 'SELECT * FROM t')
	await until(() => values(s) === '1,2', 'subscribed')
	let unblock!: () => void
	slow = new Promise((r) => (unblock = r))
	const inFlight = one.db.query('SELECT ?', [1]).then(
		() => 'resolved',
		(e: Error) => e.message
	)
	await sleep(30)
	h.readers[0]!.onerror!({ message: 'boom' } as ErrorEvent)
	assert.equal(await inFlight, 'reader pool restarted')
	assert.equal(values(s), '1,2', 'the snapshot survives')
	slow = null
	unblock()
	rows[0]!.v = 5
	await until(() => values(s) === '5,2', 'replayed onto the new pool')
	assert.equal((await one.db.query<{ got: number }>('SELECT ?', [9]))[0]!.got, 9)
	assert.equal(h.readers.length, 4)
	console.log('host crash respawn ok')
}

// Park: in-flight and new one-shots wait for the unpark.
{
	reset()
	const h = startHost()
	const one = connect(h)
	const s = live(one.db, 'SELECT * FROM t')
	await until(() => values(s) === '1,2', 'subscribed')
	const pool = h.db as unknown as { park(): void; unpark(): void }
	let unblock!: () => void
	slow = new Promise((r) => (unblock = r))
	const running = one.db.query<{ got: number }>('SELECT ?', [1])
	await sleep(30)
	pool.park()
	slow = null
	unblock()
	await sleep(30)
	const queued = one.db.query<{ got: number }>('SELECT ?', [2])
	const late = connect(h) // connects while there is no pool
	rows[1]!.v = 7
	await sleep(50)
	assert.equal(values(s), '1,2', 'parked: the snapshot stays')
	pool.unpark()
	assert.equal((await running)[0]!.got, 1)
	assert.equal((await queued)[0]!.got, 2)
	await until(() => values(s) === '1,7', 'replayed after unpark')
	await late.db.ready()
	console.log('park and unpark ok')
}

// Status: replay, broadcasts, sync controls, terminal states.
{
	reset()
	const h = startHost()
	h.status({ state: 'connecting' })
	await sleep(10)
	const one = connect(h)
	one.db.syncCommand({ want: 1 }) // before the connection is up
	await until(() => one.statuses.includes('connecting'), 'status replay')
	h.status({ state: 'live' })
	await until(() => one.statuses.at(-1) === 'live', 'status broadcast')
	one.db.pauseSync()
	one.db.resumeSync()
	await until(() => h.writer.control.length === 4, 'controls forwarded')
	assert.deepEqual(
		h.writer.control.map((m) => m.t),
		['init', 'sync-command', 'pause', 'resume']
	)

	const other = connect(h, { schemaVersion: 2, alignCommits: true })
	const err = await other.db.ready().then(
		() => '',
		(e: Error) => e.message
	)
	assert.match(err, /host-mismatch.*schemaVersion, alignCommits/)
	assert.deepEqual(other.statuses, ['host-mismatch'])

	h.status({ state: 'unsupported', reason: 'storage-failed', error: 'x' })
	await until(() => one.statuses.at(-1) === 'storage-failed', 'terminal status forwarded')
	await assert.rejects(one.db.query('SELECT ?', [1]), /storage-failed/)

	const h2 = startHost()
	const two = connect(h2)
	await two.db.ready()
	h2.db.destroy()
	await until(() => two.statuses.at(-1) === 'host-closed', 'destroyed host')
	const three = connect(h2)
	await until(() => three.statuses.at(-1) === 'host-closed', 'already destroyed host')
	console.log('status, controls, mismatch, terminal ok')
}

// 'single': the writer hosts the reads, for remote clients too.
{
	reset()
	const h = startHost({}, 'single')
	const one = connect(h)
	const s = live(one.db, 'SELECT * FROM t')
	const own = live(h.db, 'SELECT * FROM t')
	await until(() => values(s) === '1,2' && values(own) === '1,2', 'both served by the writer')
	assert.equal(one.db.getConnMode(), 'single')
	assert.equal((await one.db.query<{ got: number }>('SELECT ?', [3]))[0]!.got, 3)
	one.db.destroy()
	await sleep(120)
	rows[0]!.v = 8
	h.commit()
	await until(() => values(own) === '8,2', 'the host is unaffected by a client leaving')
	console.log('single mode ok')
}

console.log('remote.test.ts: all assertions passed')
process.exit(0)
