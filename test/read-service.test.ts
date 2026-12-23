// ReadService scheduling: a dirty query always gets a run. The real
// ReadService and registry run here against a stub engine whose one table
// holds a counter; `commit` bumps it the way a writer's notice does.
import assert from 'node:assert/strict'

import type { FromReader } from '../src/protocol.ts'
import type { QuerySpec } from '../src/types.ts'
import type { Engine } from '../src/worker/engine.ts'

import { queryKey } from '../src/protocol.ts'
import { ReadService } from '../src/worker/read-service.ts'

/** Read windows taken so far, over all harnesses. */
let windows = 0

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))

// Node has no Web Locks in every supported version; one holder at a time is
// all these cases need, and the delay makes each window span a real task.
Object.defineProperty(globalThis, 'navigator', {
	configurable: true,
	value: {
		locks: {
			request: async (_name: string, _opts: object, fn: () => unknown) => {
				windows++
				await sleep(1)
				return fn()
			},
		},
	},
})

function harness() {
	let data = 0
	let seq = 0
	let failing = false
	let broken = false
	let reopens = 0
	const runs = new Map<string, number>()
	const got: string[] = []
	const errors: string[] = []
	const engine = {
		baton: false,
		acquire: async () => {
			if (failing) throw new Error('handle busy')
		},
		release: () => {},
		tablesRead: () => new Set(['t']),
		execJsonHashed: (sql: string, _params: unknown, prev: number | null) => {
			runs.set(sql, (runs.get(sql) ?? 0) + 1)
			if (broken) throw new Error('malformed JSON')
			const bytes = new TextEncoder().encode(String(data))
			return { hash: data, bytes: data === prev ? null : bytes }
		},
		execRows: (_sql: string, _key: string, _p: unknown, prevHashOf?: (k: string) => unknown) => {
			if (broken) throw new Error('malformed JSON')
			return [['a', data, prevHashOf?.('a') === data ? null : String(data)]]
		},
		reopen: () => void reopens++,
	} as unknown as Engine
	const svc = new ReadService(engine, 'ldb:fence:test', (m: FromReader) => {
		if (m.t === 'r-results') {
			for (const b of m.batch) got.push(`${b.key}=${new TextDecoder().decode(b.bytes)}`)
		} else if (m.t === 'r-error') errors.push(m.error)
	})
	return {
		svc,
		got,
		errors,
		runs: (sql: string) => runs.get(sql) ?? 0,
		commit: (tables = ['t']) => {
			data++
			svc.onCommit({ seq: ++seq, tables, rows: 1 })
		},
		fail: (v: boolean) => (failing = v),
		/** Queries fail (or work again) from the next commit, which changes no data. */
		breakQueries: (v: boolean) => {
			broken = v
			svc.onCommit({ seq: ++seq, tables: ['t'], rows: 1 })
		},
		reset: () => svc.onCommit({ seq: ++seq, tables: [], rows: 0, reset: true }),
		reopens: () => reopens,
		sub: (key: string, spec: Partial<QuerySpec> = {}) => svc.subscribe(key, { sql: key, ...spec }),
	}
}

// Unsubscribe while the deps are being extracted (a fast unmount).
{
	const h = harness()
	const pending = h.sub('q')
	h.svc.unsubscribe('q')
	await pending
	for (let i = 0; i < 3; i++) {
		h.commit()
		await sleep(120)
	}
	assert.equal(h.runs('q'), 0, 'an unsubscribed query never runs')
	console.log('unsubscribe during dependency extraction ok')
}

// Queries mounted together share one read window, dependencies included.
{
	const h = harness()
	const before = windows
	await Promise.all(Array.from({ length: 20 }, (_, i) => h.sub(`q${i}`)))
	await sleep(20)
	assert.equal(h.got.length, 20, 'every query got its first result')
	assert.equal(windows - before, 1, 'in one window')
	h.commit(['other'])
	await sleep(150)
	assert.equal(h.runs('q0'), 1, 'with its deps known')
	console.log('mount batch ok')
}

// The same race with a second subscriber: only one of the two leaves.
{
	const h = harness()
	const other = { post: (m: FromReader) => m.t === 'r-results' && h.got.push('other') }
	const pending = [h.sub('q'), h.svc.subscribe('q', { sql: 'q' }, other)]
	h.svc.unsubscribe('q')
	await Promise.all(pending)
	h.commit()
	await sleep(150)
	assert.equal(h.got.at(-1), 'other', 'the remaining subscriber is served')
	console.log('unsubscribe one of two ok')
}

// Deps replace the unknown-deps placeholder: other tables do not re-run it.
{
	const h = harness()
	await h.sub('q')
	const before = h.runs('q')
	h.commit(['other'])
	await sleep(150)
	assert.equal(h.runs('q'), before, 'a commit on another table is ignored')
	console.log('deps indexed after registration ok')
}

// minIntervalMs: no delay on the first run, a trailing run for the rest, and
// a faster query is not held back by the slow one's timer.
{
	const h = harness()
	await h.sub('slow', { minIntervalMs: 400 })
	assert.deepEqual(h.got, ['slow=0'], 'first result is immediate')
	await h.sub('fast')
	h.commit()
	await sleep(200)
	assert.deepEqual(h.got.slice(2), ['fast=1'], 'fast query runs, slow one waits')
	h.commit()
	await sleep(400)
	assert.equal(h.got.filter((g) => g.startsWith('slow')).at(-1), 'slow=2', 'slow query catches up')
	assert.equal(h.runs('slow'), 2, 'one trailing run for both commits')
	console.log('minIntervalMs trailing run ok')
}

// A failed read window is retried without waiting for another commit, and
// reported once.
{
	const h = harness()
	await h.sub('q')
	h.fail(true)
	h.commit()
	await sleep(400)
	assert.equal(h.errors.length, 1, 'one report per failure streak')
	h.fail(false)
	await sleep(1000)
	assert.equal(h.got.at(-1), 'q=1', 'delivered once the window works again')
	console.log('failed read window retried ok')
}

// A query that fails and then returns its old result delivers it again: the
// client shows the error until it does.
for (const delta of [false, true]) {
	const h = harness()
	await h.sub('q', { delta })
	assert.equal(h.got.length, 1)
	h.breakQueries(true)
	await sleep(150)
	assert.equal(h.errors.length, 1)
	h.breakQueries(false)
	await sleep(150)
	assert.equal(h.got.length, 2, 'the unchanged result ships after an error')
	assert.equal(h.got[1], h.got[0])
	console.log(`error then unchanged result${delta ? ' (delta)' : ''} ok`)
}

// The file was started over: reopen, then re-run everything.
{
	const h = harness()
	await h.sub('q')
	const before = h.runs('q')
	h.reset()
	await sleep(150)
	assert.equal(h.reopens(), 1)
	assert.equal(h.runs('q'), before + 1, 'every query re-runs')
	console.log('reset notice ok')
}

// Keys identify the query exactly: these params share a 32-bit hash.
{
	const sql = 'SELECT * FROM t WHERE id = ?'
	assert.notEqual(queryKey(sql, ['00c']), queryKey(sql, ['01B']))
	assert.equal(queryKey(sql, ['00c']), queryKey(sql, ['00c']))
	assert.notEqual(queryKey(sql, ['a']), queryKey(sql, ['a'], { delta: true }))
	assert.equal(queryKey(sql), queryKey(sql, []))
	console.log('queryKey is collision-free ok')
}

console.log('read-service.test.ts: all assertions passed')
