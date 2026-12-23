// openEngine over an in-memory OPFS: the statement cache and the delta read.
import assert from 'node:assert/strict'

import './fake-opfs.ts'
import { hashBytes } from '../src/protocol.ts'
import { openEngine } from '../src/worker/engine.ts'

const e = await openEngine({ dbName: 'e', role: 'writer', connMode: 'multi' })
e.db.exec(`
	CREATE TABLE t (id TEXT PRIMARY KEY);
	CREATE TABLE u (id TEXT PRIMARY KEY, t_id TEXT);
	INSERT INTO t VALUES ('a'), ('b');
	INSERT INTO u VALUES ('u1', 'a'), ('u2', 'a'), ('u3', 'b');
`)
const rows = (sql: string, params?: unknown[]) =>
	JSON.parse(new TextDecoder().decode(e.execJsonBytes(sql, params))) as unknown[]

// Statements are cached: params of one run must not leak into the next.
{
	const one = 'SELECT id FROM t WHERE id = ?'
	assert.deepEqual(rows(one, ['a']), [{ id: 'a' }])
	assert.deepEqual(rows(one), [], 'unbound is NULL')
	const two = 'SELECT ? AS x, ? AS y'
	rows(two, ['x', 'secret'])
	assert.deepEqual(rows(two, ['x']), [{ x: 'x', y: null }])
	const { hash } = e.execJsonHashed(two, ['x', 'secret'], null)
	assert.notEqual(e.execJsonHashed(two, ['x'], null).hash, hash)
	e.execRows(`${one} OR ? IS NOT NULL`, 'id', ['a', 'all'])
	assert.equal(e.execRows(`${one} OR ? IS NOT NULL`, 'id', ['a']).length, 1)
	console.log('params do not leak ok')
}

// A repeated delta key still yields one key per row, stable across runs.
{
	const sql = 'SELECT t.id AS k, u.id FROM t JOIN u ON u.t_id = t.id ORDER BY u.id'
	const first = e.execRows(sql, 'k')
	assert.equal(new Set(first.map(([k]) => k)).size, 3)
	assert.deepEqual(
		first.map(([, , text]) => (JSON.parse(text!) as { id: string }).id),
		['u1', 'u2', 'u3']
	)
	const prev = new Map(first.map(([k, h]) => [k, h]))
	const again = e.execRows(sql, 'k', undefined, (k) => prev.get(k))
	assert.ok(
		again.every(([, , text]) => text === null),
		'unchanged rows are not sent again'
	)
	console.log('repeated delta keys ok')
}

// The same edit in two rows must not cancel out in the result hash.
{
	const enc = new TextEncoder()
	const doc = (a: number, pad: string, n: number) =>
		enc.encode(`[{"id":"r${a}","plays":${n}},{"id":"${pad}${a}","plays":${n}}]`)
	for (let a = 0; a < 2000; a++)
		for (const pad of ['s', 'ss', 'sss', 'ssss'])
			assert.notEqual(hashBytes(doc(a, pad, 10)), hashBytes(doc(a, pad, 18)))
	const bytes = enc.encode('xalignment does not matter')
	assert.equal(hashBytes(bytes.subarray(1)), hashBytes(bytes.slice(1)))
	assert.equal(hashBytes(enc.encode('hello')), 0x248bfa47, 'murmur3 reference value')
	console.log('result hash ok')
}

e.close()
console.log('engine.test.ts: all assertions passed')
