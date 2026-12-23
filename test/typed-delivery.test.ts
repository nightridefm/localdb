// End-to-end type-fidelity test for delivery: values in their stored form
// (booleans 1/0, ISO-8601 timestamps, JSON text, numbers in typed columns),
// as a sync transport writes them -> the engine's json_object delivery
// wrapper -> JSON.parse, asserting the types a consumer actually receives.
// Runs under TZ=America/New_York (run.mjs) to catch local-time leakage.
//
// The failure classes this guards: booleans delivered as 0/1 (React
// `{x && <jsx>}` gates render a literal 0), JSON columns delivered as
// escaped strings instead of arrays/objects, and nested rowJson embeds
// losing either.
import assert from 'node:assert/strict'

import { ddlFor, models, rowJson } from '../examples/models.ts'
import { embedHints, wrapJsonSql } from '../src/worker/engine.ts'
import { initSqlite } from './init-sqlite.ts'

const sqlite3 = await initSqlite()
const db = new sqlite3.oo1.DB(':memory:')
db.exec(ddlFor('playlist', 'artist', 'track'))

const hints = embedHints(models)

// The engine's read wrapper: the column probe is reproduced, the SQL is
// the shipped wrapJsonSql.
function queryRows(sql: string): Record<string, unknown>[] {
	const probe = db.prepare(sql)
	const names: string[] = []
	for (let i = 0; i < probe.columnCount; i++) {
		names.push((probe as unknown as { getColumnName: (i: number) => string }).getColumnName(i))
	}
	probe.finalize()
	return JSON.parse(String(db.selectValue(wrapJsonSql(sql, names, hints)))) as Record<
		string,
		unknown
	>[]
}

function insert(table: string, value: Record<string, string | number | null>) {
	const cols = Object.keys(value)
	db.exec({
		sql: `INSERT INTO "${table}" (${cols.map((c) => `"${c}"`).join(',')}) VALUES (${cols.map(() => '?').join(',')})`,
		bind: cols.map((c) => value[c]!),
	})
}

// ── booleans: stored 1/0, usable in bare SQL predicates ─────────────────
insert('playlist', { id: 'p1', name: 'Main', show_on_home: 1, is_active: 1, weight: 3 })
insert('playlist', { id: 'p2', name: 'Hidden', show_on_home: 0, is_active: 0, weight: 1 })
assert.equal(db.selectValue(`SELECT count(*) FROM playlist WHERE show_on_home`), 1)
assert.equal(db.selectValue(`SELECT id FROM playlist WHERE show_on_home`), 'p1')
const [p1] = queryRows(`SELECT * FROM playlist WHERE id='p1'`)
assert.equal(p1!.show_on_home, true)
assert.equal(p1!.is_active, true)

// ── JSON columns + boolean delivery ─────────────────────────────────────
insert('artist', {
	id: 'a1',
	name: 'Overboard',
	slug: 'overboard',
	is_verified: 0,
	has_avatar: 1,
	links: '[{"label":"web","url":"https://x.example"}]',
	created_at: '2026-07-11T08:16:53.900Z',
	updated_at: '2026-07-11T08:16:53.900Z',
})

// Direct select (`SELECT a.*`): booleans are REAL JSON booleans, JSON
// columns are real parsed values, timestamps ISO strings untouched.
const [artist] = queryRows(`SELECT * FROM artist WHERE id='a1'`)
assert.equal(artist!.is_verified, false)
assert.equal(artist!.has_avatar, true)
assert.ok(Array.isArray(artist!.links), 'links delivered as a real array')
assert.equal((artist!.links as { label: string }[])[0]!.label, 'web')
assert.equal(artist!.created_at, '2026-07-11T08:16:53.900Z')

// rowJson nesting (`... AS artist__json`): same fidelity inside the
// embedded row.
const [wrapped] = queryRows(
	`SELECT ${rowJson('artist', 'a')} AS artist__json FROM artist a WHERE a.id='a1'`
)
const nested = wrapped!.artist as Record<string, unknown>
assert.equal(nested.is_verified, false)
assert.equal(nested.has_avatar, true)
assert.ok(Array.isArray(nested.links), 'nested links is a real array')
// NULL booleans stay null, not false.
insert('artist', { id: 'a2', name: 'NoFlag', slug: 'noflag' })
const [nullArtist] = queryRows(`SELECT * FROM artist WHERE id='a2'`)
assert.equal(nullArtist!.is_verified, null)

// ── numbers ─────────────────────────────────────────────────────────────
insert('track', { id: 't1', title: 'Seed', duration: 180.5, lufs: -14, track_number: 7 })
const [track] = queryRows(`SELECT duration, lufs, track_number FROM track WHERE id='t1'`)
assert.equal(track!.duration, 180.5)
assert.equal(track!.lufs, -14)
assert.equal(track!.track_number, 7)

// ── wrapper shape: empty result, row order, nested JSON not re-escaped ──
assert.deepEqual(queryRows(`SELECT * FROM artist WHERE 0`), [])
assert.deepEqual(
	queryRows(`SELECT id FROM artist ORDER BY id DESC`).map((r) => r.id),
	['a2', 'a1']
)
assert.deepEqual(queryRows(`SELECT json_array(1, 'x') AS v__json, id FROM artist WHERE id='a1'`), [
	{ v: [1, 'x'], id: 'a1' },
])

// ── repeated column names: each reads its own column, the last one wins ─
insert('playlist', { id: 'p3', name: 'Third', is_active: 1 })
assert.deepEqual(
	queryRows(
		`SELECT p.id, a.id, p.name, a.name FROM playlist p JOIN artist a ON a.id='a1' WHERE p.id='p3'`
	),
	[{ id: 'a1', name: 'Overboard' }]
)
assert.deepEqual(queryRows(`SELECT id FROM playlist WHERE id='p3' -- note`), [{ id: 'p3' }])
assert.deepEqual(
	queryRows(`WITH x AS (SELECT id FROM playlist) SELECT id FROM x ORDER BY id DESC LIMIT 1`),
	[{ id: 'p3' }],
	'a query with its own CTE'
)

db.close()
console.log('typed-delivery.test.ts: all assertions passed')
