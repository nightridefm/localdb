// Inner bench body - bundled and executed by type-fidelity-bench.mjs.
// Runs under TZ=America/New_York like the tests (realistic non-UTC client).
import sqlite3InitModule from '@sqlite.org/sqlite-wasm'

import { ddlFor, models, rowJson } from '../examples/models.ts'
import { embedHints, wrapJsonSql } from '../src/worker/engine.ts'

const hints = embedHints(models)

const results = {}
const p50 = (a) => a.slice().sort((x, y) => x - y)[Math.floor(a.length / 2)]

// ── artist rows in stored form (bool 1/0, JSON text, ISO timestamps) ────
const N_ARTIST = 200_000
const sqlite3 = await sqlite3InitModule({ print: () => {}, printErr: () => {} })
const db = new sqlite3.oo1.DB(':memory:')
db.exec(ddlFor('artist', 'track', 'playlist', 'playlist_track'))
db.exec('BEGIN')
{
	const ins = db.prepare(
		'INSERT INTO artist (id, slug, name, bio, has_avatar, links, created_at, updated_at, is_verified) VALUES (?,?,?,?,?,?,?,?,?)'
	)
	for (let i = 0; i < N_ARTIST; i++) {
		ins
			.bind([
				i.toString(16).padStart(32, '0'),
				'artist-' + i,
				'Artist Name ' + i,
				i % 3 ? 'A moderately sized biography string for artist ' + i : null,
				i % 2,
				i % 5 ? '[{"label":"web","url":"https://example.com/' + i + '"}]' : null,
				'2026-07-03T12:41:13.736Z',
				'2026-07-03T12:41:13.736Z',
				i % 7 ? 0 : 1,
			])
			.stepReset()
	}
	ins.finalize()
}
db.exec('COMMIT')

// 1 ── read delivery A/B ─────────────────────────────────────────────────
function wrapPlain(names, inner) {
	return wrapJsonSql(inner, names)
}
function wrapTyped(names, inner) {
	return wrapJsonSql(inner, names, hints)
}
function colNames(sql) {
	const probe = db.prepare(sql)
	const names = []
	for (let i = 0; i < probe.columnCount; i++) names.push(probe.getColumnName(i))
	probe.finalize()
	return names
}
function readBench(inner, iters) {
	const names = colNames(inner)
	const out = {}
	for (const [label, wrap] of [
		['plain', wrapPlain(names, inner)],
		['typed', wrapTyped(names, inner)],
	]) {
		const times = []
		let bytes = 0
		for (let i = 0; i < iters; i++) {
			const t0 = performance.now()
			const text = String(db.selectValue(wrap))
			times.push(performance.now() - t0)
			bytes = text.length
		}
		out[label + '_p50_ms'] = +p50(times).toFixed(2)
		out.bytes = bytes
	}
	out.typed_vs_plain_pct = +(
		((out.typed_p50_ms - out.plain_p50_ms) / out.plain_p50_ms) *
		100
	).toFixed(1)
	return out
}
{
	results.read_grid_500 = readBench('SELECT * FROM artist ORDER BY created_at, id LIMIT 500', 50)
	console.log('1a. read 500 rows  ', JSON.stringify(results.read_grid_500))
	results.read_bulk_50k = readBench('SELECT * FROM artist ORDER BY created_at, id LIMIT 50000', 7)
	console.log('1b. read 50k rows  ', JSON.stringify(results.read_bulk_50k))
}

// 2 ── rowJson aggregate A/B (members-style nested rows) ─────────────────
{
	const plainRow = models.artist.columns.map((c) => `'${c}', a."${c}"`).join(', ')
	const inner = (row) =>
		`SELECT COALESCE(json_group_array(json(x)), '[]') FROM (SELECT json_object(${row}) AS x FROM artist a ORDER BY a.created_at, a.id LIMIT 5000)`
	const times = { plain: [], typed: [] }
	for (let i = 0; i < 30; i++) {
		let t0 = performance.now()
		db.selectValue(inner(plainRow))
		times.plain.push(performance.now() - t0)
		t0 = performance.now()
		db.selectValue(inner(rowJson('artist', 'a').replace(/^json_object\(|\)$/g, '')))
		times.typed.push(performance.now() - t0)
	}
	results.rowjson_5k = {
		plain_p50_ms: +p50(times.plain).toFixed(2),
		typed_p50_ms: +p50(times.typed).toFixed(2),
	}
	results.rowjson_5k.typed_vs_plain_pct = +(
		((results.rowjson_5k.typed_p50_ms - results.rowjson_5k.plain_p50_ms) /
			results.rowjson_5k.plain_p50_ms) *
		100
	).toFixed(1)
	console.log('2. rowJson 5k rows ', JSON.stringify(results.rowjson_5k))
}

console.log('\nRESULT_JSON ' + JSON.stringify(results))
db.close()
