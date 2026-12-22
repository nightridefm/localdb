// In-process fake sync transport for the smoke pages. It stands in for a
// real server so the smoke exercises localdb's whole sync write path (the
// registered transport, run inside the write fence, commit notices,
// status, pause/resume, FTS build on 'live') without any network.
//
// The "server" is an append-only change log kept in the writer worker,
// seeded with 50 upload rows. Pages (and the headless driver through
// them) append to it over the SMOKE_UPSTREAM BroadcastChannel, which
// reaches every writer worker of the page; each transport applies only
// the tables in its options. The applied position is stored in the local
// database in the same transaction as the rows, so a paused transport
// catches up from it on resume.
//
// Upstream ops: 'insert' (one upload row), 'update' (the middle upload row
// gains 1000 plays), 'pair' (an upload row and a link row in one
// transaction).

import type { SyncTransport, TransportContext, TransportDb } from '../src/sync/transport.ts'

export const SMOKE_UPSTREAM = 'ldb-smoke-upstream'
/** Carries the worker name of each writer that instantiates sqlite-wasm. */
export const SMOKE_WASM = 'ldb-smoke-wasm'

type Row = Record<string, string | number>
type Change = { table: string; row: Row }

const log: Change[][] = [] // one entry per upstream transaction
const listeners = new Set<() => void>()
let rowSeq = 0

function uploadRow(prefix: string): Row {
	rowSeq++
	const n = String(rowSeq).padStart(6, '0')
	return { id: `${prefix}-${n}`, title: `${prefix} ${rowSeq}`, plays: (rowSeq * 7) % 1000 }
}

function append(op: string): void {
	if (op === 'insert') {
		log.push([{ table: 'upload', row: uploadRow('row') }])
	} else if (op === 'update') {
		const uploads = log.flat().filter((c) => c.table === 'upload')
		const src = uploads[Math.floor(uploads.length / 2)]!.row
		log.push([{ table: 'upload', row: { ...src, plays: Number(src.plays) + 1000 } }])
	} else if (op === 'pair') {
		const up = uploadRow('pair')
		const link = { id: `link-${rowSeq}`, upload_id: up.id!, position: rowSeq }
		log.push([
			{ table: 'upload', row: up },
			{ table: 'link', row: link },
		])
	} else {
		return
	}
	for (const l of listeners) l()
}

for (let i = 0; i < 50; i++) append('insert')
new BroadcastChannel(SMOKE_UPSTREAM).onmessage = (e: MessageEvent<{ op: string }>) =>
	append(e.data.op)

const q = (name: string) => `"${name.replaceAll('"', '""')}"`

function upsert(db: TransportDb, table: string, row: Row): void {
	const cols = Object.keys(row)
	const set = cols.filter((c) => c !== 'id').map((c) => `${q(c)}=excluded.${q(c)}`)
	db.exec(
		`INSERT INTO ${q(table)} (${cols.map(q).join(',')}) VALUES (${cols.map(() => '?').join(',')})
		 ON CONFLICT(id) DO UPDATE SET ${set.join(',')}`,
		cols.map((c) => row[c]!)
	)
}

export function fakeTransport(ctx: TransportContext, options: unknown): SyncTransport {
	const tables = new Set((options as { tables: string[] }).tables)
	const key = [...tables].sort().join(',')
	let stopped = false
	let live = false
	// One catch-up at a time; an append during one runs another after it.
	let running: Promise<void> | null = null
	let again = false

	const catchUp = async (): Promise<void> => {
		const touched = new Set<string>()
		let rows = 0
		await ctx.run((db) => {
			db.exec('CREATE TABLE IF NOT EXISTS _smoke_cursor (k TEXT PRIMARY KEY, n INTEGER NOT NULL)')
			const at = Number(db.all('SELECT n FROM _smoke_cursor WHERE k = ?', [key])[0]?.[0] ?? 0)
			if (at >= log.length) return
			db.exec('BEGIN')
			try {
				for (let i = at; i < log.length; i++) {
					for (const c of log[i]!) {
						if (!tables.has(c.table)) continue
						upsert(db, c.table, c.row)
						touched.add(c.table)
						rows++
					}
				}
				db.exec(
					'INSERT INTO _smoke_cursor VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET n = excluded.n',
					[key, log.length]
				)
				db.exec('COMMIT')
			} catch (err) {
				db.exec('ROLLBACK')
				throw err
			}
		})
		if (touched.size) ctx.committed([...touched], rows)
		if (!live) {
			live = true
			ctx.status({ state: 'live' })
		}
	}

	const schedule = (): void => {
		if (stopped) return
		if (running) {
			again = true
			return
		}
		again = false
		running = catchUp()
			.catch((err: unknown) => ctx.status({ state: 'error', error: String(err), retryInMs: 0 }))
			.finally(() => {
				running = null
				if (again) schedule()
			})
	}

	return {
		start() {
			listeners.add(schedule)
			schedule()
		},
		stop() {
			stopped = true
			listeners.delete(schedule)
		},
	}
}
