// End-to-end smoke: boots LocalDb syncing through the in-process fake
// transport (fake-transport.ts), subscribes a few queries, and records
// every event so the headless driver can assert on window.__events.

import { framePort, LocalDb, serveFrames } from '../src/index.ts'
import { SMOKE_UPSTREAM, SMOKE_WASM } from './fake-transport.ts'

type Ev = [string, ...unknown[]]
const events: Ev[] = []
const w = globalThis as unknown as {
	__events: Ev[]
	__db: LocalDb
	__error: string | null
	__readers: Worker[]
}
w.__events = events
w.__error = null
w.__readers = []

const SCHEMA = `
	CREATE TABLE IF NOT EXISTS upload (
		id TEXT PRIMARY KEY,
		title TEXT NOT NULL,
		plays INTEGER NOT NULL
	);
	CREATE INDEX IF NOT EXISTS idx_upload_plays ON upload(plays);
`

// ?mode=multi|baton|single forces a connection tier (the headless CI
// driver exercises all three on Chromium); default probes normally.
// The multi-tab scenario also picks the database (?db=), the schema version
// (?v=) and a name for the tab (?tab=).
const params = new URLSearchParams(location.search)
const mode = params.get('mode') as 'multi' | 'baton' | 'single' | null
const tab = params.get('tab') ?? 'main'

// Records when this tab's writer worker loads SQLite (see writer.worker.ts).
const wasm = new BroadcastChannel(SMOKE_WASM)
wasm.onmessage = (e: MessageEvent<string>) => {
	if (e.data === tab) events.push(['writer-wasm'])
}

// In a frame (the panes scenario) this is a remote client of the top page.
const dbName = params.get('db') ?? `smoke-${mode ?? 'auto'}.db`
const remote = framePort(dbName)

const db = new LocalDb(
	{
		dbName,
		schemaSql: SCHEMA,
		schemaVersion: Number(params.get('v') ?? 1),
		sync: { transport: 'fake', options: { tables: ['upload'] } },
		readers: 2,
		...(mode ? { forceConnMode: mode } : {}),
	},
	remote
		? { remote }
		: {
				writer: new Worker('/smoke/dist/writer.worker.js', { type: 'module', name: tab }),
				spawnReader: () => {
					const r = new Worker('/smoke/dist/reader.worker.js', { type: 'module' })
					w.__readers.push(r)
					return r
				},
			}
)
if (!remote) serveFrames(db)
w.__db = db
// The driver appends upstream changes through this (see fake-transport.ts).
const upstream = new BroadcastChannel(SMOKE_UPSTREAM)
;(globalThis as unknown as { __upstream: (op: string) => void }).__upstream = (op) =>
	upstream.postMessage({ op })

void db.ready().then(() => events.push(['mode', db.getConnMode()]))

db.onSyncStatus((s) => events.push(['status', s.state]))

db.subscribe<{ id: string; title: string; plays: number }>(
	{ sql: 'SELECT id, title, plays FROM upload ORDER BY plays DESC, id LIMIT 5' },
	(r) => events.push(['top5', r.version, r.rows.length, r.rows[0]?.plays ?? null])
)

db.subscribe<{ n: number }>({ sql: 'SELECT count(*) AS n FROM upload' }, (r) =>
	events.push(['count', r.version, r.rows[0]?.n])
)

// Constant query: dirtied by every commit (no extractable deps) but its
// result never changes - the hash dedupe must deliver it exactly once.
db.subscribe<{ one: number }>({ sql: 'SELECT 1 AS one' }, (r) => events.push(['const', r.version]))

// Broken SQL must surface as an error result - never an eternal spinner.
db.subscribe({ sql: 'SELECT * FROM missing_table' }, (r) =>
	events.push(['badquery', r.error ? 'error' : 'ok'])
)

// One-shot (loader-path) query once sync is live.
const un = db.onSyncStatus((s) => {
	if (s.state === 'live') {
		un()
		void db
			.query<{ n: number }>('SELECT count(*) AS n FROM upload')
			.then((rows) => events.push(['oneshot', rows[0]?.n]))
			.catch((e) => events.push(['oneshot-error', String(e)]))
	}
})
