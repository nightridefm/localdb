// The real writer worker over an in-memory OPFS: starting over after a
// writer died mid-commit, and which transport a sync command reaches.
import assert from 'node:assert/strict'

import type { TransportContext, TransportDb } from '../src/sync/transport.ts'
import type { CommitNotice } from '../src/types.ts'

import { commitChannel, statusChannel } from '../src/protocol.ts'
import { files } from './fake-opfs.ts'

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))
async function until(what: string, ok: () => boolean): Promise<void> {
	for (let i = 0; i < 300 && !ok(); i++) await sleep(10)
	assert.ok(ok(), what)
}

const posted: Array<{ t: string; error?: string; status?: { state: string } }> = []
const scope = globalThis as unknown as {
	postMessage: (m: (typeof posted)[number]) => void
	onmessage: ((e: { data: unknown }) => void) | null
}
scope.postMessage = (m) => void posted.push(m)
scope.onmessage = null
const { registerSyncTransport } = await import('../src/worker/writer.worker.ts')
const send = (data: unknown) => scope.onmessage!({ data })
const errors = () => posted.filter((m) => m.t === 'error').map((m) => m.error)

const FILE = 'w.db@v1'
const MARKER = `${FILE}-dirty`
const markerSet = () => files.get(MARKER)!.bytes[0] === 1
const setMarker = () => void (files.get(MARKER)!.bytes[0] = 1)

let ctx!: TransportContext
const log: string[] = []
registerSyncTransport('t', (c) => {
	ctx = c
	return {
		start: () => void log.push('start'),
		stop: () => void log.push('stop'),
		command: (p) => {
			log.push(`command ${String(p)}`)
			if (p === 'boom') throw new Error('bad payload')
		},
	}
})

const notices: CommitNotice[] = []
const commits = new BroadcastChannel(commitChannel(FILE))
commits.onmessage = (e) => void notices.push((e as MessageEvent<CommitNotice>).data)
// Another tab's writer, as seen on the status channel.
const heard: Array<{ command?: { payload: unknown } }> = []
const otherTab = new BroadcastChannel(statusChannel(FILE))
otherTab.onmessage = (e) => void heard.push((e as MessageEvent<(typeof heard)[number]>).data)

// Garbage where the database should be: opening it reports corruption, and
// no marker says why. It has to be started over, not end in 'unsupported'.
const junk = new Uint8Array(8192).fill(0x5a)
junk.set(new TextEncoder().encode('SQLite format 3\0'))
files.set(FILE, { bytes: junk, size: junk.length })

send({
	t: 'init',
	config: {
		dbName: FILE,
		baseName: 'w.db',
		schemaVersion: 1,
		schemaSql: 'CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, v TEXT)',
		fts: [{ table: 't', columns: ['v'] }],
		pauseSyncWhenHidden: true,
		forceConnMode: 'multi',
		sync: { transport: 't' },
	},
})
// Sent before anything booted.
send({ t: 'sync-command', payload: 'first' })
send({ t: 'sync-command', payload: 'second' })

const count = () => ctx.run((db) => Number(db.all('SELECT count(*) FROM t')[0]![0]))
const fill = (db: TransportDb, n: number) =>
	db.exec(
		`INSERT INTO t WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < ${n})
		 SELECT i, hex(randomblob(50)) FROM s`
	)

{
	await until('the transport starts', () => log.length >= 2)
	assert.ok(!posted.some((m) => m.status?.state === 'unsupported'), 'not terminal')
	assert.equal(await count(), 0)
	assert.ok(
		notices.some((n) => n.reset),
		'readers are told to reopen'
	)
	console.log('corrupt file at boot: started over ok')

	assert.deepEqual(log, ['start', 'command second'], 'the last early command, after start()')
	console.log('command before boot ok')
}

// The marker is set for the whole window and cleared by its end, also when
// the transport throws; a transaction it left open does not outlive it.
{
	await ctx.run((db) => {
		assert.ok(markerSet(), 'set before the first write')
		fill(db, 500)
	})
	assert.ok(!markerSet(), 'cleared after a commit')
	await assert.rejects(
		ctx.run((db) => {
			db.exec('BEGIN')
			db.exec('DELETE FROM t')
			throw new Error('transport bug')
		}),
		/transport bug/
	)
	assert.ok(!markerSet(), 'cleared after a throw')
	assert.equal(await count(), 500, 'the open transaction was rolled back')
	console.log('write marker window ok')
}

// Another tab's writer died in its window while this one leads: the file is
// started over and so is the transport, which knew a position in the old one.
{
	log.length = notices.length = 0
	const stale = ctx
	setMarker()
	await assert.rejects(count(), /started over/)
	await until('the transport restarts', () => log.length >= 3)
	assert.deepEqual(log, ['stop', 'start', 'command second'])
	assert.equal(await count(), 0, 'synced from scratch')
	assert.ok(!markerSet())
	await until('reset notice', () => notices.some((n) => n.reset))
	await assert.rejects(
		stale.run(() => {}),
		/replaced/,
		'the old transport cannot write'
	)
	console.log('writer died while this tab leads ok')
}

// Commands: to the running transport and to every other tab, from any tab,
// and again to a transport that starts later. A throwing one is contained.
{
	log.length = heard.length = 0
	send({ t: 'sync-command', payload: 'mine' })
	assert.deepEqual(log, ['command mine'])
	await until('other tabs hear it', () => heard.some((m) => m.command?.payload === 'mine'))
	otherTab.postMessage({ command: { payload: 'theirs' } })
	await until('a standby reaches the leader', () => log.at(-1) === 'command theirs')
	send({ t: 'pause' })
	send({ t: 'resume' })
	await until('sync resumes', () => log.length >= 5)
	assert.deepEqual(log.slice(2), ['stop', 'start', 'command theirs'], 'survives a pause')
	send({ t: 'resume' })
	send({ t: 'pause' })
	await sleep(150)
	assert.equal(log.at(-1), 'stop', 'the last word is pause')
	send({ t: 'resume' })
	await until('resumed', () => log.at(-1) === 'command theirs')
	otherTab.postMessage({ ask: 'new-tab', schemaSql: '' })
	await until('a new tab learns it', () => {
		const a = heard.find((m) => (m as { to?: string }).to === 'new-tab')
		return a?.command?.payload === 'theirs'
	})
	send({ t: 'sync-command', payload: 'boom' })
	assert.match(errors().at(-1) ?? '', /bad payload/)
	console.log('sync commands ok')
}

// Unbound params are NULL, and the finished FTS mirror counts as a commit:
// a search subscribed before it existed has failed and must run again.
{
	const seen = await ctx.run((db) => {
		db.all('SELECT ?', ['secret'])
		return db.all('SELECT ?')
	})
	assert.deepEqual(seen, [[null]])
	notices.length = 0
	ctx.status({ state: 'live' })
	await until('a notice for the mirror', () => notices.some((n) => n.tables.includes('t')))
	console.log('fts mirror announced ok')
}

console.log('writer.test.ts: all assertions passed')
process.exit(0) // the lease and the channels stay open
