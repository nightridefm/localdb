#!/usr/bin/env node
// Headless end-to-end smoke runner. It starts the static harness server,
// and for each connection tier loads /smoke/?mode=<tier> in headless
// Chrome (fresh profile = fresh OPFS). The pages sync through an
// in-process fake transport (smoke/fake-transport.ts) whose upstream the
// driver feeds via window.__upstream. It asserts the reactive lifecycle
// recorded in window.__events:
//   - the forced tier actually boots ('mode' event) and sync reaches live
//   - initial hydration lands (count=50, top5 has 5 rows) and the
//     one-shot loader path answers
//   - an upstream insert flows through to a new count delivery
//   - an upstream update reorders top5 (reactive re-run + delta of content)
//   - broken SQL delivers an error result (not an eternal spinner)
//   - pauseSync stops deliveries; resumeSync catches up
//   - the constant query is delivered exactly once (hash dedupe)
//
// Then a SECOND page per tier (smoke/attach.html) covers cross-database
// ATTACH: a project db joined to a tenant db, asserting that a commit on
// the ATTACHED file refreshes a live query - and that 'single' mode fails
// those queries closed while leaving single-db queries working.
//
// 'multi' and 'baton' also run a multi-tab scenario (runTabs): only the
// leader's writer loads SQLite, failover, tabs booting at once, and a leader
// that never answers. Every tier runs two schema versions side by side
// (runVersions), recovers from a writer that died mid-commit (runCrash), and
// serves iframes from the top page's pool (runPanes).
//
// Usage: node harness/run-smoke.mjs [multi baton single]   (default: all)
// Env:   CHROME_BIN (browser binary), SMOKE_PORT, SMOKE_CDP_PORT
//
// `pnpm smoke` builds the bundles first (node smoke/build.js).

import { execFileSync, spawn } from 'node:child_process'
import { existsSync, mkdtempSync, rmSync } from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const PORT = Number(process.env.SMOKE_PORT || 8077)
const CDP = Number(process.env.SMOKE_CDP_PORT || 9223)
const MODES = process.argv.slice(2).length ? process.argv.slice(2) : ['multi', 'baton', 'single']
const BOOT_TIMEOUT_MS = 90_000 // cold wasm fetch/compile on CI runners
const STEP_TIMEOUT_MS = 15_000

if (!existsSync(path.join(ROOT, 'smoke/dist/main.js'))) {
	console.error('run-smoke: smoke/dist is missing - run `node smoke/build.js` first')
	process.exit(2)
}

function chromeBin() {
	if (process.env.CHROME_BIN) return process.env.CHROME_BIN
	for (const c of ['google-chrome', 'google-chrome-stable', 'chromium', 'chromium-browser']) {
		try {
			execFileSync('sh', ['-c', `command -v ${c}`], { stdio: 'pipe' })
			return c
		} catch {
			// try the next candidate
		}
	}
	console.error('run-smoke: no Chrome/Chromium binary found (set CHROME_BIN)')
	process.exit(2)
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

async function waitFor(fn, what, timeoutMs) {
	const deadline = Date.now() + timeoutMs
	for (;;) {
		const v = await fn()
		if (v) return v
		if (Date.now() > deadline) throw new Error(`timeout waiting for ${what}`)
		await sleep(250)
	}
}

async function httpOk(url, opts) {
	try {
		const res = await fetch(url, opts)
		return res.ok ? res : null
	} catch {
		return null
	}
}

/** Minimal CDP client over the /json HTTP endpoints + one page WebSocket. */
async function openPage(url) {
	const res = await waitFor(
		() => httpOk(`http://127.0.0.1:${CDP}/json/new`, { method: 'PUT' }),
		'CDP target creation',
		15_000
	)
	const target = await res.json()
	const ws = new WebSocket(target.webSocketDebuggerUrl)
	await new Promise((resolve, reject) => {
		ws.onopen = resolve
		ws.onerror = () => reject(new Error('CDP websocket failed'))
	})
	let id = 0
	const pending = new Map()
	ws.onmessage = (e) => {
		const m = JSON.parse(e.data)
		if (m.id && pending.has(m.id)) {
			pending.get(m.id)(m)
			pending.delete(m.id)
		}
	}
	const send = (method, params) =>
		new Promise((resolve) => {
			const mid = ++id
			pending.set(mid, resolve)
			ws.send(JSON.stringify({ id: mid, method, params }))
		})
	// /json/new?url= no longer navigates on current Chrome - do it via CDP.
	await send('Page.navigate', { url })
	const evaluate = async (expression) => {
		const m = await send('Runtime.evaluate', { expression, returnByValue: true })
		return m.result?.result?.value
	}
	const close = async () => {
		ws.close()
		await httpOk(`http://127.0.0.1:${CDP}/json/close/${target.id}`)
	}
	return { evaluate, close }
}

async function runMode(mode, page) {
	const state = async () => {
		const raw = await page.evaluate(
			'JSON.stringify({err: window.__error, events: window.__events || []})'
		)
		const v = JSON.parse(raw || '{"err":null,"events":[]}')
		if (v.err) throw new Error(`page reported __error: ${v.err}`)
		const bad = v.events.find((e) => e[0] === 'oneshot-error')
		if (bad) throw new Error(`one-shot query failed: ${bad[1]}`)
		return v.events
	}
	const eventually = (pred, what, timeoutMs = STEP_TIMEOUT_MS) =>
		waitFor(async () => pred(await state()), what, timeoutMs)

	await eventually(
		(ev) => ev.some((e) => e[0] === 'mode' && e[1] === mode),
		`connMode '${mode}' to boot`,
		BOOT_TIMEOUT_MS
	)
	await eventually(
		(ev) => ev.some((e) => e[0] === 'status' && e[1] === 'live'),
		'sync to reach live',
		BOOT_TIMEOUT_MS
	)
	await eventually(
		(ev) =>
			ev.some((e) => e[0] === 'count' && e[2] === 50) &&
			ev.some((e) => e[0] === 'top5' && e[2] === 5),
		'initial hydration (count=50, top5 len 5)'
	)
	await eventually(
		(ev) => ev.some((e) => e[0] === 'oneshot' && e[1] === 50),
		'one-shot loader query'
	)

	// Live insert -> the count subscription must re-deliver.
	await page.evaluate(`window.__upstream('insert')`)
	await eventually(
		(ev) => ev.some((e) => e[0] === 'count' && e[2] === 51),
		'count=51 after live insert'
	)

	// Live update jumps a row by +1000 plays -> new top5 head.
	await page.evaluate(`window.__upstream('update')`)
	await eventually(
		(ev) => ev.some((e) => e[0] === 'top5' && e[3] !== null && e[3] >= 1000),
		'top5 reorder after live update'
	)

	// Broken SQL surfaces as an error result on the subscription.
	await eventually(
		(ev) => ev.some((e) => e[0] === 'badquery' && e[1] === 'error'),
		'error delivery for broken SQL'
	)

	// Manual pause: the transport stops (no delivery for a new upstream
	// row), and resume catches up from the position it stored.
	await page.evaluate('window.__db.pauseSync()')
	await eventually((ev) => ev.some((e) => e[0] === 'status' && e[1] === 'paused'), 'paused status')
	await page.evaluate(`window.__upstream('insert')`)
	await sleep(2000)
	if ((await state()).some((e) => e[0] === 'count' && e[2] === 52)) {
		throw new Error('count updated while sync was paused')
	}
	await page.evaluate('window.__db.resumeSync()')
	await eventually((ev) => ev.some((e) => e[0] === 'count' && e[2] === 52), 'count=52 after resume')

	// Hash dedupe: the constant query was dirtied by every commit above but
	// its content never changed - exactly ONE delivery is allowed.
	const consts = (await state()).filter((e) => e[0] === 'const')
	if (consts.length !== 1) {
		throw new Error(`constant query delivered ${consts.length} times (want exactly 1)`)
	}
}

/**
 * Cross-database ATTACH (smoke/attach.html). project.db attaches
 * tenant.db; the upstream's two tables are split one per file.
 */
async function runAttach(mode, page) {
	const state = async () => {
		const raw = await page.evaluate(
			'JSON.stringify({err: window.__error, events: window.__events || []})'
		)
		const v = JSON.parse(raw || '{"err":null,"events":[]}')
		if (v.err) throw new Error(`page reported __error: ${v.err}`)
		return v.events
	}
	const eventually = (pred, what, timeoutMs = STEP_TIMEOUT_MS) =>
		waitFor(async () => pred(await state()), what, timeoutMs)
	const last = (ev, k) => [...ev].reverse().find((e) => e[0] === k)

	await eventually(
		(ev) => ev.some((e) => e[0] === 'mode' && e[1] === mode),
		`connMode '${mode}' to boot`,
		BOOT_TIMEOUT_MS
	)
	await eventually(
		(ev) => ev.some((e) => e[0] === 'tenant-status' && e[1] === 'live'),
		'tenant db sync to reach live',
		BOOT_TIMEOUT_MS
	)
	await eventually(
		(ev) => ev.some((e) => e[0] === 'project-status' && e[1] === 'live'),
		'project db sync to reach live',
		BOOT_TIMEOUT_MS
	)

	// Both tiers, attached or not: the project db's OWN queries and the
	// tenant db's own readers must be completely unaffected. This is the
	// regression guard - attaching must not disturb the ordinary path.
	await eventually((ev) => last(ev, 'tenant-own')?.[2] === 50, 'tenant db serves its own readers')
	await eventually((ev) => last(ev, 'local') !== undefined, 'project db serves its own queries')

	if (mode === 'single') {
		// SAHPool access handles are exclusive per file, so there is no way to
		// open the second db. The requirement is that this fails CLOSED with
		// the reason, rather than surfacing as "no such table".
		const crossFailed = (ev, key) => {
			const e = last(ev, key)
			return e && typeof e[3] === 'string' && e[3].includes("'single' connection mode")
		}
		await eventually((ev) => crossFailed(ev, 'xjoin'), 'cross-db join rejected in single mode')
		await eventually(
			(ev) => crossFailed(ev, 'tenant-only'),
			'attached-only query rejected in single mode'
		)
		await eventually(
			(ev) => ev.some((e) => e[0] === 'oneshot-error' && String(e[1]).includes('single')),
			'cross-db one-shot rejected in single mode'
		)
		return
	}

	// Hydration reaches the query THROUGH the attach.
	await eventually((ev) => last(ev, 'tenant-only')?.[2] === 50, 'attached table hydrated (50 rows)')
	await eventually((ev) => last(ev, 'oneshot')?.[1] === 50, 'cross-db one-shot loader query')

	// THE assertion: a commit on the ATTACHED db, on its own commit channel,
	// must re-run a query that reads only attached tables. Nothing on this
	// db's own channel can refresh it.
	await page.evaluate(`window.__upstream('insert')`)
	await eventually(
		(ev) => last(ev, 'tenant-only')?.[2] === 51,
		'attached-db commit refreshes a live query'
	)

	// Cross-FILE transactions: 5 pairs, one upload row + one link row each.
	for (let i = 0; i < 5; i++) await page.evaluate(`window.__upstream('pair')`)
	await eventually((ev) => last(ev, 'xjoin')?.[2] === 5, 'cross-db join sees all 5 paired rows')
	await eventually((ev) => last(ev, 'local')?.[2] === 5, 'project-only query sees all 5 links')

	// Cross-file joins are not transactional (two writers, nothing
	// coordinates them), so the orphan probe may legitimately observe an
	// intermediate state. What it must NOT do is stay there.
	await eventually(
		(ev) => last(ev, 'orphans')?.[2] === 0,
		'cross-file join converges (no lasting orphans)'
	)
}

/** Opens smoke/index.html tabs that share databases, by tab name. */
function tabOpener(mode) {
	const base = `http://127.0.0.1:${PORT}/smoke/?mode=${mode}`
	const pages = new Set()
	const open = async (name, db, v = 1) => {
		const page = await openPage(`${base}&tab=${name}&db=${db}-${mode}.db&v=${v}`)
		const events = async () =>
			JSON.parse((await page.evaluate('JSON.stringify(window.__events || [])')) || '[]')
		const tab = {
			name,
			evaluate: page.evaluate,
			// Page.evaluate returns plain values, so async results go via window.
			resolve: async (expression) => {
				await page.evaluate(
					`window.__r = undefined; void (async () => { window.__r = { v: await (${expression}) } })()`
				)
				await waitFor(() => page.evaluate('!!window.__r'), expression, STEP_TIMEOUT_MS)
				return page.evaluate('window.__r.v')
			},
			has: async (k, ...rest) =>
				(await events()).some(
					(e) => e[0] === k && rest.every((r, i) => e[e.length - rest.length + i] === r)
				),
			sees: (what, ...ev) => waitFor(() => tab.has(...ev), `tab ${name}: ${what}`, STEP_TIMEOUT_MS),
			close: async () => {
				pages.delete(tab)
				await page.close()
			},
		}
		pages.add(tab)
		return tab
	}
	const closeAll = async () => {
		for (const p of pages) await p.close()
	}
	return { open, closeAll }
}

/**
 * Several tabs on one database (smoke/index.html, one page per tab). Only
 * the leader's writer may load SQLite; a standby loads it when it takes
 * over, or when the leader does not confirm its schema.
 */
async function runTabs(mode) {
	const { open, closeAll } = tabOpener(mode)
	const noWasm = async (tab, when) => {
		if (await tab.has('writer-wasm')) throw new Error(`tab ${tab.name} loaded SQLite ${when}`)
	}
	const ready = async (tab, count) => {
		await tab.sees(`connMode '${mode}'`, 'mode', mode)
		await tab.sees('sync live', 'status', 'live')
		await tab.sees(`count=${count}`, 'count', count)
	}
	try {
		const a = await open('a', 'tabs')
		await ready(a, 50)
		await a.sees('leader loads SQLite', 'writer-wasm')
		const b = await open('b', 'tabs')
		await ready(b, 50)
		const c = await open('c', 'tabs')
		await ready(c, 50)
		await a.evaluate(`window.__upstream('insert')`)
		await b.sees('commit from the leader', 'count', 51)
		await c.sees('commit from the leader', 'count', 51)
		await sleep(3500) // past the standby's own-open timeout
		await noWasm(b, 'as a standby')
		await noWasm(c, 'as a standby')

		// Failover: the lock queue is fair, so b takes over and c stays idle.
		await a.close()
		await b.sees('loads SQLite on failover', 'writer-wasm')
		await b.evaluate(`window.__upstream('insert')`)
		await b.sees('syncs after failover', 'count', 52)
		await c.sees('commit from the new leader', 'count', 52)
		await noWasm(c, 'though b took over')

		for (const t of [b, c]) await t.close()

		// Panes of one window boot at once: still a single SQLite writer.
		const panes = await Promise.all(['p1', 'p2', 'p3', 'p4'].map((n) => open(n, 'panes')))
		for (const p of panes) await ready(p, 50)
		await sleep(3500)
		const loaded = []
		for (const p of panes) if (await p.has('writer-wasm')) loaded.push(p.name)
		if (loaded.length !== 1) throw new Error(`concurrent boot: SQLite in [${loaded}], want one`)

		// A lock holder that never answers: the tab opens by itself.
		await panes[0].evaluate(
			`void navigator.locks.request('ldb:writer:mute-${mode}.db@v1', () => new Promise(() => {}))`
		)
		const m = await open('m', 'mute')
		await m.sees('boots without an answer', 'mode', mode)
		await m.sees('serves reads', 'count', 0)
	} finally {
		await closeAll()
	}
}

/**
 * A writer that died mid-commit leaves its marker set. Whoever writes next
 * starts the file over: a tab that was open all along (its readers cached
 * pages of the old file) and a tab opened later. A new tab's upstream has
 * the 50 seed rows only, so 51 is the old file and 50 a fresh sync.
 */
async function runCrash(mode) {
	const { open, closeAll } = tabOpener(mode)
	const die = async (tab) => {
		await tab.resolve(`(async () => {
			const dir = await navigator.storage.getDirectory()
			const f = await dir.getFileHandle('crash-${mode}.db@v1-dirty')
			const w = await f.createWritable()
			await w.write(new Uint8Array([1]))
			await w.close()
			return 1
		})()`)
		await tab.close()
	}
	const count = (tab) =>
		tab.resolve(`window.__db.query('SELECT count(*) AS n FROM upload').then((r) => r[0].n)`)
	try {
		const a = await open('a', 'crash')
		await a.sees('count=50', 'count', 50)
		await a.evaluate(`window.__upstream('insert')`)
		await a.sees('count=51', 'count', 51)
		let last = a
		if (mode !== 'single') {
			last = await open('b', 'crash')
			await last.sees('the old file', 'count', 51)
			await die(a)
			await last.sees('a fresh sync in the surviving tab', 'count', 50)
			await last.evaluate(`window.__upstream('insert')`)
			await waitFor(async () => (await count(last)) === 51, 'sync goes on', STEP_TIMEOUT_MS)
		}
		await die(last)
		const c = await open('c', 'crash')
		await c.sees('sync live', 'status', 'live')
		if ((await count(c)) !== 50) throw new Error('a new tab kept the broken file')
		// No marker: the same file is kept.
		await c.evaluate(`window.__upstream('insert')`)
		await c.sees('count=51', 'count', 51)
		await c.close()
		const d = await open('d', 'crash')
		await d.sees('sync live', 'status', 'live')
		if ((await count(d)) !== 51) throw new Error('a sound file was started over')
	} finally {
		await closeAll()
	}
}

/**
 * Two app versions side by side (a deploy): each has its own file, so
 * neither sees the other, and a file goes once no tab uses its version.
 */
async function runVersions(mode) {
	const { open, closeAll } = tabOpener(mode)
	const base = `ver-${mode}.db`
	const listFiles = `(async () => {
		const names = new Set()
		for await (const n of (await navigator.storage.getDirectory()).keys())
			if (n.includes('${base}')) names.add(n.replace('.ldb-', '').replace('-dirty', ''))
		return [...names].sort().join()
	})()`
	const files = (tab, want) =>
		waitFor(async () => (await tab.resolve(listFiles)) === want, `files: ${want}`, STEP_TIMEOUT_MS)
	const count = (tab) =>
		tab.resolve(`window.__db.query('SELECT count(*) AS n FROM upload').then((r) => r[0].n)`)
	try {
		const old = await open('old', 'ver')
		await old.sees('count=50', 'count', 50)
		// The unversioned file localdb used before versions had their own.
		await old.resolve(
			`navigator.storage.getDirectory().then((d) => d.getFileHandle('${base}', { create: true })).then(() => 1)`
		)
		const next = await open('next', 'ver', 2)
		await next.sees('syncs its own file', 'count', 50)
		await files(next, `${base}@v1,${base}@v2`)
		if ((await count(old)) !== 50) throw new Error('the old version lost its rows')
		await old.evaluate(`window.__upstream('insert')`)
		await old.sees('old version keeps syncing', 'count', 51)
		await next.sees('new version keeps syncing', 'count', 51)
		// 0 is right until the first sync lands, never after it.
		const counts = JSON.parse(
			await old.evaluate(
				`JSON.stringify(window.__events.filter((e) => e[0] === 'count').map((e) => e[2]))`
			)
		)
		if (counts.includes(0, counts.indexOf(50))) {
			throw new Error('the old version saw an emptied table')
		}

		// The old tab goes first, then the next leader deletes its file.
		await old.close()
		await next.close()
		const after = await open('after', 'ver', 2)
		await after.sees('reuses its file', 'count', 51)
		await files(after, `${base}@v2`)
	} finally {
		await closeAll()
	}
}

/**
 * Panes: same-origin iframes whose LocalDbs run on the top page's pool. The
 * panes must start no worker, and see what the page sees through commits, a
 * reader crash and another pane closing.
 */
async function runPanes(mode) {
	const { open, closeAll } = tabOpener(mode)
	const addPane = (name, v = 1) => `(() => {
		if (!location.host || !document.body) return false
		const f = document.createElement('iframe')
		f.id = '${name}'
		f.src = '/smoke/?mode=${mode}&tab=${name}&db=frames-${mode}.db&v=${v}'
		document.body.append(f)
		return true
	})()`
	const frame = (name) => `document.getElementById('${name}').contentWindow`
	try {
		const top = await open('top', 'frames')
		const events = async (name) =>
			JSON.parse((await top.evaluate(`JSON.stringify(${frame(name)}.__events || [])`)) || '[]')
		const paneSees = (name, what, k, ...rest) =>
			waitFor(
				async () =>
					(await events(name)).some(
						(e) => e[0] === k && rest.every((r, i) => e[e.length - rest.length + i] === r)
					),
				`pane ${name}: ${what}`,
				STEP_TIMEOUT_MS
			)
		// Added as soon as the page has a body (navigation resolves before it
		// does), so usually before its database, as a restored window would.
		const add = (name, v) =>
			waitFor(() => top.evaluate(addPane(name, v)), `pane ${name} added`, STEP_TIMEOUT_MS)
		for (const name of ['x', 'y']) await add(name)
		for (const name of ['x', 'y']) {
			await paneSees(name, 'the host mode', 'mode', mode)
			await paneSees(name, 'sync live', 'status', 'live')
			await paneSees(name, 'hydration', 'count', 50)
			await paneSees(name, 'one-shot', 'oneshot', 50)
			await paneSees(name, 'a query error', 'badquery', 'error')
		}
		await top.evaluate(`window.__upstream('insert')`)
		await top.sees('commit', 'count', 51)
		for (const name of ['x', 'y']) await paneSees(name, 'commit', 'count', 51)

		if (mode !== 'single') {
			await top.evaluate(`window.__readers[0].onerror({ message: 'smoke crash' })`)
			await top.evaluate(`window.__upstream('insert')`)
			for (const name of ['x', 'y']) await paneSees(name, 'commit after a respawn', 'count', 52)
			const respawned = await top.evaluate('window.__readers.length')
			if (respawned !== 4) throw new Error(`${respawned} readers spawned, want 2 + 2`)
		}

		await top.evaluate(`document.getElementById('x').remove()`)
		await top.evaluate(`window.__upstream('insert')`)
		const last = mode === 'single' ? 52 : 53
		await top.sees('commit after a pane closed', 'count', last)
		await paneSees('y', 'commit after a pane closed', 'count', last)
		const clients = `navigator.locks.query().then((q) =>
			q.held.filter((l) => l.name.startsWith('ldb:client:frames-${mode}.db')).length)`
		if ((await top.resolve(clients)) !== 1) throw new Error('the closed pane still holds its lock')
		const spawned = await top.evaluate(`${frame('y')}.__readers.length`)
		const wasm = (await events('y')).some((e) => e[0] === 'writer-wasm')
		if (spawned || wasm) throw new Error('a pane started workers')

		// A pane from another deploy is refused, not served the wrong file.
		await add('z', 2)
		await paneSees('z', 'refusal', 'status', 'unsupported')
	} finally {
		await closeAll()
	}
}

const bin = chromeBin()
let server = null
let chrome = null
let profile = null
let failed = false

const cleanup = () => {
	chrome?.kill('SIGKILL')
	server?.kill('SIGKILL')
	// Best-effort: chrome can still be flushing profile files as it dies,
	// and a leftover temp dir must never flip the run's exit code.
	try {
		if (profile) rmSync(profile, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 })
	} catch {
		// leave the temp profile behind
	}
}
process.on('exit', cleanup)
process.on('SIGINT', () => process.exit(130))

try {
	profile = mkdtempSync(path.join(os.tmpdir(), 'ldb-smoke-'))
	chrome = spawn(
		bin,
		[
			'--headless=new',
			'--disable-gpu',
			'--no-sandbox',
			'--no-first-run',
			'--disable-dev-shm-usage',
			`--user-data-dir=${profile}`,
			`--remote-debugging-port=${CDP}`,
			'about:blank',
		],
		{ stdio: 'ignore' }
	)
	await waitFor(() => httpOk(`http://127.0.0.1:${CDP}/json/version`), 'Chrome CDP endpoint', 30_000)

	server = spawn(process.execPath, [path.join(ROOT, 'harness/server.js')], {
		env: { ...process.env, PORT: String(PORT) },
		stdio: 'ignore',
	})
	await waitFor(() => httpOk(`http://127.0.0.1:${PORT}/smoke/index.html`), 'harness server', 15_000)

	// Every page starts fresh workers, so the fake upstream restarts from its
	// 50-row seed: every tier (and every scenario) asserts identical data.
	const SCENARIOS = [
		{ name: '', path: 'smoke/', run: runMode },
		{ name: 'attach', path: 'smoke/attach.html', run: runAttach },
	]
	for (const mode of MODES) {
		for (const sc of SCENARIOS) {
			const label = sc.name ? `${mode}/${sc.name}` : mode
			const page = await openPage(`http://127.0.0.1:${PORT}/${sc.path}?mode=${mode}`)
			const t0 = Date.now()
			try {
				await sc.run(mode, page)
				console.log(`SMOKE PASS [${label}] (${((Date.now() - t0) / 1000).toFixed(1)}s)`)
			} catch (err) {
				failed = true
				console.error(`SMOKE FAIL [${label}]: ${err.message}`)
				try {
					const tail = await page.evaluate('JSON.stringify((window.__events||[]).slice(-15))')
					console.error(`  events tail: ${tail}`)
				} catch {
					// page already dead
				}
			}
			await page.close()
			await sleep(200)
		}
		const MULTI_TAB = [
			// 'single' holds the file exclusively: no second tab on one version.
			...(mode === 'single' ? [] : [{ name: 'tabs', run: runTabs }]),
			{ name: 'versions', run: runVersions },
			{ name: 'crash', run: runCrash },
			{ name: 'panes', run: runPanes },
		]
		for (const sc of MULTI_TAB) {
			const t0 = Date.now()
			try {
				await sc.run(mode)
				console.log(`SMOKE PASS [${mode}/${sc.name}] (${((Date.now() - t0) / 1000).toFixed(1)}s)`)
			} catch (err) {
				failed = true
				console.error(`SMOKE FAIL [${mode}/${sc.name}]: ${err.message}`)
			}
		}
	}
} finally {
	cleanup()
}

process.exit(failed ? 1 : 0)
