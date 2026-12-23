// Query registry: dependency index, dirty marking and per-query ship state.
// ReadService owns it and drives the tick.
//
// Data flow: writer commits -> CommitNotice {tables} on the commit channel
// -> mark dependent queries dirty -> scheduler tick (global <= maxUpdateHz)
// re-runs due queries -> hash result bytes -> only changed results are
// shipped, batched into ONE postMessage per tick.
//
// Zero-subscriber entries are never executed; they linger for gcTimeMs after
// the last unsubscribe, so a remount finds its dependencies indexed, then
// drop out entirely.

import type { FromReader, QueryKey } from '../protocol.ts'
import type { QuerySpec } from '../types.ts'

import { DEFAULT_GC_MS, hashString } from '../protocol.ts'

const encoder = new TextEncoder()

/**
 * One client of a read service: the worker's own page, or a remote client's
 * MessagePort. A client counts its own listeners, so per key it is either
 * subscribed or not.
 */
export type Channel = { post: (m: FromReader, transfer?: Transferable[]) => void }

export type RegistryEntry = {
	key: QueryKey
	spec: QuerySpec
	/** Tables this query reads. Empty set = unknown = depends on everything. */
	deps: Set<string>
	subscribers: Set<Channel>
	dirty: boolean
	lastRunAt: number
	/** Hash of the last shipped result; null when nothing counts as shipped. */
	lastHash: number | null
	version: number
	/** Set when the last subscriber leaves; entry is dropped once now > gcAt. */
	gcAt: number | null
	/** Delta mode: per-row content hashes from the last run, keyed by deltaKey. */
	rowHashes: Map<string, number> | null
	/** Delta mode: hash of the last key order. */
	orderHash: number
}

export type RunOutcome = {
	key: QueryKey
	version: number
	commitSeq: number
	/** UTF-8 result bytes; undefined when unchanged (not shipped). */
	bytes?: Uint8Array
}

export class QueryRegistry {
	private entries = new Map<QueryKey, RegistryEntry>()
	/** table -> keys reading it. Rebuilt incrementally on (un)subscribe. */
	private byTable = new Map<string, Set<QueryKey>>()
	/** Entries with unknown deps - dirtied by EVERY commit. */
	private unknownDeps = new Set<QueryKey>()

	/** A new entry has unknown deps (every commit dirties it) until setDeps. */
	subscribe(key: QueryKey, spec: QuerySpec, channel: Channel): RegistryEntry {
		let e = this.entries.get(key)
		if (e) {
			e.subscribers.add(channel)
			e.gcAt = null
			return e
		}
		e = {
			key,
			spec,
			deps: new Set(),
			subscribers: new Set([channel]),
			dirty: true, // ReadService.subscribe runs a tick right away
			lastRunAt: -Infinity, // minIntervalMs never delays the first run
			lastHash: null,
			version: 0,
			gcAt: null,
			rowHashes: spec.delta ? new Map() : null,
			orderHash: 0,
		}
		this.entries.set(key, e)
		this.unknownDeps.add(key)
		return e
	}

	/** Index an entry by the tables it reads. Empty = still unknown. */
	setDeps(e: RegistryEntry, deps: Set<string>): void {
		// The entry may have been dropped while its deps were extracted.
		if (deps.size === 0 || this.entries.get(e.key) !== e) return
		e.deps = deps
		this.unknownDeps.delete(e.key)
		for (const t of deps) {
			let s = this.byTable.get(t)
			if (!s) this.byTable.set(t, (s = new Set()))
			s.add(e.key)
		}
	}

	unsubscribe(key: QueryKey, channel: Channel, now: number): void {
		const e = this.entries.get(key)
		if (!e?.subscribers.delete(channel)) return
		if (e.subscribers.size === 0) e.gcAt = now + (e.spec.gcTimeMs ?? DEFAULT_GC_MS)
	}

	/** A client is gone: unsubscribe everything it had. */
	dropChannel(channel: Channel, now: number): void {
		for (const key of this.entries.keys()) this.unsubscribe(key, channel, now)
	}

	get(key: QueryKey): RegistryEntry | undefined {
		return this.entries.get(key)
	}

	/** Mark queries dirty for a commit touching `tables`. Returns dirtied count. */
	markDirty(tables: string[]): number {
		let n = 0
		for (const t of tables) {
			const keys = this.byTable.get(t)
			if (!keys) continue
			for (const k of keys) {
				const e = this.entries.get(k)
				if (e && !e.dirty) {
					e.dirty = true
					n++
				}
			}
		}
		for (const k of this.unknownDeps) {
			const e = this.entries.get(k)
			if (e && !e.dirty) {
				e.dirty = true
				n++
			}
		}
		return n
	}

	markAllDirty(): void {
		for (const e of this.entries.values()) e.dirty = true
	}

	/**
	 * Forget what was shipped, so the next run delivers a full result even
	 * when its content matches the last one.
	 */
	resetShipState(e: RegistryEntry): void {
		e.lastHash = null
		if (e.rowHashes) {
			e.rowHashes = new Map()
			e.orderHash = 0
		}
	}

	/**
	 * Dirty entries with subscribers whose per-query interval has elapsed.
	 * 'visible' priority lane first, so heavy background aggregates can
	 * never delay on-screen results within a tick.
	 */
	due(now: number): RegistryEntry[] {
		// Two-bucket partition instead of collect-then-sort: the lane is a
		// binary flag, so a comparison sort is strictly more work than
		// appending to one of two lists.
		const visible: RegistryEntry[] = []
		let background: RegistryEntry[] | null = null
		for (const e of this.entries.values()) {
			if (!e.dirty || e.subscribers.size === 0) continue
			if (now - e.lastRunAt < (e.spec.minIntervalMs ?? 0)) continue
			if (e.spec.priority === 'background') (background ??= []).push(e)
			else visible.push(e)
		}
		if (background) visible.push(...background)
		return visible
	}

	/** Ms until the next dirty entry is due (0 = now), null when none is dirty. */
	nextDueIn(now: number): number | null {
		let next: number | null = null
		for (const e of this.entries.values()) {
			if (!e.dirty || e.subscribers.size === 0) continue
			const wait = Math.max(0, (e.spec.minIntervalMs ?? 0) - (now - e.lastRunAt))
			if (next === null || wait < next) next = wait
		}
		return next
	}

	/** Drop zero-subscriber entries past their gc deadline. */
	gc(now: number): void {
		for (const e of this.entries.values()) {
			if (e.gcAt !== null && now > e.gcAt) {
				this.entries.delete(e.key)
				this.unknownDeps.delete(e.key)
				for (const t of e.deps) this.byTable.get(t)?.delete(e.key)
			}
		}
	}

	/**
	 * Record a run. The caller cleared `dirty` before reading, so a commit
	 * that landed since has set it again and it must stay set. The hash was computed by the engine over the result
	 * bytes IN the wasm heap (execJsonHashed), and `json` is null exactly
	 * when that hash matched the previous run - the unchanged path costs no
	 * copy, no string, no allocation at all.
	 */
	recordRun(
		e: RegistryEntry,
		hash: number,
		json: Uint8Array | null,
		commitSeq: number,
		now: number
	): RunOutcome {
		e.lastRunAt = now
		if (hash === e.lastHash) {
			return { key: e.key, version: e.version, commitSeq }
		}
		if (json === null) {
			// The engine suppressed the copy against the hash captured at run
			// time, but lastHash has moved since - a subscribe() reset raced
			// this tick. Re-run against the fresh state instead of shipping
			// nothing (the resubscriber needs a full result).
			e.dirty = true
			return { key: e.key, version: e.version, commitSeq }
		}
		e.lastHash = hash
		e.version++
		return {
			key: e.key,
			version: e.version,
			commitSeq,
			bytes: json,
		}
	}

	/**
	 * Delta-mode run: diff per-row hashes against the previous run and build
	 * a compact patch document `{"k":[keys in order],"c":{key:row,...}}`.
	 * The main thread reconstructs rows as k.map(cache) and prunes cache
	 * keys absent from k. Ships nothing when rows AND order are unchanged.
	 * The payload is assembled by string concatenation - row JSON is never
	 * parsed on the worker.
	 */
	recordDeltaRun(
		e: RegistryEntry,
		rows: Array<[string, number, string | null]>,
		prevAtRun: Map<string, number> | null,
		commitSeq: number,
		now: number
	): RunOutcome & { delta?: boolean } {
		e.lastRunAt = now
		if ((e.rowHashes ?? null) !== prevAtRun) {
			// A subscribe() reset replaced the hash map between the query run
			// and this record - the rows' null texts were decided against the
			// OLD map, so a patch built now would be incoherent (missing texts
			// for rows the resubscriber needs). Re-run against the fresh state.
			e.dirty = true
			return { key: e.key, version: e.version, commitSeq }
		}
		const prev = prevAtRun ?? new Map<string, number>()
		const next = new Map<string, number>()
		const changed: string[] = []
		let orderAcc = 5381
		// Row hashes come from the engine (hashed over the wasm heap bytes);
		// `text` is non-null exactly for the rows whose hash differs from
		// `prev` - the engine was handed prev.get as its prevHashOf, so the
		// two views of "changed" can never disagree.
		for (const [key, h, text] of rows) {
			next.set(key, h)
			orderAcc = ((orderAcc << 5) + orderAcc) ^ hashString(key)
			if (prev.get(key) !== h) changed.push(`${JSON.stringify(key)}:${text!}`)
		}
		orderAcc = orderAcc >>> 0
		const orderChanged = orderAcc !== e.orderHash
		e.rowHashes = next
		// Nothing shipped only when content, order AND row count all held:
		// a pure removal leaves every surviving row's hash intact, so the
		// size comparison is what catches it.
		if (changed.length === 0 && !orderChanged && prev.size === next.size && e.version > 0) {
			return { key: e.key, version: e.version, commitSeq }
		}
		const sameOrder = !orderChanged && prev.size === next.size
		e.orderHash = orderAcc
		e.version++
		// Unchanged key order (the common case for in-place row updates): ship
		// "k":null and let the client reuse its cached order - the key list
		// otherwise dominates the payload for large lists.
		const keysJson = sameOrder && e.version > 1 ? 'null' : JSON.stringify(rows.map(([k]) => k))
		const payload = `{"k":${keysJson},"c":{${changed.join(',')}}}`
		return {
			key: e.key,
			version: e.version,
			commitSeq,
			bytes: encoder.encode(payload),
			delta: true,
		}
	}
}
