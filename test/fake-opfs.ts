// In-memory OPFS and Web Locks, enough to run the real worker modules in
// node. Import it before them.

export type FakeFile = { bytes: Uint8Array; size: number }
export const files = new Map<string, FakeFile>()

function syncHandle(f: FakeFile) {
	return {
		read(dst: Uint8Array, { at }: { at: number }): number {
			const n = Math.max(0, Math.min(dst.length, f.size - at))
			dst.set(f.bytes.subarray(at, at + n))
			return n
		},
		write(src: Uint8Array, { at }: { at: number }): number {
			const end = at + src.length
			if (end > f.bytes.length) {
				const grown = new Uint8Array(end * 2)
				grown.set(f.bytes)
				f.bytes = grown
			}
			f.bytes.set(src, at)
			f.size = Math.max(f.size, end)
			return src.length
		},
		truncate(n: number): void {
			f.size = n
		},
		getSize: () => f.size,
		flush() {},
		close() {},
	}
}

const root = {
	async getFileHandle(name: string, opts?: { create?: boolean }) {
		let f = files.get(name)
		if (!f) {
			if (!opts?.create) throw new Error(`NotFoundError: ${name}`)
			files.set(name, (f = { bytes: new Uint8Array(0), size: 0 }))
		}
		const file = f
		return { createSyncAccessHandle: async () => syncHandle(file) }
	},
	async removeEntry(name: string) {
		if (!files.delete(name)) throw new Error(`NotFoundError: ${name}`)
	},
	async *keys() {
		yield* files.keys()
	},
}

type Lock = { name: string; mode: string; granted: () => void }
const held = new Set<Lock>()
const queue: Lock[] = []

function grant(): void {
	const waiting = new Set<string>()
	for (const l of queue.slice()) {
		const holders = [...held].filter((h) => h.name === l.name)
		const free =
			!holders.length || (l.mode === 'shared' && holders.every((h) => h.mode === 'shared'))
		if (!free || waiting.has(l.name)) {
			waiting.add(l.name)
			continue
		}
		queue.splice(queue.indexOf(l), 1)
		held.add(l)
		l.granted()
	}
}

type Opts = { mode?: string; ifAvailable?: boolean }
type Callback = (lock: object | null) => unknown
const locks = {
	async request(name: string, a: Opts | Callback, b?: Callback): Promise<unknown> {
		const fn = b ?? (a as Callback)
		const { mode = 'exclusive', ifAvailable } = b ? (a as Opts) : {}
		if (ifAvailable && [...held].some((h) => h.name === name)) return fn(null)
		const lock: Lock = { name, mode, granted: () => {} }
		await new Promise<void>((resolve) => {
			lock.granted = resolve
			queue.push(lock)
			grant()
		})
		try {
			return await fn({ name })
		} finally {
			held.delete(lock)
			grant()
		}
	},
	async query() {
		return { held: [...held].map(({ name, mode }) => ({ name, mode })) }
	},
}

Object.defineProperty(globalThis, 'navigator', {
	configurable: true,
	value: { storage: { getDirectory: async () => root }, locks },
})
