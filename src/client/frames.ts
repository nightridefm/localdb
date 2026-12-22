// Connects the LocalDbs of same-origin frames to their top-level document's
// (see RemoteSource in LocalDb.ts), over window.postMessage.
//
// The frame's side usually runs first (a pane mounts while the window is
// still creating its database), so it asks until the window answers and
// only then transfers its port.

import type { LocalDb } from './LocalDb.ts'

const RETRY_MS = 100
/** Say why nothing loads, if the window never answers. */
const WARN_AFTER_MS = 5000

type FrameMessage = { ldbFrame: 'ask' | 'serving' | 'connect'; dbName: string }

const isFrameMessage = (e: MessageEvent, dbName: string): boolean =>
	e.origin === location.origin &&
	(e.data as FrameMessage | null)?.ldbFrame !== undefined &&
	(e.data as FrameMessage).dbName === dbName

/**
 * In the top-level document: let same-origin frames, however deeply nested,
 * run on `db` by its dbName. Call the returned function when `db` is
 * destroyed or replaced.
 */
export function serveFrames(db: LocalDb): () => void {
	const { dbName } = db.config
	const onMessage = (e: MessageEvent) => {
		if (!isFrameMessage(e, dbName)) return
		const { ldbFrame } = e.data as FrameMessage
		if (ldbFrame === 'connect') db.accept(e.ports[0]!)
		else if (ldbFrame === 'ask') {
			const reply: FrameMessage = { ldbFrame: 'serving', dbName }
			e.source!.postMessage(reply, { targetOrigin: location.origin })
		}
	}
	window.addEventListener('message', onMessage)
	return () => window.removeEventListener('message', onMessage)
}

/**
 * In a frame: the port for `new LocalDb(config, { remote })`, connected to
 * the database the top-level document serves under `dbName`. null in a
 * top-level document, which has to start its own workers.
 */
export function framePort(dbName: string): MessagePort | null {
	const top = window.top
	if (!top || top === window) return null
	const { port1, port2 } = new MessageChannel()
	const send = (ldbFrame: FrameMessage['ldbFrame'], transfer?: Transferable[]) =>
		top.postMessage({ ldbFrame, dbName } satisfies FrameMessage, location.origin, transfer)
	const retry = setInterval(() => send('ask'), RETRY_MS)
	const warn = setTimeout(() => {
		console.warn(`[localdb] ${dbName}: the top-level document does not serve this database yet`)
	}, WARN_AFTER_MS)
	const onMessage = (e: MessageEvent) => {
		if (e.source !== top || !isFrameMessage(e, dbName)) return
		if ((e.data as FrameMessage).ldbFrame !== 'serving') return
		window.removeEventListener('message', onMessage)
		clearInterval(retry)
		clearTimeout(warn)
		send('connect', [port2])
	}
	window.addEventListener('message', onMessage)
	send('ask')
	return port1
}
