// The smoke pages' writer worker entry: localdb's writer with the fake
// transport registered, the way an app registers its real one.
import { registerSyncTransport } from '../src/worker/writer.worker.ts'
import { fakeTransport, SMOKE_WASM } from './fake-transport.ts'

registerSyncTransport('fake', fakeTransport)

// Report the wasm load, so the multi-tab scenario can assert which writers
// hold an SQLite instance. localdb loads it lazily, after this patch.
const wasm = new BroadcastChannel(SMOKE_WASM)
const streaming = WebAssembly.instantiateStreaming
WebAssembly.instantiateStreaming = (source, imports) => {
	wasm.postMessage(self.name)
	return streaming(source, imports)
}
const instantiate = WebAssembly.instantiate as (b: BufferSource, i?: WebAssembly.Imports) => unknown
WebAssembly.instantiate = ((bytes: BufferSource, imports?: WebAssembly.Imports) => {
	wasm.postMessage(self.name)
	return instantiate(bytes, imports)
}) as typeof WebAssembly.instantiate
