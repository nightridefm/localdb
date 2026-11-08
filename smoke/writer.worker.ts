// The smoke pages' writer worker entry: localdb's writer with the fake
// transport registered, the way an app registers its real one.
import { registerSyncTransport } from '../src/worker/writer.worker.ts'
import { fakeTransport } from './fake-transport.ts'

registerSyncTransport('fake', fakeTransport)
