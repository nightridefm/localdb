// Smoke harness bundles: one page per scripted scenario, the real reader
// worker, and the real writer worker with the fake transport registered.
import { bundle } from '../harness/build.js'

await bundle([
	{ in: 'smoke/smoke-app.ts', out: 'smoke/dist/main.js' },
	{ in: 'smoke/patterns-app.ts', out: 'smoke/dist/patterns.js' },
	{ in: 'smoke/attach-app.ts', out: 'smoke/dist/attach.js' },
	{ in: 'smoke/react-smoke.tsx', out: 'smoke/dist/react.js', jsx: true },
	{ in: 'smoke/writer.worker.ts', out: 'smoke/dist/writer.worker.js' },
	{ in: 'src/worker/reader.worker.ts', out: 'smoke/dist/reader.worker.js' },
])
console.log('smoke bundles built')
