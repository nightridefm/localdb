import fs from 'node:fs'
import http from 'node:http'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

// Serve the whole package dir so ../node_modules resolves for worker imports.
const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const MIME = {
	'.html': 'text/html',
	'.js': 'text/javascript',
	'.mjs': 'text/javascript',
	'.wasm': 'application/wasm',
	'.data': 'application/octet-stream',
	'.json': 'application/json',
	'.map': 'application/json',
	'.tar.gz': 'application/gzip',
}

function handler(req, res) {
	const url = new URL(req.url, 'http://x')
	const urlPath = decodeURIComponent(url.pathname)
	let file = path.join(ROOT, urlPath === '/' ? 'smoke/index.html' : urlPath)
	if (urlPath.endsWith('/') && urlPath !== '/') file = path.join(file, 'index.html')
	if (!file.startsWith(ROOT)) {
		res.writeHead(403)
		return res.end()
	}
	fs.readFile(file, (err, buf) => {
		if (err) {
			res.writeHead(404)
			return res.end('not found: ' + urlPath)
		}
		const ext = file.endsWith('.tar.gz') ? '.tar.gz' : path.extname(file)
		res.writeHead(200, {
			'Content-Type': MIME[ext] || 'application/octet-stream',
			'Cross-Origin-Opener-Policy': 'same-origin',
			'Cross-Origin-Embedder-Policy': 'require-corp',
			'Cache-Control': 'no-cache',
		})
		res.end(buf)
	})
}

const PORT = Number(process.env.PORT || 8077)
http
	.createServer(handler)
	.listen(PORT, '127.0.0.1', () => console.log(`harness server on http://127.0.0.1:${PORT}`))
