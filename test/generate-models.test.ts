// The Prisma codegen CLI, for what examples/schema.prisma does not cover.
import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import path from 'node:path'

const dir = mkdtempSync(path.join(tmpdir(), 'ldb-models-'))
try {
	const schema = path.join(dir, 'schema.prisma')
	const out = path.join(dir, 'models.ts')
	writeFileSync(
		schema,
		`datasource db {
  provider = "postgresql"
}
model Track {
  id    String @id @map("track_id")
  title String
}
model Link {
  trackId  String @map("track_id")
  position Int
  @@id([trackId, position])
}
`
	)
	const res = spawnSync(process.execPath, ['scripts/generate-models.mjs', schema, out], {
		encoding: 'utf8',
	})
	assert.equal(res.status, 0, res.stderr)
	const text = readFileSync(out, 'utf8')
	// Keys name columns, not Prisma fields.
	assert.ok(text.includes('primaryKey: ["track_id"]'))
	assert.ok(text.includes('primaryKey: ["track_id","position"]'))
	assert.ok(text.includes('\\"track_id\\" TEXT NOT NULL'))
	assert.ok(text.includes('PRIMARY KEY (\\"track_id\\")'))
} finally {
	rmSync(dir, { recursive: true, force: true })
}
console.log('generate-models.test.ts: all assertions passed')
