# localdb

`@nightride/localdb`: reactive local-first SQLite for the browser. A writer
worker runs a registered sync transport (today `@nightride/localsync`)
that writes into an OPFS-backed sqlite-wasm database, a pool of reader
workers serves live and one-shot queries, and the main thread only
receives changed results as bytes. Used by two apps (App A and App B);
nothing app-specific belongs here. Start with `README.md` (front door) and
`docs/design.md` (how and why).

## Philosophy

Every system fights entropy: structure is a low-entropy state that decays
unless work is continuously spent to hold it. Order is never a state you
own, only a flow you fund. Store the source of truth and derive the rest;
redundancy is stored disorder waiting to diverge. A frozen copy is
legitimate only at a boundary with a recompute-and-compare path (a cache
with a safe fallback), never as silent derived state that drifts.

Make the hard thing easy: the solution is smaller than the problem.
Intelligence is compression: one idea that explains many cases, one path
that serves many callers, one truth from which many readings follow. Every
concept, stored value, path, setting and question we add is entropy we must
keep paying to hold, so each one earns its place by the hardness it
removes. A design that needs a special case per situation, a second path
for the same job, a stored copy of what can be derived, or a question the
system could answer itself has not yet understood the problem. The test
runs both ways: the user's hard problem became easier, and our own
description of it became shorter.

## Layout

```
src/client/      # main thread: LocalDb (routing, snapshots), React hook
src/worker/      # writer + reader workers, engine, VFS, fence, ReadService, registry
src/sync/        # SyncTransport interface + registry
src/*.ts         # public types, wire protocol, SQL helpers, trigram UDFs
scripts/         # generate-models.mjs (Prisma -> models CLI), build-dist.mjs
examples/        # example Prisma schema + generated models (tests, benches)
test/            # node tests (esbuild-bundled, run under TZ=America/New_York)
harness/         # static server, headless smoke runner
smoke/           # browser scenarios (fake in-process transport) driven by the runner
bench/           # browser concurrency bench, node typed-delivery bench
docs/design.md   # architecture, guarantees, decisions, measured results
```

## Commands

```sh
pnpm install
pnpm check      # tsc --noEmit + oxfmt --check
pnpm lint       # oxlint --type-aware (pnpm lint --fix)
pnpm test       # node tests + examples/models.ts codegen drift check
pnpm smoke      # build bundles, headless Chrome e2e over multi/baton/single
pnpm build      # publishable dist/ (JS + d.ts)
pnpm models     # regenerate examples/models.ts from examples/schema.prisma
pnpm harness    # build bundles, serve http://127.0.0.1:8077 (smoke pages, bench)
pnpm bench      # node typed-delivery A/B bench
pnpm exec oxfmt <files>   # format the files you touched
```

Run node through pnpm (`pnpm node`, `pnpm exec`); **pnpm** only (never
npm/yarn), pinned via `packageManager`.

## Contracts other repos depend on

`../localsync` imports this repo's source directly: `src/index.ts`,
`src/worker/{reader,writer}.worker.ts` and `src/sync/transport.ts`. Do
not change the public exports, the sync-transport interface
(`SyncTransport`, `registerSyncTransport`, `LocalDbConfig.sync`,
`syncCommand`, `alignCommits`, the status states) without checking there.

## Code style

- TS: strict, ES modules, oxfmt + oxlint as configured in `.oxfmtrc.json`
  (single quotes, no semicolons, tabs). Format only the files you
  touched, never the whole repo.
- **NEVER use em-dashes (U+2014)** anywhere: code, comments, docs, output.
  Use `-` or rephrase.
- Prefer `for (const x of items)` over `.forEach`.
- Locality of behaviour over DRY: duplicate a few lines rather than invent
  a shared abstraction. Pure utilities are the exception.
- Comments say why, not what, and not history ("used to", "found by",
  version or plan references). Tests and git log keep the history.
- Hot paths (reader tick and registry, the result wrapper SQL and
  `execJsonHashed`/`execRows`, similarity UDFs, VFS `xRead`/`xWrite`,
  `LocalDb.onReaderMessage` and the hook's `getSnapshot`): small dedicated functions, preallocated / reused
  buffers, no per-row allocations, type-stable variables. Measure before
  and after (`pnpm bench`, the browser bench, `--trace-opt --trace-deopt`);
  a change that moves no number is reverted.

## Working rules

- Never create branches or commits on your own; leave changes uncommitted
  and ask how the user wants them.
- Behaviour changes need `pnpm test` and `pnpm smoke` before and after.
- `README.md` and `docs/design.md` hold what is true now; plans, status
  logs and pass checklists do not go in the repo.
- The local database is a disposable cache: any fix may rely on wiping and
  resyncing, never on migrating local data.
- Any correctness shortcut must have a safe fallback (unknown query deps
  mean "depends on everything"; a seqlock read that cannot validate falls
  back to the fence).
