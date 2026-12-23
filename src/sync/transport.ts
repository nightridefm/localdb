// Sync transports: the one way data reaches the local database. The writer
// worker runs the transport LocalDbConfig.sync names. Registration happens
// in the APP's writer worker entry, so localdb never depends on a transport
// package:
//
//   import { registerSyncTransport } from '@nightride/localdb/writer.worker';
//   import { localsyncTransport } from '@nightride/localsync';
//   registerSyncTransport('localsync', localsyncTransport);
//
// The contract is deliberately small: the transport gets exclusive write
// access (inside the write fence, so readers never see a half-applied
// transaction), reports each committed transaction so localdb can
// broadcast it, and reports status.

import type { SyncStatus } from '../types.ts'

export type SqlValue = string | number | bigint | null

/** The SQLite surface a transport writes through. */
export type TransportDb = {
	exec(sql: string, bind?: SqlValue[]): void
	all(sql: string, bind?: SqlValue[]): SqlValue[][]
}

export type TransportContext = {
	/**
	 * Runs fn with exclusive write access (write fence + connection handle).
	 * A transaction fn leaves open is rolled back.
	 */
	run<T>(fn: (db: TransportDb) => T): Promise<T>
	/** A transaction the transport applied has committed. */
	committed(tables: string[], rows: number): void
	status(s: SyncStatus): void
	log?(message: string): void
}

export type SyncTransport = {
	start(): void
	stop(): void
	/**
	 * Payload from LocalDb.syncCommand (e.g. a new subscription set). A
	 * command states what to sync from now on, replacing the one before: a
	 * transport that starts later gets the last one again, after start().
	 */
	command?(payload: unknown): void
}

export type SyncTransportFactory = (ctx: TransportContext, options: unknown) => SyncTransport

const registry = new Map<string, SyncTransportFactory>()

export function registerSyncTransport(name: string, factory: SyncTransportFactory): void {
	registry.set(name, factory)
}

export function syncTransport(name: string): SyncTransportFactory | undefined {
	return registry.get(name)
}
