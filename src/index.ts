export { LocalDb, type LocalWorkers, type RemoteSource } from './client/LocalDb.ts'
export { framePort, serveFrames } from './client/frames.ts'
export { bindModels, jsonBool, ftsName, validateModels, validateAttach } from './sql.ts'
export { queryKey, hashString } from './protocol.ts'
export {
	trigramSimilarity,
	wordSimilarity,
	searchSimilarity,
	registerSimilarityUdf,
} from './similarity.ts'
export type { AnalyzeEntry } from './protocol.ts'
export type {
	AttachDef,
	LocalDbConfig,
	ModelMeta,
	QuerySpec,
	QueryResult,
	SyncStatus,
	CommitNotice,
	Unsubscribe,
} from './types.ts'
export type {
	SqlValue as TransportSqlValue,
	SyncTransport,
	SyncTransportFactory,
	TransportContext,
	TransportDb,
} from './sync/transport.ts'
