// Typed client for the local Go API.

const TOKEN_KEY = 'kafkaclient-token'

/** Reads the per-launch token from the URL (#token=...) and stores it. */
export function initToken() {
  const m = location.hash.match(/token=([0-9a-f]+)/)
  if (m) {
    localStorage.setItem(TOKEN_KEY, m[1])
    history.replaceState(null, '', location.pathname + '#/')
  }
}

export class ApiError extends Error {
  status: number
  constructor(message: string, status: number) {
    super(message)
    this.status = status
  }
}

function headers(json: boolean): HeadersInit {
  const h: Record<string, string> = { 'X-Token': localStorage.getItem(TOKEN_KEY) ?? '' }
  if (json) h['Content-Type'] = 'application/json'
  return h
}

async function request<T>(method: string, path: string, body?: unknown, signal?: AbortSignal): Promise<T> {
  const res = await fetch(path, {
    method,
    headers: headers(body !== undefined),
    body: body === undefined ? undefined : JSON.stringify(body),
    signal,
  })
  if (!res.ok) {
    let msg = res.statusText
    try {
      const j = await res.json()
      if (j.error) msg = j.error
    } catch {
      /* not JSON */
    }
    throw new ApiError(msg, res.status)
  }
  if (res.status === 204) return undefined as T
  return res.json() as Promise<T>
}

const enc = encodeURIComponent

// ---------- types ----------

export type Security = 'PLAINTEXT' | 'SSL' | 'SASL_PLAINTEXT' | 'SASL_SSL'
export type Mechanism = 'PLAIN' | 'SCRAM-SHA-256' | 'SCRAM-SHA-512' | 'OAUTHBEARER' | 'AWS_MSK_IAM'

export type SecretKey =
  | 'sasl.password'
  | 'sasl.oauth.token'
  | 'sasl.oauth.clientSecret'
  | 'sasl.aws.secretAccessKey'
  | 'sasl.aws.sessionToken'
  | 'tls.keyPem'
  | 'schemaRegistry.password'
  | 'schemaRegistry.token'

export interface Cluster {
  id: string
  name: string
  bootstrapServers: string[]
  security: Security
  sasl: {
    mechanism: Mechanism | ''
    username: string
    oauth: { mode: 'static' | 'clientCredentials' | ''; tokenUrl: string; clientId: string; scope: string; extensions: Record<string, string> | null }
    aws: { mode: 'default' | 'static' | ''; profile: string; accessKeyId: string }
  }
  tls: {
    caFile: string
    certFile: string
    keyFile: string
    caPem: string
    certPem: string
    insecureSkipVerify: boolean
  }
  schemaRegistry: { url: string; username: string; useClusterTls: boolean; insecureSkipVerify: boolean }
  readOnly: boolean
  color: string
  /** Read-speed cap for browsing/searching, MB/s (0 = default 10). */
  maxReadMBps: number
  /** Which secrets are stored (output only; values are never sent to the browser). */
  secretsSet?: Partial<Record<SecretKey, boolean>>
  /** New secret values (input only); a missing/null key keeps the stored value. */
  secrets?: Partial<Record<SecretKey, string | null>>
  /** When duplicating, copy stored secrets from this cluster id. */
  copySecretsFrom?: string
}

export interface TestResult {
  ok: boolean
  error?: string
  brokers: number
  clusterId: string
  version: string
  latencyMs: number
  schemaRegistry?: { ok: boolean; error?: string; subjects: number }
}

export interface Broker {
  id: number
  host: string
  port: number
  rack: string
  controller: boolean
  leaders: number
  replicas: number
  version: string
}

export interface Overview {
  clusterId: string
  controller: number
  version: string
  brokers: Broker[]
  topics: number
  internalTopics: number
  partitions: number
  underReplicated: number
  offline: number
  consumerGroups: number
  consumerGroupsError?: string
}

export interface TopicSummary {
  name: string
  internal: boolean
  partitions: number
  replicationFactor: number
  messages: number
  size: number
  underReplicated: number
  error?: string
}

export interface PartitionInfo {
  partition: number
  leader: number
  replicas: number[]
  isr: number[]
  offline: number[] | null
  startOffset: number
  endOffset: number
  messages: number
  size: number
  error?: string
}

export interface TopicDetail {
  name: string
  internal: boolean
  replicationFactor: number
  partitions: PartitionInfo[]
  messages: number
  size: number
}

export interface ConfigEntry {
  name: string
  value: string | null
  sensitive: boolean
  source: string
  isDefault: boolean
  default: string | null
}

export type Format = 'auto' | 'schema' | 'string' | 'json' | 'hex' | 'base64' | 'int32' | 'int64' | 'null'

export interface Decoded {
  text: string
  format: Format
  null?: boolean
  schemaId?: number
  schemaType?: 'AVRO' | 'PROTOBUF' | 'JSON'
  schemaInfo?: string
  error?: string
}

export interface Message {
  partition: number
  offset: number
  timestamp: number
  key: Decoded
  value: Decoded
  headers: { key: string; value: string }[]
  size: number
}

export type FilterField = 'key' | 'value' | 'header' | 'any'
export type FilterOp =
  | 'contains' | 'notContains' | 'equals' | 'notEquals' | 'regex' | 'notRegex'
  | 'jsonEquals' | 'jsonContains' | 'exists' | 'notExists'

export interface Filter {
  field: FilterField
  header: string
  op: FilterOp
  path: string
  value: string
  caseSensitive: boolean
}

export type StartMode = 'lastN' | 'earliest' | 'latest' | 'offset' | 'timestamp'

export interface ConsumeReq {
  start: StartMode
  offset: number
  timestamp: number
  endTimestamp: number
  partitions: number[]
  limit: number
  maxScan: number
  live: boolean
  keyFormat: Format
  valueFormat: Format
  filters: { mode: 'and' | 'or'; filters: Filter[] }
  keyPartitionHint: boolean
}

export interface PartitionRange {
  partition: number
  start: number
  end: number
  low: number
}

export interface ConsumeEvent {
  type: 'meta' | 'message' | 'progress' | 'done' | 'error'
  message?: Message
  partitions?: PartitionRange[]
  scanned: number
  matched: number
  reason?: string
  error?: string
  elapsedMs: number
}

export interface SchemaRef {
  subject: string
  version: string
  message: string
}

export interface ProduceReq {
  key: string | null
  keyFormat: Format
  keySchema?: SchemaRef | null
  valueSchema?: SchemaRef | null
  value: string | null
  valueFormat: Format
  headers: { key: string; value: string }[]
  partition: number
  count: number
  interpolate: boolean
}

export interface ProduceResult {
  count: number
  records: { partition: number; offset: number }[] | null
  elapsedMs: number
}

export interface GroupSummary {
  name: string
  state: string
  protocolType: string
  protocol: string
  members: number
  coordinator: number
  topics: string[] | null
  totalLag: number
  error?: string
}

export interface GroupDetail extends GroupSummary {
  memberList: { memberId: string; instanceId: string; clientId: string; clientHost: string; assigned: string[] | null }[] | null
  offsets: {
    topic: string
    partition: number
    committed: number
    startOffset: number
    endOffset: number
    lag: number
    memberId: string
    clientId: string
    host: string
    error?: string
  }[] | null
}

export interface ResetReq {
  topics: string[]
  partitions: number[]
  strategy: 'earliest' | 'latest' | 'offset' | 'timestamp' | 'shift'
  offset: number
  timestamp: number
  shift: number
  dryRun: boolean
}

export interface ResetRow {
  topic: string
  partition: number
  current: number
  new: number
  error?: string
}

export interface Template {
  id: string
  name: string
  topic: string
  key: string
  keyFormat: Format
  value: string
  valueFormat: Format
  headers: { key: string; value: string }[] | null
  keySchema?: SchemaRef | null
  valueSchema?: SchemaRef | null
}

export type SchemaType = 'AVRO' | 'PROTOBUF' | 'JSON'

export interface SubjectSummary {
  subject: string
  version: number
  id: number
  schemaType: SchemaType
}

export interface SchemaReference {
  name: string
  subject: string
  version: number
}

export interface SubjectVersion {
  schema: { id: number; subject: string; version: number; schemaType?: SchemaType; schema: string; references?: SchemaReference[] }
  schemaType: SchemaType
  messages?: string[] | null
  compileError?: string
}

export interface ACL {
  resourceType: string
  resourceName: string
  patternType: string
  principal: string
  host: string
  operation: string
  permission: string
}

// ---------- endpoints ----------

const c = (id: string) => `/api/clusters/${enc(id)}`
const t = (id: string, topic: string) => `${c(id)}/topics/${enc(topic)}`
const g = (id: string, group: string) => `${c(id)}/groups/${enc(group)}`
const sr = (id: string, subject: string) => `${c(id)}/schemas/${enc(subject)}`

export const api = {
  info: () => request<{ version: string; configPath: string; clientId: string; warnings: string[] | null }>('GET', '/api/info'),

  clusters: () => request<Cluster[]>('GET', '/api/clusters'),
  createCluster: (cl: Cluster) => request<Cluster>('POST', '/api/clusters', cl),
  updateCluster: (cl: Cluster) => request<Cluster>('PUT', c(cl.id), cl),
  deleteCluster: (id: string) => request<void>('DELETE', c(id)),
  testCluster: (cl: Cluster) => request<TestResult>('POST', '/api/clusters/test', cl),

  overview: (id: string) => request<Overview>('GET', `${c(id)}/overview`),
  topics: (id: string) => request<TopicSummary[]>('GET', `${c(id)}/topics`),
  createTopic: (id: string, body: { name: string; partitions: number; replicationFactor: number; configs: Record<string, string> }) =>
    request<void>('POST', `${c(id)}/topics`, body),
  topic: (id: string, topic: string) => request<TopicDetail>('GET', t(id, topic)),
  deleteTopic: (id: string, topic: string) => request<void>('DELETE', t(id, topic)),
  topicConfigs: (id: string, topic: string) => request<ConfigEntry[]>('GET', `${t(id, topic)}/configs`),
  alterTopicConfigs: (id: string, topic: string, body: { set: Record<string, string>; reset: string[] }) =>
    request<void>('PATCH', `${t(id, topic)}/configs`, body),
  setPartitions: (id: string, topic: string, total: number) => request<void>('POST', `${t(id, topic)}/partitions`, { total }),
  purgeTopic: (id: string, topic: string, partitions: number[]) => request<void>('POST', `${t(id, topic)}/purge`, { partitions }),
  produce: (id: string, topic: string, body: ProduceReq) => request<ProduceResult>('POST', `${t(id, topic)}/produce`, body),

  groups: (id: string) => request<GroupSummary[]>('GET', `${c(id)}/groups`),
  group: (id: string, group: string) => request<GroupDetail>('GET', g(id, group)),
  resetGroup: (id: string, group: string, body: ResetReq) => request<ResetRow[]>('POST', `${g(id, group)}/reset`, body),
  deleteGroup: (id: string, group: string) => request<void>('DELETE', g(id, group)),

  subjects: (id: string) => request<SubjectSummary[]>('GET', `${c(id)}/schemas`),
  subject: (id: string, subject: string) =>
    request<{ subject: string; versions: number[]; compatibility: string; compatibilityIsGlobal: boolean }>('GET', sr(id, subject)),
  subjectVersion: (id: string, subject: string, version: string) =>
    request<SubjectVersion>('GET', `${sr(id, subject)}/versions/${enc(version)}`),
  checkSchema: (id: string, subject: string, body: { schema: string; schemaType: SchemaType; references: SchemaReference[] }) =>
    request<{ compatible: boolean; messages: string[] | null }>('POST', `${sr(id, subject)}/check`, body),
  registerSchema: (id: string, subject: string, body: { schema: string; schemaType: SchemaType; references: SchemaReference[] }) =>
    request<{ id: number }>('POST', `${sr(id, subject)}/versions`, body),
  setCompatibility: (id: string, subject: string, level: string) => request<void>('PUT', `${sr(id, subject)}/compatibility`, { level }),
  deleteSubject: (id: string, subject: string) => request<void>('DELETE', sr(id, subject)),
  deleteSchemaVersion: (id: string, subject: string, version: number) => request<void>('DELETE', `${sr(id, subject)}/versions/${version}`),

  acls: (id: string) => request<ACL[]>('GET', `${c(id)}/acls`),
  createAcl: (id: string, a: ACL) => request<void>('POST', `${c(id)}/acls`, a),
  deleteAcl: (id: string, a: ACL) => request<{ deleted: number }>('POST', `${c(id)}/acls/delete`, a),

  brokerConfigs: (id: string, broker: number) => request<ConfigEntry[]>('GET', `${c(id)}/brokers/${broker}/configs`),

  templates: () => request<Template[]>('GET', '/api/templates'),
  saveTemplate: (tp: Template) =>
    tp.id ? request<Template>('PUT', `/api/templates/${enc(tp.id)}`, tp) : request<Template>('POST', '/api/templates', tp),
  deleteTemplate: (id: string) => request<void>('DELETE', `/api/templates/${enc(id)}`),
}

/** Streams consume events (NDJSON) until done, error or abort. */
export async function consumeStream(
  clusterId: string,
  topic: string,
  req: ConsumeReq,
  onEvent: (e: ConsumeEvent) => void,
  signal: AbortSignal,
) {
  const res = await fetch(`${t(clusterId, topic)}/consume`, {
    method: 'POST',
    headers: headers(true),
    body: JSON.stringify(req),
    signal,
  })
  if (!res.ok || !res.body) {
    let msg = res.statusText
    try {
      const j = await res.json()
      if (j.error) msg = j.error
    } catch {
      /* ignore */
    }
    throw new ApiError(msg, res.status)
  }
  const reader = res.body.getReader()
  const dec = new TextDecoder()
  let buf = ''
  for (;;) {
    const { value, done } = await reader.read()
    if (done) break
    buf += dec.decode(value, { stream: true })
    let nl: number
    while ((nl = buf.indexOf('\n')) >= 0) {
      const line = buf.slice(0, nl)
      buf = buf.slice(nl + 1)
      if (line.trim()) onEvent(JSON.parse(line) as ConsumeEvent)
    }
  }
  if (buf.trim()) onEvent(JSON.parse(buf) as ConsumeEvent)
}
