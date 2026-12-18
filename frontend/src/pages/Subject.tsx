import { useEffect, useMemo, useState } from 'react'
import { Link, useNavigate, useParams } from 'react-router-dom'
import { useCluster } from '../App'
import { api, type SchemaReference, type SchemaType } from '../api'
import { Badge, CodeView, Confirm, CopyButton, ErrorBox, Modal, Spinner, useToast } from '../components/ui'
import { errMsg, prettyJson, useLoad } from '../util'
import { typeBadge } from './Schemas'

const LEVELS = ['BACKWARD', 'BACKWARD_TRANSITIVE', 'FORWARD', 'FORWARD_TRANSITIVE', 'FULL', 'FULL_TRANSITIVE', 'NONE']

export default function Subject() {
  const cluster = useCluster()!
  const { subject = '' } = useParams()
  const nav = useNavigate()
  const toast = useToast()
  const info = useLoad(() => api.subject(cluster.id, subject), [cluster.id, subject])
  const versions = info.data?.versions ?? []
  const [version, setVersion] = useState<string>('')
  const [compare, setCompare] = useState<string>('')
  const [dialog, setDialog] = useState<'' | 'new' | 'delete' | 'deleteVersion'>('')
  const ro = cluster.readOnly

  useEffect(() => {
    if (versions.length && !versions.map(String).includes(version)) setVersion(String(versions[versions.length - 1]))
  }, [versions, version])

  const cur = useLoad(() => (version ? api.subjectVersion(cluster.id, subject, version) : Promise.resolve(undefined)), [cluster.id, subject, version])
  const other = useLoad(() => (compare ? api.subjectVersion(cluster.id, subject, compare) : Promise.resolve(undefined)), [cluster.id, subject, compare])
  const s = cur.data?.schema
  const type = cur.data?.schemaType
  const pretty = (text: string, t?: SchemaType) => (t === 'PROTOBUF' ? text : prettyJson(text))

  return (
    <div>
      <div className="crumbs">
        <Link to={`/c/${cluster.id}/schemas`}>Schema Registry</Link> / <span className="mono">{subject}</span>
      </div>
      <div className="page-head">
        <h1 className="mono">{subject}</h1>
        <div className="row">
          <button className="btn" onClick={() => { info.reload(); cur.reload() }}>Refresh</button>
          <button className="btn btn-primary" disabled={ro || !s} onClick={() => setDialog('new')}>New version</button>
          <button className="btn btn-danger-ghost" disabled={ro || !s} onClick={() => setDialog('deleteVersion')}>Delete version</button>
          <button className="btn btn-danger-ghost" disabled={ro || !info.data} onClick={() => setDialog('delete')}>Delete subject</button>
        </div>
      </div>
      <ErrorBox error={info.error} onRetry={info.reload} />
      {info.loading && !info.data && <Spinner />}
      {info.data && (
        <div className="toolbar">
          <label className="field-inline">
            Version
            <select value={version} onChange={(e) => setVersion(e.target.value)}>
              {versions.map((v) => (
                <option key={v} value={v}>
                  {v}
                  {v === versions[versions.length - 1] ? ' (latest)' : ''}
                </option>
              ))}
            </select>
          </label>
          <label className="field-inline">
            Compare with
            <select value={compare} onChange={(e) => setCompare(e.target.value)}>
              <option value="">—</option>
              {versions.filter((v) => String(v) !== version).map((v) => (
                <option key={v} value={v}>
                  {v}
                </option>
              ))}
            </select>
          </label>
          <span className="spacer" />
          <Compatibility clusterId={cluster.id} subject={subject} level={info.data.compatibility} global={info.data.compatibilityIsGlobal} readOnly={ro} onChange={info.reload} />
        </div>
      )}
      <ErrorBox error={cur.error} />
      {s && (
        <div className="card">
          <div className="row small">
            {typeBadge(type)} <Badge>id {s.id}</Badge> <Badge>version {s.version}</Badge>
            {cur.data?.messages && cur.data.messages.length > 0 && <span className="muted">messages: {cur.data.messages.join(', ')}</span>}
            <span className="spacer" />
            <CopyButton text={pretty(s.schema, type)} />
          </div>
          {cur.data?.compileError && <div className="warn-box">This schema could not be compiled here: {cur.data.compileError}</div>}
          {s.references && s.references.length > 0 && (
            <div className="small refs">
              References:{' '}
              {s.references.map((r) => (
                <span key={r.name}>
                  <code>{r.name}</code> → <Link to={`/c/${cluster.id}/schemas/${encodeURIComponent(r.subject)}`}>{r.subject}</Link> v{r.version}{' '}
                </span>
              ))}
            </div>
          )}
          {compare && other.data ? (
            <Diff a={pretty(other.data.schema.schema, other.data.schemaType)} b={pretty(s.schema, type)} aLabel={`v${compare}`} bLabel={`v${version}`} />
          ) : (
            <CodeView text={s.schema} json={type !== 'PROTOBUF'} />
          )}
        </div>
      )}

      {dialog === 'new' && s && type && (
        <SchemaEditor
          clusterId={cluster.id}
          subject={subject}
          title={`New version of ${subject}`}
          initialType={type}
          initialSchema={pretty(s.schema, type)}
          initialRefs={s.references ?? []}
          onClose={() => setDialog('')}
          onRegistered={() => {
            setVersion('')
            info.reload()
          }}
        />
      )}
      {dialog === 'delete' && (
        <Confirm
          title="Delete subject"
          danger
          confirmLabel="Delete subject"
          typeToConfirm={subject}
          message={
            <>
              Soft-deletes all versions of <b className="mono">{subject}</b>. Producers that look up this subject will fail. Messages already written keep
              their schema id and can still be read.
            </>
          }
          onConfirm={async () => {
            await api.deleteSubject(cluster.id, subject)
            toast('ok', `Deleted ${subject}`)
            nav(`/c/${cluster.id}/schemas`)
          }}
          onClose={() => setDialog('')}
        />
      )}
      {dialog === 'deleteVersion' && s && (
        <Confirm
          title="Delete version"
          danger
          confirmLabel={`Delete version ${s.version}`}
          message={<>Soft-deletes version {s.version} of <b className="mono">{subject}</b>.</>}
          onConfirm={async () => {
            await api.deleteSchemaVersion(cluster.id, subject, s.version)
            toast('ok', `Deleted version ${s.version}`)
            setVersion('')
            info.reload()
          }}
          onClose={() => setDialog('')}
        />
      )}
    </div>
  )
}

function Compatibility(props: { clusterId: string; subject: string; level: string; global: boolean; readOnly: boolean; onChange: () => void }) {
  const [level, setLevel] = useState(props.level)
  const toast = useToast()
  useEffect(() => setLevel(props.level), [props.level])
  return (
    <label className="field-inline">
      Compatibility
      <select value={level} disabled={props.readOnly} onChange={(e) => setLevel(e.target.value)}>
        {LEVELS.map((l) => (
          <option key={l}>{l}</option>
        ))}
      </select>
      {props.global && level === props.level && <span className="muted small">(global default)</span>}
      {level !== props.level && (
        <button
          className="btn btn-sm btn-primary"
          onClick={async () => {
            try {
              await api.setCompatibility(props.clusterId, props.subject, level)
              toast('ok', `Compatibility set to ${level}`)
              props.onChange()
            } catch (e) {
              toast('err', errMsg(e))
            }
          }}
        >
          Save
        </button>
      )}
    </label>
  )
}

/** Line diff (LCS) between two texts. */
export function diffLines(a: string, b: string): { t: ' ' | '+' | '-'; s: string }[] {
  const x = a.split('\n')
  const y = b.split('\n')
  const n = x.length
  const m = y.length
  const dp: number[][] = Array.from({ length: n + 1 }, () => new Array(m + 1).fill(0))
  for (let i = n - 1; i >= 0; i--) for (let j = m - 1; j >= 0; j--) dp[i][j] = x[i] === y[j] ? dp[i + 1][j + 1] + 1 : Math.max(dp[i + 1][j], dp[i][j + 1])
  const out: { t: ' ' | '+' | '-'; s: string }[] = []
  let i = 0
  let j = 0
  while (i < n && j < m) {
    if (x[i] === y[j]) {
      out.push({ t: ' ', s: x[i] })
      i++
      j++
    } else if (dp[i + 1][j] >= dp[i][j + 1]) out.push({ t: '-', s: x[i++] })
    else out.push({ t: '+', s: y[j++] })
  }
  while (i < n) out.push({ t: '-', s: x[i++] })
  while (j < m) out.push({ t: '+', s: y[j++] })
  return out
}

function Diff({ a, b, aLabel, bLabel }: { a: string; b: string; aLabel: string; bLabel: string }) {
  const lines = useMemo(() => diffLines(a, b), [a, b])
  const changed = lines.filter((l) => l.t !== ' ').length
  return (
    <div>
      <p className="small muted">
        Changes from {aLabel} to {bLabel}: {changed === 0 ? 'identical' : `${lines.filter((l) => l.t === '+').length} added, ${lines.filter((l) => l.t === '-').length} removed line(s)`}
      </p>
      <pre className="code diff">
        {lines.map((l, i) => (
          <div key={i} className={l.t === '+' ? 'diff-add' : l.t === '-' ? 'diff-del' : ''}>
            {l.t} {l.s}
          </div>
        ))}
      </pre>
    </div>
  )
}

export function SchemaEditor(props: {
  clusterId: string
  subject?: string
  askSubject?: boolean
  title: string
  initialType: SchemaType
  initialSchema: string
  initialRefs?: SchemaReference[]
  onClose: () => void
  onRegistered: (subject: string) => void
}) {
  const [subject, setSubject] = useState(props.subject ?? '')
  const [type, setType] = useState<SchemaType>(props.initialType)
  const [schema, setSchema] = useState(props.initialSchema)
  const [refs, setRefs] = useState<SchemaReference[]>(props.initialRefs ?? [])
  const [check, setCheck] = useState<{ compatible: boolean; messages: string[] | null } | null>(null)
  const [busy, setBusy] = useState(false)
  const [err, setErr] = useState('')
  const toast = useToast()
  const body = () => ({ schema, schemaType: type, references: refs.filter((r) => r.name && r.subject) })

  const run = async (register: boolean) => {
    setBusy(true)
    setErr('')
    try {
      if (!subject.trim()) throw new Error('Subject is required')
      if (type !== 'PROTOBUF') JSON.parse(schema)
      if (!register) {
        setCheck(await api.checkSchema(props.clusterId, subject.trim(), body()))
      } else {
        const r = await api.registerSchema(props.clusterId, subject.trim(), body())
        toast('ok', `Registered schema id ${r.id}`)
        props.onRegistered(subject.trim())
        props.onClose()
      }
    } catch (e) {
      setErr(errMsg(e))
    } finally {
      setBusy(false)
    }
  }

  return (
    <Modal
      title={props.title}
      onClose={props.onClose}
      wide
      footer={
        <>
          <button className="btn" onClick={props.onClose}>Cancel</button>
          <button className="btn" disabled={busy} onClick={() => run(false)}>Check compatibility</button>
          <button className="btn btn-primary" disabled={busy || !check?.compatible} title={!check ? 'Check compatibility first' : ''} onClick={() => run(true)}>
            Register
          </button>
        </>
      }
    >
      <div className="form-grid">
        {props.askSubject && (
          <label className="field">
            <span>Subject</span>
            <input autoFocus className="mono" value={subject} onChange={(e) => { setSubject(e.target.value); setCheck(null) }} placeholder="orders-value" />
            <small>TopicNameStrategy: &lt;topic&gt;-value or &lt;topic&gt;-key</small>
          </label>
        )}
        <label className="field">
          <span>Type</span>
          <select value={type} disabled={!props.askSubject} onChange={(e) => { setType(e.target.value as SchemaType); setCheck(null) }}>
            <option value="AVRO">Avro</option>
            <option value="PROTOBUF">Protobuf</option>
            <option value="JSON">JSON Schema</option>
          </select>
        </label>
      </div>
      <label className="field">
        <span>Schema</span>
        <textarea className="mono value-editor" rows={16} spellCheck={false} value={schema} onChange={(e) => { setSchema(e.target.value); setCheck(null) }} />
      </label>
      <div className="field">
        <span>References (optional)</span>
        {refs.map((r, i) => (
          <div className="row" key={i}>
            <input className="mono grow" placeholder="name (import path / type name)" value={r.name} onChange={(e) => setRefs(refs.map((x, j) => (j === i ? { ...x, name: e.target.value } : x)))} />
            <input className="mono grow" placeholder="subject" value={r.subject} onChange={(e) => setRefs(refs.map((x, j) => (j === i ? { ...x, subject: e.target.value } : x)))} />
            <input type="number" min={1} style={{ width: 80 }} value={r.version} onChange={(e) => setRefs(refs.map((x, j) => (j === i ? { ...x, version: Number(e.target.value) } : x)))} />
            <button className="btn-icon" onClick={() => setRefs(refs.filter((_, j) => j !== i))}>×</button>
          </div>
        ))}
        <div>
          <button className="btn btn-sm" onClick={() => setRefs([...refs, { name: '', subject: '', version: 1 }])}>+ Add reference</button>
        </div>
      </div>
      {check && (
        <div className={check.compatible ? 'ok-box' : 'error-box'}>
          {check.compatible ? 'Compatible — ready to register.' : 'Not compatible with the latest version.'}
          {check.messages?.map((m, i) => (
            <div key={i} className="small">{m}</div>
          ))}
        </div>
      )}
      {err && <div className="error-box">{err}</div>}
    </Modal>
  )
}
