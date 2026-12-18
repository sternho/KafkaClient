import { useMemo, useState } from 'react'
import { Link, useNavigate } from 'react-router-dom'
import { useCluster } from '../App'
import { api, type SchemaType } from '../api'
import { Badge, ErrorBox, Spinner } from '../components/ui'
import { useLoad } from '../util'
import { SchemaEditor } from './Subject'

export function typeBadge(t?: string) {
  if (!t) return null
  return <Badge kind={t === 'AVRO' ? 'info' : t === 'PROTOBUF' ? 'ok' : 'warn'}>{t === 'JSON' ? 'JSON Schema' : t}</Badge>
}

export default function Schemas() {
  const cluster = useCluster()!
  const nav = useNavigate()
  const { data, error, loading, reload } = useLoad(() => api.subjects(cluster.id), [cluster.id])
  const [q, setQ] = useState('')
  const [creating, setCreating] = useState(false)
  const rows = useMemo(() => (data ?? []).filter((s) => s.subject.toLowerCase().includes(q.toLowerCase())), [data, q])

  if (!cluster.schemaRegistry?.url)
    return (
      <div className="empty">
        <h3>No Schema Registry configured</h3>
        <p>Edit this cluster under “Manage clusters” and add the Schema Registry URL.</p>
      </div>
    )

  return (
    <div>
      <div className="page-head">
        <h1>Schema Registry {data && <span className="muted">({rows.length})</span>}</h1>
        <div className="row">
          <button className="btn" onClick={reload} disabled={loading}>Refresh</button>
          <button className="btn btn-primary" disabled={cluster.readOnly} onClick={() => setCreating(true)}>+ New subject</button>
        </div>
      </div>
      <div className="toolbar">
        <input className="search" placeholder="Search subjects…" value={q} onChange={(e) => setQ(e.target.value)} autoFocus />
        <span className="muted small">{cluster.schemaRegistry.url}</span>
      </div>
      <ErrorBox error={error} onRetry={reload} />
      {loading && !data && <Spinner label="Loading subjects…" />}
      {data && (
        <table className="table">
          <thead>
            <tr>
              <th>Subject</th>
              <th>Type</th>
              <th className="num">Latest version</th>
              <th className="num">Schema ID</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((s) => (
              <tr key={s.subject}>
                <td>
                  <Link className="mono" to={`/c/${cluster.id}/schemas/${encodeURIComponent(s.subject)}`}>{s.subject}</Link>
                </td>
                <td>{typeBadge(s.schemaType)}</td>
                <td className="num">{s.version || '–'}</td>
                <td className="num">{s.id || '–'}</td>
              </tr>
            ))}
            {rows.length === 0 && (
              <tr>
                <td colSpan={4} className="center muted">No subjects.</td>
              </tr>
            )}
          </tbody>
        </table>
      )}
      {creating && (
        <SchemaEditor
          clusterId={cluster.id}
          title="New subject"
          askSubject
          initialType={'AVRO' as SchemaType}
          initialSchema={'{\n  "type": "record",\n  "name": "Example",\n  "fields": [\n    { "name": "id", "type": "string" }\n  ]\n}'}
          onClose={() => setCreating(false)}
          onRegistered={(subject) => nav(`/c/${cluster.id}/schemas/${encodeURIComponent(subject)}`)}
        />
      )}
    </div>
  )
}
