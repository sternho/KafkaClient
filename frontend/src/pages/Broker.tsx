import { useMemo, useState } from 'react'
import { Link, useParams } from 'react-router-dom'
import { useCluster } from '../App'
import { api } from '../api'
import { Badge, ErrorBox, Spinner } from '../components/ui'
import { useLoad } from '../util'

export default function Broker() {
  const cluster = useCluster()!
  const { broker = '0' } = useParams()
  const { data, error, loading, reload } = useLoad(() => api.brokerConfigs(cluster.id, Number(broker)), [cluster.id, broker])
  const [q, setQ] = useState('')
  const [onlyChanged, setOnlyChanged] = useState(false)
  const rows = useMemo(
    () => (data ?? []).filter((c) => (!onlyChanged || !c.isDefault) && c.name.includes(q.toLowerCase())),
    [data, q, onlyChanged],
  )
  return (
    <div>
      <div className="crumbs">
        <Link to={`/c/${cluster.id}`}>Overview</Link> / Broker {broker}
      </div>
      <div className="page-head">
        <h1>Broker {broker} configuration</h1>
        <button className="btn" onClick={reload} disabled={loading}>Refresh</button>
      </div>
      <p className="muted small">Read-only view. Broker settings affect every client of the cluster, so they cannot be changed from this tool.</p>
      <div className="toolbar">
        <input className="search" placeholder="Search configs…" value={q} onChange={(e) => setQ(e.target.value)} autoFocus />
        <label className="check">
          <input type="checkbox" checked={onlyChanged} onChange={(e) => setOnlyChanged(e.target.checked)} /> Only non-default
        </label>
      </div>
      <ErrorBox error={error} onRetry={reload} />
      {loading && !data && <Spinner />}
      {data && (
        <table className="table">
          <thead>
            <tr>
              <th>Name</th>
              <th>Value</th>
              <th>Source</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((c) => (
              <tr key={c.name}>
                <td className="mono">{c.name}</td>
                <td className="mono wrap">{c.sensitive ? '(sensitive)' : c.value ?? <span className="muted">null</span>}</td>
                <td>
                  {c.isDefault ? <span className="muted small">default</span> : <Badge kind="info">{c.source.toLowerCase().replace(/_/g, ' ')}</Badge>}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  )
}
