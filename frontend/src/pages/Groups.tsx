import { useMemo, useState } from 'react'
import { Link } from 'react-router-dom'
import { useCluster } from '../App'
import { api } from '../api'
import { Badge, ErrorBox, Spinner } from '../components/ui'
import { fmtNum, useLoad } from '../util'

export function stateBadge(state: string) {
  const kind = state === 'Stable' ? 'ok' : state === 'Empty' ? 'default' : state === 'Dead' ? 'err' : 'warn'
  return <Badge kind={kind}>{state || 'unknown'}</Badge>
}

export default function Groups() {
  const cluster = useCluster()!
  const { data, error, loading, reload } = useLoad(() => api.groups(cluster.id), [cluster.id])
  const [q, setQ] = useState('')
  const rows = useMemo(() => {
    const ql = q.toLowerCase()
    return (data ?? []).filter((g) => g.name.toLowerCase().includes(ql) || (g.topics ?? []).some((t) => t.toLowerCase().includes(ql)))
  }, [data, q])
  return (
    <div>
      <div className="page-head">
        <h1>Consumer Groups {data && <span className="muted">({rows.length})</span>}</h1>
        <button className="btn" onClick={reload} disabled={loading}>Refresh</button>
      </div>
      <div className="toolbar">
        <input className="search" placeholder="Search groups or topics…" value={q} onChange={(e) => setQ(e.target.value)} autoFocus />
      </div>
      <ErrorBox error={error} onRetry={reload} />
      {loading && !data && <Spinner label="Loading consumer groups…" />}
      {data && (
        <table className="table">
          <thead>
            <tr>
              <th>Group</th>
              <th>State</th>
              <th className="num">Members</th>
              <th>Topics</th>
              <th className="num">Total lag</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((g) => (
              <tr key={g.name}>
                <td>
                  <Link className="mono" to={`/c/${cluster.id}/groups/${encodeURIComponent(g.name)}`}>{g.name}</Link>
                  {g.protocolType && g.protocolType !== 'consumer' && <> <Badge>{g.protocolType}</Badge></>}
                </td>
                <td>{stateBadge(g.state)}</td>
                <td className="num">{g.members}</td>
                <td className="mono small">{(g.topics ?? []).join(', ') || '–'}</td>
                <td className={`num ${g.totalLag > 0 ? 'lag' : ''}`}>{g.totalLag < 0 ? '–' : fmtNum(g.totalLag)}</td>
              </tr>
            ))}
            {rows.length === 0 && (
              <tr>
                <td colSpan={5} className="center muted">No consumer groups.</td>
              </tr>
            )}
          </tbody>
        </table>
      )}
    </div>
  )
}
