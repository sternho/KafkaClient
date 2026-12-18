import { Link } from 'react-router-dom'
import { useCluster } from '../App'
import { api } from '../api'
import { Badge, ErrorBox, Spinner, Stat } from '../components/ui'
import { fmtNum, useLoad } from '../util'

export default function OverviewPage() {
  const cluster = useCluster()!
  const { data, error, loading, reload } = useLoad(() => api.overview(cluster.id), [cluster.id])
  return (
    <div>
      <div className="page-head">
        <h1>Overview</h1>
        <button className="btn" onClick={reload} disabled={loading}>Refresh</button>
      </div>
      <ErrorBox error={error} onRetry={reload} />
      {loading && !data && <Spinner label="Connecting…" />}
      {data && (
        <>
          <div className="stats">
            <Stat label="Brokers" value={data.brokers.length} />
            <Stat label="Topics" value={<Link to={`/c/${cluster.id}/topics`}>{fmtNum(data.topics)}</Link>} />
            <Stat label="Partitions" value={fmtNum(data.partitions)} />
            <Stat label="Under-replicated" value={fmtNum(data.underReplicated)} warn={data.underReplicated > 0} />
            <Stat label="Offline partitions" value={fmtNum(data.offline)} warn={data.offline > 0} />
            <Stat
              label="Consumer groups"
              value={data.consumerGroupsError ? '–' : <Link to={`/c/${cluster.id}/groups`}>{fmtNum(data.consumerGroups)}</Link>}
            />
          </div>
          <div className="card">
            <div className="kv">
              <span>Cluster ID</span>
              <code>{data.clusterId || '–'}</code>
              <span>Kafka version (estimated)</span>
              <span>{data.version || '–'}</span>
              <span>Controller</span>
              <span>{data.controller >= 0 ? `Broker ${data.controller}` : '–'}</span>
              <span>Internal topics</span>
              <span>{data.internalTopics}</span>
            </div>
          </div>
          <h2>Brokers</h2>
          <table className="table">
            <thead>
              <tr>
                <th>ID</th>
                <th>Host</th>
                <th>Port</th>
                <th>Rack</th>
                <th className="num">Leader partitions</th>
                <th className="num">Replicas</th>
                <th>Version</th>
              </tr>
            </thead>
            <tbody>
              {data.brokers.map((b) => (
                <tr key={b.id}>
                  <td>
                    <Link to={`/c/${cluster.id}/brokers/${b.id}`}>{b.id}</Link> {b.controller && <Badge kind="info">controller</Badge>}
                  </td>
                  <td className="mono">{b.host}</td>
                  <td>{b.port}</td>
                  <td>{b.rack || '–'}</td>
                  <td className="num">{fmtNum(b.leaders)}</td>
                  <td className="num">{fmtNum(b.replicas)}</td>
                  <td>{b.version || '–'}</td>
                </tr>
              ))}
            </tbody>
          </table>
          {data.consumerGroupsError && <p className="muted small">Consumer groups unavailable: {data.consumerGroupsError}</p>}
        </>
      )}
    </div>
  )
}
