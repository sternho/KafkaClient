import { useMemo, useState } from 'react'
import { Link, useNavigate } from 'react-router-dom'
import { useCluster } from '../App'
import { api, type TopicSummary } from '../api'
import { Badge, ErrorBox, Modal, Spinner, useToast } from '../components/ui'
import { errMsg, fmtBytes, fmtNum, useLoad } from '../util'

type SortKey = 'name' | 'partitions' | 'messages' | 'size'

export default function Topics() {
  const cluster = useCluster()!
  const { data, error, loading, reload } = useLoad(() => api.topics(cluster.id), [cluster.id])
  const [q, setQ] = useState('')
  const [internal, setInternal] = useState(false)
  const [sort, setSort] = useState<{ k: SortKey; desc: boolean }>({ k: 'name', desc: false })
  const [creating, setCreating] = useState(false)

  const rows = useMemo(() => {
    const ql = q.toLowerCase()
    const out = (data ?? []).filter((t) => (internal || !t.internal) && t.name.toLowerCase().includes(ql))
    out.sort((a, b) => {
      const va = a[sort.k]
      const vb = b[sort.k]
      const r = typeof va === 'string' ? va.localeCompare(vb as string) : (va as number) - (vb as number)
      return sort.desc ? -r : r
    })
    return out
  }, [data, q, internal, sort])

  const th = (k: SortKey, label: string, num = false) => (
    <th className={`sortable ${num ? 'num' : ''}`} onClick={() => setSort({ k, desc: sort.k === k ? !sort.desc : k !== 'name' })}>
      {label} {sort.k === k ? (sort.desc ? '▼' : '▲') : ''}
    </th>
  )

  return (
    <div>
      <div className="page-head">
        <h1>Topics {data && <span className="muted">({rows.length})</span>}</h1>
        <div className="row">
          <button className="btn" onClick={reload} disabled={loading}>Refresh</button>
          <button className="btn btn-primary" disabled={cluster.readOnly} onClick={() => setCreating(true)}>+ Create topic</button>
        </div>
      </div>
      <div className="toolbar">
        <input className="search" placeholder="Search topics…" value={q} onChange={(e) => setQ(e.target.value)} autoFocus />
        <label className="check">
          <input type="checkbox" checked={internal} onChange={(e) => setInternal(e.target.checked)} /> Show internal topics
        </label>
      </div>
      <ErrorBox error={error} onRetry={reload} />
      {loading && !data && <Spinner label="Loading topics…" />}
      {data && (
        <table className="table">
          <thead>
            <tr>
              {th('name', 'Name')}
              {th('partitions', 'Partitions', true)}
              <th className="num">Replication</th>
              {th('messages', 'Messages', true)}
              {th('size', 'Size', true)}
              <th>Health</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((t: TopicSummary) => (
              <tr key={t.name}>
                <td>
                  <Link to={`/c/${cluster.id}/topics/${encodeURIComponent(t.name)}`} className="mono">{t.name}</Link>{' '}
                  {t.internal && <Badge>internal</Badge>}
                </td>
                <td className="num">{t.partitions}</td>
                <td className="num">{t.replicationFactor}</td>
                <td className="num">{fmtNum(t.messages)}</td>
                <td className="num">{fmtBytes(t.size)}</td>
                <td>
                  {t.error ? <Badge kind="err">{t.error}</Badge> : t.underReplicated > 0 ? <Badge kind="warn">{t.underReplicated} under-replicated</Badge> : <Badge kind="ok">OK</Badge>}
                </td>
              </tr>
            ))}
            {rows.length === 0 && (
              <tr>
                <td colSpan={6} className="muted center">No topics match.</td>
              </tr>
            )}
          </tbody>
        </table>
      )}
      {creating && <CreateTopic clusterId={cluster.id} onClose={() => setCreating(false)} onCreated={reload} />}
    </div>
  )
}

function CreateTopic({ clusterId, onClose, onCreated }: { clusterId: string; onClose: () => void; onCreated: () => void }) {
  const [name, setName] = useState('')
  const [partitions, setPartitions] = useState('')
  const [rf, setRf] = useState('')
  const [configs, setConfigs] = useState<{ k: string; v: string }[]>([
    { k: 'cleanup.policy', v: '' },
    { k: 'retention.ms', v: '' },
  ])
  const [busy, setBusy] = useState(false)
  const [err, setErr] = useState('')
  const toast = useToast()
  const nav = useNavigate()

  const create = async () => {
    setBusy(true)
    setErr('')
    try {
      const cfg: Record<string, string> = {}
      configs.forEach((c) => c.k.trim() && c.v.trim() && (cfg[c.k.trim()] = c.v.trim()))
      await api.createTopic(clusterId, { name: name.trim(), partitions: Number(partitions) || -1, replicationFactor: Number(rf) || -1, configs: cfg })
      toast('ok', `Created topic ${name}`)
      onCreated()
      nav(`/c/${clusterId}/topics/${encodeURIComponent(name.trim())}`)
    } catch (e) {
      setErr(errMsg(e))
    } finally {
      setBusy(false)
    }
  }

  return (
    <Modal
      title="Create topic"
      onClose={onClose}
      footer={
        <>
          <button className="btn" onClick={onClose}>Cancel</button>
          <button className="btn btn-primary" disabled={!name.trim() || busy} onClick={create}>{busy ? 'Creating…' : 'Create'}</button>
        </>
      }
    >
      <label className="field">
        <span>Name</span>
        <input autoFocus className="mono" value={name} onChange={(e) => setName(e.target.value)} />
      </label>
      <div className="form-grid">
        <label className="field">
          <span>Partitions</span>
          <input type="number" min={1} value={partitions} onChange={(e) => setPartitions(e.target.value)} placeholder="broker default" />
        </label>
        <label className="field">
          <span>Replication factor</span>
          <input type="number" min={1} value={rf} onChange={(e) => setRf(e.target.value)} placeholder="broker default" />
        </label>
      </div>
      <div className="field">
        <span>Configs (optional)</span>
        {configs.map((c, i) => (
          <div className="row" key={i}>
            <input className="mono grow" placeholder="config name" value={c.k} onChange={(e) => setConfigs(configs.map((x, j) => (j === i ? { ...x, k: e.target.value } : x)))} />
            <input className="mono grow" placeholder="value" value={c.v} onChange={(e) => setConfigs(configs.map((x, j) => (j === i ? { ...x, v: e.target.value } : x)))} />
            <button className="btn-icon" onClick={() => setConfigs(configs.filter((_, j) => j !== i))}>×</button>
          </div>
        ))}
        <button className="btn btn-sm" onClick={() => setConfigs([...configs, { k: '', v: '' }])}>+ Add config</button>
      </div>
      {err && <div className="error-box">{err}</div>}
    </Modal>
  )
}
