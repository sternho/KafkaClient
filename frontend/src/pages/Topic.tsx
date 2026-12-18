import { useMemo, useState } from 'react'
import { Link, useNavigate, useParams } from 'react-router-dom'
import { useCluster } from '../App'
import { api, type ConfigEntry, type TopicDetail } from '../api'
import { Badge, Confirm, ErrorBox, Modal, Spinner, Stat, Tabs, useToast } from '../components/ui'
import { errMsg, fmtBytes, fmtNum, useLoad } from '../util'
import Messages from './Messages'
import Produce from './Produce'

type Tab = 'messages' | 'produce' | 'partitions' | 'configs'

export default function Topic() {
  const cluster = useCluster()!
  const { topic = '', tab = 'messages' } = useParams()
  const nav = useNavigate()
  const { data, error, loading, reload } = useLoad(() => api.topic(cluster.id, topic), [cluster.id, topic])
  const [dialog, setDialog] = useState<'' | 'delete' | 'purge' | 'partitions'>('')
  const toast = useToast()
  const base = `/c/${cluster.id}/topics/${encodeURIComponent(topic)}`
  const ro = cluster.readOnly

  return (
    <div>
      <div className="crumbs">
        <Link to={`/c/${cluster.id}/topics`}>Topics</Link> / <span className="mono">{topic}</span>
      </div>
      <div className="page-head">
        <h1 className="mono">{topic}</h1>
        <div className="row">
          <button className="btn" onClick={reload} disabled={loading}>Refresh</button>
          <button className="btn" disabled={ro || !data} onClick={() => setDialog('partitions')}>Add partitions</button>
          <button className="btn btn-danger-ghost" disabled={ro || !data} onClick={() => setDialog('purge')}>Empty topic</button>
          <button className="btn btn-danger-ghost" disabled={ro || !data} onClick={() => setDialog('delete')}>Delete</button>
        </div>
      </div>
      <ErrorBox error={error} onRetry={reload} />
      {loading && !data && <Spinner />}
      {data && (
        <div className="stats stats-sm">
          <Stat label="Partitions" value={data.partitions.length} />
          <Stat label="Replication factor" value={data.replicationFactor} />
          <Stat label="Messages" value={fmtNum(data.messages)} />
          <Stat label="Size" value={fmtBytes(data.size)} />
        </div>
      )}
      <Tabs<Tab>
        tabs={[
          { id: 'messages', label: 'Messages' },
          { id: 'produce', label: 'Produce' },
          { id: 'partitions', label: 'Partitions' },
          { id: 'configs', label: 'Configuration' },
        ]}
        active={tab as Tab}
        onChange={(t) => nav(`${base}/${t}`)}
      />
      {/* Messages stays mounted so results survive switching tabs. */}
      <div style={{ display: tab === 'messages' ? undefined : 'none' }}>
        {data && <Messages key={`${cluster.id}/${topic}`} clusterId={cluster.id} topic={topic} partitions={data.partitions.length} />}
      </div>
      {tab === 'produce' && data && <Produce cluster={cluster} topic={topic} partitions={data.partitions.length} onProduced={reload} />}
      {tab === 'partitions' && data && <Partitions data={data} />}
      {tab === 'configs' && <Configs clusterId={cluster.id} topic={topic} readOnly={ro} />}

      {dialog === 'delete' && (
        <Confirm
          title="Delete topic"
          danger
          confirmLabel="Delete topic"
          typeToConfirm={topic}
          message={<>This permanently deletes <b className="mono">{topic}</b> and all of its messages.</>}
          onConfirm={async () => {
            await api.deleteTopic(cluster.id, topic)
            toast('ok', `Deleted ${topic}`)
            nav(`/c/${cluster.id}/topics`)
          }}
          onClose={() => setDialog('')}
        />
      )}
      {dialog === 'purge' && (
        <Confirm
          title="Empty topic"
          danger
          confirmLabel="Delete all messages"
          typeToConfirm={topic}
          message={<>This deletes every message currently in <b className="mono">{topic}</b> (all partitions). The topic and its configuration are kept.</>}
          onConfirm={async () => {
            await api.purgeTopic(cluster.id, topic, [])
            toast('ok', `Emptied ${topic}`)
            await reload()
          }}
          onClose={() => setDialog('')}
        />
      )}
      {dialog === 'partitions' && data && (
        <AddPartitions clusterId={cluster.id} topic={topic} current={data.partitions.length} onClose={() => setDialog('')} onDone={reload} />
      )}
    </div>
  )
}

function AddPartitions(props: { clusterId: string; topic: string; current: number; onClose: () => void; onDone: () => void }) {
  const [total, setTotal] = useState(props.current + 1)
  return (
    <Confirm
      title="Add partitions"
      confirmLabel="Increase"
      message={
        <>
          <p>
            Partitions can only be increased. Keyed messages will map to different partitions afterwards, which can break ordering per key.
          </p>
          <label className="field">
            <span>New total (currently {props.current})</span>
            <input type="number" min={props.current + 1} value={total} onChange={(e) => setTotal(Number(e.target.value))} />
          </label>
        </>
      }
      onConfirm={async () => {
        if (total <= props.current) throw new Error(`Must be more than ${props.current}`)
        await api.setPartitions(props.clusterId, props.topic, total)
        props.onDone()
      }}
      onClose={props.onClose}
    />
  )
}

function Partitions({ data }: { data: TopicDetail }) {
  return (
    <table className="table">
      <thead>
        <tr>
          <th className="num">Partition</th>
          <th>Leader</th>
          <th>Replicas</th>
          <th>In-sync replicas</th>
          <th className="num">Start offset</th>
          <th className="num">End offset</th>
          <th className="num">Messages</th>
          <th className="num">Size</th>
        </tr>
      </thead>
      <tbody>
        {data.partitions.map((p) => {
          const urp = p.isr.length < p.replicas.length
          return (
            <tr key={p.partition}>
              <td className="num">{p.partition}</td>
              <td>{p.leader >= 0 ? p.leader : <Badge kind="err">offline</Badge>}</td>
              <td className="mono">{p.replicas.join(', ')}</td>
              <td className="mono">
                {p.isr.join(', ')} {urp && <Badge kind="warn">under-replicated</Badge>}
              </td>
              <td className="num">{fmtNum(p.startOffset)}</td>
              <td className="num">{fmtNum(p.endOffset)}</td>
              <td className="num">{fmtNum(p.messages)}</td>
              <td className="num">{fmtBytes(p.size)}</td>
            </tr>
          )
        })}
      </tbody>
    </table>
  )
}

function Configs({ clusterId, topic, readOnly }: { clusterId: string; topic: string; readOnly: boolean }) {
  const { data, error, loading, reload } = useLoad(() => api.topicConfigs(clusterId, topic), [clusterId, topic])
  const [onlyOverrides, setOnlyOverrides] = useState(false)
  const [q, setQ] = useState('')
  const [edit, setEdit] = useState<ConfigEntry | null>(null)
  const toast = useToast()
  const rows = useMemo(
    () => (data ?? []).filter((c) => (!onlyOverrides || !c.isDefault) && c.name.includes(q.toLowerCase())),
    [data, onlyOverrides, q],
  )
  return (
    <div>
      <div className="toolbar">
        <input className="search" placeholder="Search configs…" value={q} onChange={(e) => setQ(e.target.value)} />
        <label className="check">
          <input type="checkbox" checked={onlyOverrides} onChange={(e) => setOnlyOverrides(e.target.checked)} /> Only topic overrides
        </label>
      </div>
      <ErrorBox error={error} onRetry={reload} />
      {loading && !data && <Spinner />}
      <table className="table">
        <thead>
          <tr>
            <th>Name</th>
            <th>Value</th>
            <th>Source</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {rows.map((c) => (
            <tr key={c.name}>
              <td className="mono">{c.name}</td>
              <td className="mono wrap">{c.sensitive ? '(sensitive)' : c.value ?? <span className="muted">null</span>}</td>
              <td>
                {c.source === 'DYNAMIC_TOPIC_CONFIG' ? <Badge kind="info">topic override</Badge> : <span className="muted small">{c.source.toLowerCase().replace(/_/g, ' ')}</span>}
              </td>
              <td className="right nowrap">
                <button className="btn btn-sm" disabled={readOnly || c.sensitive} onClick={() => setEdit(c)}>Edit</button>{' '}
                {c.source === 'DYNAMIC_TOPIC_CONFIG' && (
                  <button
                    className="btn btn-sm"
                    disabled={readOnly}
                    onClick={async () => {
                      try {
                        await api.alterTopicConfigs(clusterId, topic, { set: {}, reset: [c.name] })
                        toast('ok', `Reset ${c.name} to default`)
                        await reload()
                      } catch (e) {
                        toast('err', errMsg(e))
                      }
                    }}
                  >
                    Reset
                  </button>
                )}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      {edit && (
        <EditConfig
          entry={edit}
          onClose={() => setEdit(null)}
          onSave={async (v) => {
            await api.alterTopicConfigs(clusterId, topic, { set: { [edit.name]: v }, reset: [] })
            toast('ok', `Updated ${edit.name}`)
            await reload()
          }}
        />
      )}
    </div>
  )
}

function EditConfig({ entry, onClose, onSave }: { entry: ConfigEntry; onClose: () => void; onSave: (v: string) => Promise<void> }) {
  const [v, setV] = useState(entry.value ?? '')
  const [err, setErr] = useState('')
  const [busy, setBusy] = useState(false)
  return (
    <Modal
      title={`Edit ${entry.name}`}
      onClose={onClose}
      footer={
        <>
          <button className="btn" onClick={onClose}>Cancel</button>
          <button
            className="btn btn-primary"
            disabled={busy}
            onClick={async () => {
              setBusy(true)
              try {
                await onSave(v)
                onClose()
              } catch (e) {
                setErr(errMsg(e))
              } finally {
                setBusy(false)
              }
            }}
          >
            Save
          </button>
        </>
      }
    >
      <label className="field">
        <span className="mono">{entry.name}</span>
        <input autoFocus className="mono" value={v} onChange={(e) => setV(e.target.value)} />
      </label>
      {entry.name.endsWith('.ms') && Number(v) > 0 && <p className="muted small">≈ {humanMs(Number(v))}</p>}
      {err && <div className="error-box">{err}</div>}
    </Modal>
  )
}

function humanMs(ms: number): string {
  const units: [string, number][] = [['day', 86400000], ['hour', 3600000], ['minute', 60000], ['second', 1000]]
  for (const [u, n] of units) if (ms >= n) return `${+(ms / n).toFixed(2)} ${u}${ms / n === 1 ? '' : 's'}`
  return `${ms} ms`
}
