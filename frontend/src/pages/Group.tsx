import { useMemo, useState } from 'react'
import { Link, useNavigate, useParams } from 'react-router-dom'
import { useCluster } from '../App'
import { api, type GroupDetail, type ResetReq, type ResetRow } from '../api'
import { Confirm, ErrorBox, Modal, Spinner, Stat, useToast } from '../components/ui'
import { errMsg, fmtNum, fromLocalInput, toLocalInput, useLoad } from '../util'
import { stateBadge } from './Groups'

export default function Group() {
  const cluster = useCluster()!
  const { group = '' } = useParams()
  const nav = useNavigate()
  const toast = useToast()
  const { data, error, loading, reload } = useLoad(() => api.group(cluster.id, group), [cluster.id, group])
  const [dialog, setDialog] = useState<'' | 'reset' | 'delete'>('')

  const byTopic = useMemo(() => {
    const m = new Map<string, NonNullable<GroupDetail['offsets']>>()
    for (const o of data?.offsets ?? []) {
      if (!m.has(o.topic)) m.set(o.topic, [])
      m.get(o.topic)!.push(o)
    }
    return [...m.entries()]
  }, [data])

  return (
    <div>
      <div className="crumbs">
        <Link to={`/c/${cluster.id}/groups`}>Consumer Groups</Link> / <span className="mono">{group}</span>
      </div>
      <div className="page-head">
        <h1 className="mono">{group}</h1>
        <div className="row">
          <button className="btn" onClick={reload} disabled={loading}>Refresh</button>
          <button className="btn" disabled={cluster.readOnly || !data} onClick={() => setDialog('reset')}>Reset offsets</button>
          <button className="btn btn-danger-ghost" disabled={cluster.readOnly || !data} onClick={() => setDialog('delete')}>Delete group</button>
        </div>
      </div>
      <ErrorBox error={error} onRetry={reload} />
      {loading && !data && <Spinner />}
      {data && (
        <>
          <div className="stats stats-sm">
            <Stat label="State" value={stateBadge(data.state)} />
            <Stat label="Members" value={data.members} />
            <Stat label="Total lag" value={fmtNum(data.totalLag)} warn={data.totalLag > 0} />
            <Stat label="Coordinator" value={`Broker ${data.coordinator}`} />
            <Stat label="Assignor" value={data.protocol || '–'} />
          </div>
          {data.error && <ErrorBox error={data.error} />}

          <h2>Offsets & lag</h2>
          {byTopic.length === 0 && <p className="muted">This group has no committed offsets.</p>}
          {byTopic.map(([topic, rows]) => (
            <div key={topic} className="group-topic">
              <h3>
                <Link className="mono" to={`/c/${cluster.id}/topics/${encodeURIComponent(topic)}`}>{topic}</Link>{' '}
                <span className="muted small">lag {fmtNum(rows.reduce((s, r) => s + Math.max(0, r.lag), 0))}</span>
              </h3>
              <table className="table">
                <thead>
                  <tr>
                    <th className="num">Partition</th>
                    <th className="num">Committed offset</th>
                    <th className="num">End offset</th>
                    <th className="num">Lag</th>
                    <th>Consumer</th>
                    <th>Host</th>
                  </tr>
                </thead>
                <tbody>
                  {rows.map((r) => (
                    <tr key={r.partition}>
                      <td className="num">{r.partition}</td>
                      <td className="num">{r.committed < 0 ? <span className="muted">none</span> : fmtNum(r.committed)}</td>
                      <td className="num">{fmtNum(r.endOffset)}</td>
                      <td className={`num ${r.lag > 0 ? 'lag' : ''}`}>{r.lag < 0 ? r.error ?? '–' : fmtNum(r.lag)}</td>
                      <td className="mono small">{r.clientId || <span className="muted">unassigned</span>}</td>
                      <td className="mono small">{r.host || ''}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ))}

          <h2>Members</h2>
          {(data.memberList ?? []).length === 0 ? (
            <p className="muted">No active members.</p>
          ) : (
            <table className="table">
              <thead>
                <tr>
                  <th>Client ID</th>
                  <th>Host</th>
                  <th>Member ID</th>
                  <th>Assigned partitions</th>
                </tr>
              </thead>
              <tbody>
                {data.memberList!.map((m) => (
                  <tr key={m.memberId}>
                    <td className="mono">{m.clientId}</td>
                    <td className="mono">{m.clientHost}</td>
                    <td className="mono small">{m.memberId}</td>
                    <td className="mono small">{(m.assigned ?? []).join(', ')}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </>
      )}
      {dialog === 'reset' && data && <ResetDialog clusterId={cluster.id} group={data} onClose={() => setDialog('')} onDone={reload} />}
      {dialog === 'delete' && (
        <Confirm
          title="Delete consumer group"
          danger
          confirmLabel="Delete group"
          typeToConfirm={group}
          message={<>Deletes the group <b className="mono">{group}</b> and its committed offsets. The group must have no active members.</>}
          onConfirm={async () => {
            await api.deleteGroup(cluster.id, group)
            toast('ok', `Deleted group ${group}`)
            nav(`/c/${cluster.id}/groups`)
          }}
          onClose={() => setDialog('')}
        />
      )}
    </div>
  )
}

function ResetDialog({ clusterId, group, onClose, onDone }: { clusterId: string; group: GroupDetail; onClose: () => void; onDone: () => void }) {
  const topics = group.topics ?? []
  const [selected, setSelected] = useState<string[]>(topics)
  const [extraTopic, setExtraTopic] = useState('')
  const [strategy, setStrategy] = useState<ResetReq['strategy']>('earliest')
  const [offset, setOffset] = useState('0')
  const [shift, setShift] = useState('-1')
  const [time, setTime] = useState(toLocalInput(Date.now() - 3600_000))
  const [preview, setPreview] = useState<ResetRow[] | null>(null)
  const [busy, setBusy] = useState(false)
  const [err, setErr] = useState('')
  const toast = useToast()
  const active = group.members > 0

  const req = (dryRun: boolean): ResetReq => ({
    topics: [...selected, ...(extraTopic.trim() ? [extraTopic.trim()] : [])],
    partitions: [],
    strategy,
    offset: Number(offset) || 0,
    shift: Number(shift) || 0,
    timestamp: fromLocalInput(time),
    dryRun,
  })
  const run = async (dryRun: boolean) => {
    setBusy(true)
    setErr('')
    try {
      const rows = await api.resetGroup(clusterId, group.name, req(dryRun))
      if (dryRun) setPreview(rows)
      else {
        const failed = rows.filter((r) => r.error)
        if (failed.length) setErr(`${failed.length} partition(s) failed: ${failed[0].error}`)
        else {
          toast('ok', `Reset ${rows.length} partition(s)`)
          onDone()
          onClose()
        }
      }
    } catch (e) {
      setErr(errMsg(e))
    } finally {
      setBusy(false)
    }
  }

  return (
    <Modal
      title={`Reset offsets — ${group.name}`}
      onClose={onClose}
      wide
      footer={
        <>
          <button className="btn" onClick={onClose}>Cancel</button>
          <button className="btn" disabled={busy} onClick={() => run(true)}>Preview</button>
          <button className="btn btn-danger" disabled={busy || active || !preview} onClick={() => run(false)} title={!preview ? 'Preview first' : ''}>
            Apply reset
          </button>
        </>
      }
    >
      {active && <div className="warn-box">This group has {group.members} active member(s). Stop all its consumers before applying a reset (preview still works).</div>}
      <div className="field">
        <span>Topics</span>
        <div className="check-list">
          {topics.map((t) => (
            <label key={t} className="check">
              <input
                type="checkbox"
                checked={selected.includes(t)}
                onChange={(e) => {
                  setPreview(null)
                  setSelected(e.target.checked ? [...selected, t] : selected.filter((x) => x !== t))
                }}
              />
              <span className="mono">{t}</span>
            </label>
          ))}
        </div>
        <input className="mono" placeholder="add another topic (optional)" value={extraTopic} onChange={(e) => { setExtraTopic(e.target.value); setPreview(null) }} />
      </div>
      <div className="form-grid">
        <label className="field">
          <span>Reset to</span>
          <select value={strategy} onChange={(e) => { setStrategy(e.target.value as ResetReq['strategy']); setPreview(null) }}>
            <option value="earliest">Earliest (re-read everything)</option>
            <option value="latest">Latest (skip all current messages)</option>
            <option value="timestamp">Date / time</option>
            <option value="offset">Specific offset</option>
            <option value="shift">Shift by N</option>
          </select>
        </label>
        {strategy === 'offset' && (
          <label className="field">
            <span>Offset (all selected partitions)</span>
            <input type="number" value={offset} onChange={(e) => { setOffset(e.target.value); setPreview(null) }} />
          </label>
        )}
        {strategy === 'shift' && (
          <label className="field">
            <span>Shift (negative = go back)</span>
            <input type="number" value={shift} onChange={(e) => { setShift(e.target.value); setPreview(null) }} />
          </label>
        )}
        {strategy === 'timestamp' && (
          <label className="field">
            <span>Date / time</span>
            <input type="datetime-local" step={1} value={time} onChange={(e) => { setTime(e.target.value); setPreview(null) }} />
          </label>
        )}
      </div>
      {preview && (
        <table className="table">
          <thead>
            <tr>
              <th>Topic</th>
              <th className="num">Partition</th>
              <th className="num">Current</th>
              <th className="num">New</th>
              <th className="num">Change</th>
            </tr>
          </thead>
          <tbody>
            {preview.map((r) => (
              <tr key={`${r.topic}-${r.partition}`}>
                <td className="mono">{r.topic}</td>
                <td className="num">{r.partition}</td>
                <td className="num">{r.current < 0 ? 'none' : fmtNum(r.current)}</td>
                <td className="num">{r.error ? <span className="lag">{r.error}</span> : fmtNum(r.new)}</td>
                <td className="num">{r.current >= 0 && !r.error ? (r.new - r.current > 0 ? '+' : '') + (r.new - r.current).toLocaleString() : ''}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {err && <div className="error-box">{err}</div>}
    </Modal>
  )
}
