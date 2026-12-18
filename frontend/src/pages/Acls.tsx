import { useMemo, useState } from 'react'
import { useCluster } from '../App'
import { api, type ACL } from '../api'
import { Badge, Confirm, ErrorBox, Modal, Spinner, useToast } from '../components/ui'
import { errMsg, useLoad } from '../util'

const RESOURCE_TYPES = ['TOPIC', 'GROUP', 'CLUSTER', 'TRANSACTIONAL_ID', 'DELEGATION_TOKEN', 'USER']
const OPERATIONS = ['ALL', 'READ', 'WRITE', 'CREATE', 'DELETE', 'ALTER', 'DESCRIBE', 'CLUSTER_ACTION', 'DESCRIBE_CONFIGS', 'ALTER_CONFIGS', 'IDEMPOTENT_WRITE', 'CREATE_TOKENS', 'DESCRIBE_TOKENS']

export default function Acls() {
  const cluster = useCluster()!
  const { data, error, loading, reload } = useLoad(() => api.acls(cluster.id), [cluster.id])
  const [q, setQ] = useState('')
  const [creating, setCreating] = useState(false)
  const [deleting, setDeleting] = useState<ACL | null>(null)
  const toast = useToast()
  const rows = useMemo(() => {
    const ql = q.toLowerCase()
    return (data ?? []).filter((a) => [a.principal, a.resourceName, a.resourceType, a.operation, a.host].some((x) => x.toLowerCase().includes(ql)))
  }, [data, q])

  return (
    <div>
      <div className="page-head">
        <h1>ACLs {data && <span className="muted">({rows.length})</span>}</h1>
        <div className="row">
          <button className="btn" onClick={reload} disabled={loading}>Refresh</button>
          <button className="btn btn-primary" disabled={cluster.readOnly || !!error} onClick={() => setCreating(true)}>+ Add ACL</button>
        </div>
      </div>
      <div className="toolbar">
        <input className="search" placeholder="Search principal, resource, operation…" value={q} onChange={(e) => setQ(e.target.value)} autoFocus />
      </div>
      <ErrorBox error={error} onRetry={reload} />
      {loading && !data && <Spinner label="Loading ACLs…" />}
      {data && (
        <table className="table">
          <thead>
            <tr>
              <th>Principal</th>
              <th>Resource</th>
              <th>Pattern</th>
              <th>Operation</th>
              <th>Permission</th>
              <th>Host</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {rows.map((a, i) => (
              <tr key={i}>
                <td className="mono">{a.principal}</td>
                <td>
                  <Badge>{a.resourceType}</Badge> <span className="mono">{a.resourceName}</span>
                </td>
                <td className="small">{a.patternType}</td>
                <td>{a.operation}</td>
                <td>
                  <Badge kind={a.permission === 'ALLOW' ? 'ok' : 'err'}>{a.permission}</Badge>
                </td>
                <td className="mono">{a.host}</td>
                <td className="right">
                  <button className="btn btn-sm btn-danger-ghost" disabled={cluster.readOnly} onClick={() => setDeleting(a)}>Delete</button>
                </td>
              </tr>
            ))}
            {rows.length === 0 && (
              <tr>
                <td colSpan={7} className="center muted">No ACLs.</td>
              </tr>
            )}
          </tbody>
        </table>
      )}
      {creating && <CreateAcl clusterId={cluster.id} onClose={() => setCreating(false)} onCreated={reload} />}
      {deleting && (
        <Confirm
          title="Delete ACL"
          danger
          confirmLabel="Delete ACL"
          message={
            <>
              Remove <b>{deleting.permission}</b> {deleting.operation} on {deleting.resourceType} <code>{deleting.resourceName}</code> ({deleting.patternType}) for{' '}
              <code>{deleting.principal}</code> from host <code>{deleting.host}</code>? Applications using this principal may lose access immediately.
            </>
          }
          onConfirm={async () => {
            const r = await api.deleteAcl(cluster.id, deleting)
            toast('ok', `Deleted ${r.deleted} ACL`)
            await reload()
          }}
          onClose={() => setDeleting(null)}
        />
      )}
    </div>
  )
}

function CreateAcl({ clusterId, onClose, onCreated }: { clusterId: string; onClose: () => void; onCreated: () => void }) {
  const [a, setA] = useState<ACL>({ resourceType: 'TOPIC', resourceName: '', patternType: 'LITERAL', principal: 'User:', host: '*', operation: 'READ', permission: 'ALLOW' })
  const [busy, setBusy] = useState(false)
  const [err, setErr] = useState('')
  const toast = useToast()
  const set = (p: Partial<ACL>) => setA({ ...a, ...p })
  return (
    <Modal
      title="Add ACL"
      onClose={onClose}
      footer={
        <>
          <button className="btn" onClick={onClose}>Cancel</button>
          <button
            className="btn btn-primary"
            disabled={busy}
            onClick={async () => {
              setBusy(true)
              setErr('')
              try {
                await api.createAcl(clusterId, a)
                toast('ok', 'ACL created')
                onCreated()
                onClose()
              } catch (e) {
                setErr(errMsg(e))
              } finally {
                setBusy(false)
              }
            }}
          >
            Create
          </button>
        </>
      }
    >
      <div className="form-grid">
        <label className="field span-2">
          <span>Principal</span>
          <input autoFocus className="mono" value={a.principal} onChange={(e) => set({ principal: e.target.value })} placeholder="User:alice" />
        </label>
        <label className="field">
          <span>Resource type</span>
          <select value={a.resourceType} onChange={(e) => set({ resourceType: e.target.value, resourceName: e.target.value === 'CLUSTER' ? 'kafka-cluster' : a.resourceName })}>
            {RESOURCE_TYPES.map((t) => <option key={t}>{t}</option>)}
          </select>
        </label>
        <label className="field">
          <span>Pattern</span>
          <select value={a.patternType} onChange={(e) => set({ patternType: e.target.value })}>
            <option value="LITERAL">Literal (exact name, or * for all)</option>
            <option value="PREFIXED">Prefixed (names starting with)</option>
          </select>
        </label>
        <label className="field span-2">
          <span>Resource name</span>
          <input className="mono" value={a.resourceName} onChange={(e) => set({ resourceName: e.target.value })} placeholder={a.resourceType === 'CLUSTER' ? 'kafka-cluster' : 'orders'} />
        </label>
        <label className="field">
          <span>Operation</span>
          <select value={a.operation} onChange={(e) => set({ operation: e.target.value })}>
            {OPERATIONS.map((o) => <option key={o}>{o}</option>)}
          </select>
        </label>
        <label className="field">
          <span>Permission</span>
          <select value={a.permission} onChange={(e) => set({ permission: e.target.value })}>
            <option>ALLOW</option>
            <option>DENY</option>
          </select>
        </label>
        <label className="field">
          <span>Host</span>
          <input className="mono" value={a.host} onChange={(e) => set({ host: e.target.value })} />
          <small>* for any host</small>
        </label>
      </div>
      {err && <div className="error-box">{err}</div>}
    </Modal>
  )
}
