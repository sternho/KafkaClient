import { useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { useClusters } from '../App'
import { api, type Cluster, type TestResult } from '../api'
import { Badge, Confirm, Modal, useToast } from '../components/ui'
import { errMsg, useLoad } from '../util'

const COLORS = ['#2563eb', '#16a34a', '#d97706', '#dc2626', '#7c3aed', '#0891b2', '#475569']

function emptyCluster(): Cluster {
  return {
    id: '',
    name: '',
    bootstrapServers: [],
    security: 'PLAINTEXT',
    sasl: { mechanism: 'SCRAM-SHA-512', username: '', password: null },
    tls: { caFile: '', certFile: '', keyFile: '', caPem: '', certPem: '', keyPem: null, insecureSkipVerify: false },
    // Safe by default: writes must be enabled explicitly per cluster.
    readOnly: true,
    color: COLORS[0],
    maxReadMBps: 10,
  }
}

export default function Clusters() {
  const { clusters, reload } = useClusters()
  const [editing, setEditing] = useState<Cluster | null>(null)
  const [deleting, setDeleting] = useState<Cluster | null>(null)
  const nav = useNavigate()
  const toast = useToast()
  const clientId = useLoad(() => api.info(), []).data?.clientId

  return (
    <div>
      <div className="page-head">
        <h1>Clusters</h1>
        <button className="btn btn-primary" onClick={() => setEditing(emptyCluster())}>+ Add cluster</button>
      </div>
      {clusters.length === 0 && (
        <div className="empty">
          <h3>No clusters yet</h3>
          <p>Add a connection to your Kafka cluster to get started.</p>
          <button className="btn btn-primary" onClick={() => setEditing(emptyCluster())}>+ Add cluster</button>
        </div>
      )}
      <div className="cards">
        {clusters.map((c) => (
          <div key={c.id} className="card cluster-card" style={{ borderLeftColor: c.color || COLORS[0] }}>
            <div className="cluster-card-head">
              <h3>{c.name}</h3>
              <div>
                <Badge kind="info">{c.security}</Badge> {c.readOnly && <Badge kind="warn">read-only</Badge>}
              </div>
            </div>
            <div className="muted mono small">{c.bootstrapServers.join(', ')}</div>
            {c.security.startsWith('SASL') && (
              <div className="muted small">
                {c.sasl.mechanism} · {c.sasl.username}
              </div>
            )}
            <div className="card-actions">
              <button className="btn btn-primary btn-sm" onClick={() => nav(`/c/${c.id}`)}>Open</button>
              <button className="btn btn-sm" onClick={() => setEditing({ ...c, sasl: { ...c.sasl, password: null }, tls: { ...c.tls, keyPem: null } })}>Edit</button>
              <button
                className="btn btn-sm"
                onClick={() =>
                  setEditing({ ...c, id: '', name: c.name + ' (copy)', sasl: { ...c.sasl, password: '', passwordSet: false }, tls: { ...c.tls, keyPem: '', keyPemSet: false } })
                }
              >
                Duplicate
              </button>
              <button className="btn btn-sm btn-danger-ghost" onClick={() => setDeleting(c)}>Delete</button>
            </div>
          </div>
        ))}
      </div>
      {clientId && (
        <p className="muted small client-id">
          Kafka client.id for all connections from this installation: <code>{clientId}</code> (unique, generated once; give it to your
          Kafka admins if they want to identify this tool or set a quota).
        </p>
      )}
      {editing && (
        <ClusterForm
          initial={editing}
          onClose={() => setEditing(null)}
          onSaved={async (c) => {
            setEditing(null)
            await reload()
            toast('ok', `Saved ${c.name}`)
          }}
        />
      )}
      {deleting && (
        <Confirm
          title="Delete cluster"
          danger
          confirmLabel="Delete"
          message={<>Remove the connection <b>{deleting.name}</b>? This only deletes the saved profile, not anything on the cluster.</>}
          onConfirm={async () => {
            await api.deleteCluster(deleting.id)
            await reload()
          }}
          onClose={() => setDeleting(null)}
        />
      )}
    </div>
  )
}

function ClusterForm({ initial, onClose, onSaved }: { initial: Cluster; onClose: () => void; onSaved: (c: Cluster) => void }) {
  const [c, setC] = useState<Cluster>(initial)
  const [servers, setServers] = useState(initial.bootstrapServers.join('\n'))
  const [test, setTest] = useState<TestResult | null>(null)
  const [busy, setBusy] = useState<'' | 'test' | 'save'>('')
  const [err, setErr] = useState('')
  const sasl = c.security === 'SASL_PLAINTEXT' || c.security === 'SASL_SSL'
  const tls = c.security === 'SSL' || c.security === 'SASL_SSL'

  const payload = (): Cluster => ({
    ...c,
    bootstrapServers: servers.split(/[\s,;]+/).map((s) => s.trim()).filter(Boolean),
  })
  const set = <K extends keyof Cluster>(k: K, v: Cluster[K]) => setC({ ...c, [k]: v })

  const runTest = async () => {
    setBusy('test')
    setTest(null)
    try {
      setTest(await api.testCluster(payload()))
    } catch (e) {
      setTest({ ok: false, error: errMsg(e), brokers: 0, clusterId: '', version: '', latencyMs: 0 })
    } finally {
      setBusy('')
    }
  }
  const save = async () => {
    setBusy('save')
    setErr('')
    try {
      const p = payload()
      onSaved(p.id ? await api.updateCluster(p) : await api.createCluster(p))
    } catch (e) {
      setErr(errMsg(e))
    } finally {
      setBusy('')
    }
  }

  return (
    <Modal
      title={c.id ? `Edit ${initial.name}` : 'Add cluster'}
      onClose={onClose}
      wide
      footer={
        <>
          <button className="btn" onClick={runTest} disabled={!!busy}>{busy === 'test' ? 'Testing…' : 'Test connection'}</button>
          <span className="spacer" />
          <button className="btn" onClick={onClose}>Cancel</button>
          <button className="btn btn-primary" onClick={save} disabled={!!busy}>{busy === 'save' ? 'Saving…' : 'Save'}</button>
        </>
      }
    >
      <div className="form-grid">
        <label className="field">
          <span>Name</span>
          <input autoFocus value={c.name} onChange={(e) => set('name', e.target.value)} placeholder="e.g. Production" />
        </label>
        <div className="field">
          <span>Color</span>
          <div className="colors">
            {COLORS.map((col) => (
              <button
                key={col}
                className={`color-dot ${c.color === col ? 'color-dot-on' : ''}`}
                style={{ background: col }}
                onClick={() => set('color', col)}
                aria-label={col}
              />
            ))}
          </div>
        </div>
        <label className="field span-2">
          <span>Bootstrap servers</span>
          <textarea rows={2} className="mono" value={servers} onChange={(e) => setServers(e.target.value)} placeholder="broker1:9092, broker2:9092" />
          <small>Separate multiple servers with commas or new lines.</small>
        </label>
        <label className="field">
          <span>Security protocol</span>
          <select value={c.security} onChange={(e) => set('security', e.target.value as Cluster['security'])}>
            <option value="PLAINTEXT">PLAINTEXT (no encryption, no auth)</option>
            <option value="SSL">SSL (TLS, optional client certificate)</option>
            <option value="SASL_PLAINTEXT">SASL_PLAINTEXT (username/password, no TLS)</option>
            <option value="SASL_SSL">SASL_SSL (username/password over TLS)</option>
          </select>
        </label>
        <label className="field checkbox-field">
          <input type="checkbox" checked={c.readOnly} onChange={(e) => set('readOnly', e.target.checked)} />
          <span>Read-only mode (block produce, delete, reset and config changes)</span>
        </label>
        <label className="field">
          <span>Max read speed when browsing / searching (MB/s)</span>
          <input
            type="number"
            min={1}
            max={200}
            value={c.maxReadMBps || 10}
            onChange={(e) => set('maxReadMBps', Math.min(200, Math.max(1, Number(e.target.value) || 10)))}
          />
          <small>Caps the load this app puts on the brokers. 10 MB/s is a small fraction of what a broker serves.</small>
        </label>
      </div>

      <details className="hint">
        <summary>Not sure which settings to use? (Offset Explorer)</summary>
        <p>
          In Offset Explorer, right-click the connection → <b>Properties</b>. The <b>Security</b> tab shows the type (Plaintext, SSL, SASL
          Plaintext, SASL SSL). For SASL, the <b>JAAS Config</b> in the <b>Advanced</b> tab names the mechanism: <code>PlainLoginModule</code> → PLAIN,{' '}
          <code>ScramLoginModule</code> → SCRAM (check <code>sasl.mechanism</code> for SHA-256 or SHA-512). <code>Krb5LoginModule</code> (Kerberos) is
          not supported yet.
        </p>
      </details>

      {sasl && (
        <fieldset className="form-section">
          <legend>SASL authentication</legend>
          <div className="form-grid">
            <label className="field">
              <span>Mechanism</span>
              <select value={c.sasl.mechanism} onChange={(e) => set('sasl', { ...c.sasl, mechanism: e.target.value as Cluster['sasl']['mechanism'] })}>
                <option value="PLAIN">PLAIN</option>
                <option value="SCRAM-SHA-256">SCRAM-SHA-256</option>
                <option value="SCRAM-SHA-512">SCRAM-SHA-512</option>
              </select>
            </label>
            <span />
            <label className="field">
              <span>Username</span>
              <input value={c.sasl.username} onChange={(e) => set('sasl', { ...c.sasl, username: e.target.value })} autoComplete="off" />
            </label>
            <label className="field">
              <span>Password</span>
              <input
                type="password"
                autoComplete="new-password"
                value={c.sasl.password ?? ''}
                placeholder={c.sasl.passwordSet ? '•••••••• (saved — leave blank to keep)' : ''}
                onChange={(e) => set('sasl', { ...c.sasl, password: e.target.value === '' && c.sasl.passwordSet ? null : e.target.value })}
              />
            </label>
          </div>
        </fieldset>
      )}

      {tls && (
        <fieldset className="form-section">
          <legend>TLS</legend>
          <p className="muted small">
            Leave the CA empty to use the Windows certificate store. Paths can be relative to the folder of kafkaclient.exe, so you can keep
            certificates next to it.
          </p>
          <div className="form-grid">
            <label className="field">
              <span>CA certificate file (PEM)</span>
              <input className="mono" value={c.tls.caFile} onChange={(e) => set('tls', { ...c.tls, caFile: e.target.value })} placeholder="certs\ca.pem" />
            </label>
            <label className="field">
              <span>…or paste CA PEM</span>
              <textarea rows={2} className="mono" value={c.tls.caPem} onChange={(e) => set('tls', { ...c.tls, caPem: e.target.value })} placeholder="-----BEGIN CERTIFICATE-----" />
            </label>
            <label className="field">
              <span>Client certificate file (mTLS, optional)</span>
              <input className="mono" value={c.tls.certFile} onChange={(e) => set('tls', { ...c.tls, certFile: e.target.value })} />
            </label>
            <label className="field">
              <span>…or paste client certificate PEM</span>
              <textarea rows={2} className="mono" value={c.tls.certPem} onChange={(e) => set('tls', { ...c.tls, certPem: e.target.value })} />
            </label>
            <label className="field">
              <span>Client key file (optional)</span>
              <input className="mono" value={c.tls.keyFile} onChange={(e) => set('tls', { ...c.tls, keyFile: e.target.value })} />
            </label>
            <label className="field">
              <span>…or paste client key PEM (stored encrypted)</span>
              <textarea
                rows={2}
                className="mono"
                value={c.tls.keyPem ?? ''}
                placeholder={c.tls.keyPemSet ? '(saved — leave blank to keep)' : '-----BEGIN PRIVATE KEY-----'}
                onChange={(e) => set('tls', { ...c.tls, keyPem: e.target.value === '' && c.tls.keyPemSet ? null : e.target.value })}
              />
            </label>
            <label className="field checkbox-field span-2">
              <input type="checkbox" checked={c.tls.insecureSkipVerify} onChange={(e) => set('tls', { ...c.tls, insecureSkipVerify: e.target.checked })} />
              <span>Skip certificate verification (insecure, for testing only)</span>
            </label>
          </div>
        </fieldset>
      )}

      {test && (
        <div className={test.ok ? 'ok-box' : 'error-box'}>
          {test.ok ? (
            <>
              Connected in {test.latencyMs} ms · {test.brokers} broker(s){test.version && ` · Kafka ${test.version}`}
              {test.clusterId && ` · cluster ${test.clusterId}`}
            </>
          ) : (
            <>Connection failed: {test.error}</>
          )}
        </div>
      )}
      {err && <div className="error-box">{err}</div>}
    </Modal>
  )
}
