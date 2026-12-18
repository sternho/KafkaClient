import { useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { useClusters } from '../App'
import { api, type Cluster, type Mechanism, type SecretKey, type TestResult } from '../api'
import { Badge, Confirm, Modal, useToast } from '../components/ui'
import { errMsg, useLoad } from '../util'

const COLORS = ['#2563eb', '#16a34a', '#d97706', '#dc2626', '#7c3aed', '#0891b2', '#475569']

function emptyCluster(): Cluster {
  return {
    id: '',
    name: '',
    bootstrapServers: [],
    security: 'PLAINTEXT',
    sasl: {
      mechanism: 'SCRAM-SHA-512',
      username: '',
      oauth: { mode: 'clientCredentials', tokenUrl: '', clientId: '', scope: '', extensions: null },
      aws: { mode: 'default', profile: '', accessKeyId: '' },
    },
    tls: { caFile: '', certFile: '', keyFile: '', caPem: '', certPem: '', insecureSkipVerify: false },
    schemaRegistry: { url: '', username: '', useClusterTls: false, insecureSkipVerify: false },
    // Safe by default: writes must be enabled explicitly per cluster.
    readOnly: true,
    color: COLORS[0],
    maxReadMBps: 10,
    secrets: {},
  }
}

/** Fills fields older configs may lack. */
function normalize(c: Cluster): Cluster {
  const e = emptyCluster()
  return {
    ...e,
    ...c,
    sasl: { ...e.sasl, ...c.sasl, oauth: { ...e.sasl.oauth, ...c.sasl?.oauth }, aws: { ...e.sasl.aws, ...c.sasl?.aws } },
    tls: { ...e.tls, ...c.tls },
    schemaRegistry: { ...e.schemaRegistry, ...c.schemaRegistry },
    secrets: {},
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
                {c.sasl.mechanism}
                {c.sasl.username && ` · ${c.sasl.username}`}
              </div>
            )}
            {c.schemaRegistry?.url && <div className="muted small">Schema Registry: {c.schemaRegistry.url}</div>}
            <div className="card-actions">
              <button className="btn btn-primary btn-sm" onClick={() => nav(`/c/${c.id}`)}>Open</button>
              <button className="btn btn-sm" onClick={() => setEditing(normalize(c))}>Edit</button>
              <button
                className="btn btn-sm"
                onClick={() => setEditing({ ...normalize(c), id: '', name: c.name + ' (copy)', copySecretsFrom: c.id })}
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

function SecretInput(props: {
  c: Cluster
  k: SecretKey
  onChange: (c: Cluster) => void
  label: string
  multiline?: boolean
  placeholder?: string
}) {
  const { c, k } = props
  const stored = !!c.secretsSet?.[k] && c.secrets?.[k] !== ''
  const value = c.secrets?.[k] ?? ''
  const set = (v: string | null) => props.onChange({ ...c, secrets: { ...c.secrets, [k]: v } })
  const common = {
    className: 'mono',
    value,
    autoComplete: 'new-password',
    placeholder: stored ? '•••••••• (saved — leave blank to keep)' : props.placeholder,
  }
  return (
    <label className="field">
      <span>
        {props.label}
        {stored && (
          <button type="button" className="link-btn" onClick={() => set('')}>
            clear saved
          </button>
        )}
      </span>
      {props.multiline ? (
        <textarea rows={2} {...common} onChange={(e) => set(e.target.value === '' && stored ? null : e.target.value)} />
      ) : (
        <input type="password" {...common} onChange={(e) => set(e.target.value === '' && stored ? null : e.target.value)} />
      )}
    </label>
  )
}

function parseExtensions(s: string): Record<string, string> | null {
  const out: Record<string, string> = {}
  for (const line of s.split(/\n/)) {
    const i = line.indexOf('=')
    if (i > 0) out[line.slice(0, i).trim()] = line.slice(i + 1).trim()
  }
  return Object.keys(out).length ? out : null
}

function ClusterForm({ initial, onClose, onSaved }: { initial: Cluster; onClose: () => void; onSaved: (c: Cluster) => void }) {
  const [c, setC] = useState<Cluster>(initial)
  const [servers, setServers] = useState(initial.bootstrapServers.join('\n'))
  const [ext, setExt] = useState(
    Object.entries(initial.sasl.oauth.extensions ?? {})
      .map(([k, v]) => `${k}=${v}`)
      .join('\n'),
  )
  const [test, setTest] = useState<TestResult | null>(null)
  const [busy, setBusy] = useState<'' | 'test' | 'save'>('')
  const [err, setErr] = useState('')
  const sasl = c.security === 'SASL_PLAINTEXT' || c.security === 'SASL_SSL'
  const tls = c.security === 'SSL' || c.security === 'SASL_SSL'
  const mech = c.sasl.mechanism

  const payload = (): Cluster => ({
    ...c,
    bootstrapServers: servers.split(/[\s,;]+/).map((s) => s.trim()).filter(Boolean),
    sasl: { ...c.sasl, oauth: { ...c.sasl.oauth, extensions: parseExtensions(ext) } },
  })
  const set = <K extends keyof Cluster>(k: K, v: Cluster[K]) => setC({ ...c, [k]: v })
  const setSasl = (v: Partial<Cluster['sasl']>) => setC({ ...c, sasl: { ...c.sasl, ...v } })
  const setOAuth = (v: Partial<Cluster['sasl']['oauth']>) => setSasl({ oauth: { ...c.sasl.oauth, ...v } })
  const setAws = (v: Partial<Cluster['sasl']['aws']>) => setSasl({ aws: { ...c.sasl.aws, ...v } })
  const setSR = (v: Partial<Cluster['schemaRegistry']>) => set('schemaRegistry', { ...c.schemaRegistry, ...v })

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
            <option value="SASL_PLAINTEXT">SASL_PLAINTEXT (SASL auth, no TLS)</option>
            <option value="SASL_SSL">SASL_SSL (SASL auth over TLS)</option>
          </select>
        </label>
        <label className="field checkbox-field">
          <input type="checkbox" checked={c.readOnly} onChange={(e) => set('readOnly', e.target.checked)} />
          <span>Read-only mode (block produce, delete, reset, ACL, schema and config changes)</span>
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
          <code>ScramLoginModule</code> → SCRAM (check <code>sasl.mechanism</code> for SHA-256 or SHA-512), <code>OAuthBearerLoginModule</code> →
          OAUTHBEARER, <code>IAMLoginModule</code> → AWS_MSK_IAM. <code>Krb5LoginModule</code> (Kerberos) is not supported.
        </p>
      </details>

      {sasl && (
        <fieldset className="form-section">
          <legend>SASL authentication</legend>
          <div className="form-grid">
            <label className="field">
              <span>Mechanism</span>
              <select value={mech} onChange={(e) => setSasl({ mechanism: e.target.value as Mechanism })}>
                <option value="PLAIN">PLAIN</option>
                <option value="SCRAM-SHA-256">SCRAM-SHA-256</option>
                <option value="SCRAM-SHA-512">SCRAM-SHA-512</option>
                <option value="OAUTHBEARER">OAUTHBEARER (OAuth 2 / OIDC)</option>
                <option value="AWS_MSK_IAM">AWS_MSK_IAM (Amazon MSK)</option>
              </select>
            </label>
            <span />
            {(mech === 'PLAIN' || mech.startsWith('SCRAM')) && (
              <>
                <label className="field">
                  <span>Username</span>
                  <input value={c.sasl.username} onChange={(e) => setSasl({ username: e.target.value })} autoComplete="off" />
                </label>
                <SecretInput c={c} k="sasl.password" onChange={setC} label="Password" />
              </>
            )}
            {mech === 'OAUTHBEARER' && (
              <>
                <label className="field span-2">
                  <span>Token source</span>
                  <select value={c.sasl.oauth.mode || 'clientCredentials'} onChange={(e) => setOAuth({ mode: e.target.value as 'static' })}>
                    <option value="clientCredentials">Client credentials (fetch tokens from your identity provider)</option>
                    <option value="static">Fixed token (paste a token; it will expire)</option>
                  </select>
                </label>
                {c.sasl.oauth.mode === 'static' ? (
                  <div className="span-2">
                    <SecretInput c={c} k="sasl.oauth.token" onChange={setC} label="Token" multiline />
                  </div>
                ) : (
                  <>
                    <label className="field span-2">
                      <span>Token endpoint URL</span>
                      <input className="mono" value={c.sasl.oauth.tokenUrl} onChange={(e) => setOAuth({ tokenUrl: e.target.value })} placeholder="https://login.example.com/oauth2/token" />
                    </label>
                    <label className="field">
                      <span>Client ID</span>
                      <input className="mono" value={c.sasl.oauth.clientId} onChange={(e) => setOAuth({ clientId: e.target.value })} />
                    </label>
                    <SecretInput c={c} k="sasl.oauth.clientSecret" onChange={setC} label="Client secret" />
                    <label className="field">
                      <span>Scope (optional)</span>
                      <input className="mono" value={c.sasl.oauth.scope} onChange={(e) => setOAuth({ scope: e.target.value })} />
                    </label>
                  </>
                )}
                <label className="field">
                  <span>SASL extensions (optional, one key=value per line)</span>
                  <textarea rows={2} className="mono" value={ext} onChange={(e) => setExt(e.target.value)} placeholder={'logicalCluster=lkc-abc123\nidentityPoolId=pool-xyz'} />
                </label>
              </>
            )}
            {mech === 'AWS_MSK_IAM' && (
              <>
                {c.security !== 'SASL_SSL' && <div className="warn-box span-2">AWS_MSK_IAM needs the SASL_SSL security protocol (MSK IAM listeners use port 9098).</div>}
                <label className="field span-2">
                  <span>AWS credentials</span>
                  <select value={c.sasl.aws.mode || 'default'} onChange={(e) => setAws({ mode: e.target.value as 'default' })}>
                    <option value="default">AWS default credentials (environment, ~/.aws profile incl. SSO, instance role)</option>
                    <option value="static">Access key</option>
                  </select>
                </label>
                {c.sasl.aws.mode === 'static' ? (
                  <>
                    <label className="field">
                      <span>Access key ID</span>
                      <input className="mono" value={c.sasl.aws.accessKeyId} onChange={(e) => setAws({ accessKeyId: e.target.value })} />
                    </label>
                    <SecretInput c={c} k="sasl.aws.secretAccessKey" onChange={setC} label="Secret access key" />
                    <SecretInput c={c} k="sasl.aws.sessionToken" onChange={setC} label="Session token (optional)" multiline />
                  </>
                ) : (
                  <label className="field">
                    <span>Profile (optional)</span>
                    <input className="mono" value={c.sasl.aws.profile} onChange={(e) => setAws({ profile: e.target.value })} placeholder="default" />
                    <small>For SSO profiles, run <code>aws sso login --profile …</code> first.</small>
                  </label>
                )}
              </>
            )}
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
              <input className="mono" value={c.tls.caFile} onChange={(e) => set('tls', { ...c.tls, caFile: e.target.value })} placeholder="certs\\ca.pem" />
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
            <SecretInput c={c} k="tls.keyPem" onChange={setC} label="…or paste client key PEM (stored encrypted)" multiline placeholder="-----BEGIN PRIVATE KEY-----" />
            <label className="field checkbox-field span-2">
              <input type="checkbox" checked={c.tls.insecureSkipVerify} onChange={(e) => set('tls', { ...c.tls, insecureSkipVerify: e.target.checked })} />
              <span>Skip certificate verification (insecure, for testing only)</span>
            </label>
          </div>
        </fieldset>
      )}

      <details className="form-section-details" open={!!c.schemaRegistry.url}>
        <summary>Schema Registry (optional)</summary>
        <div className="form-grid">
          <label className="field span-2">
            <span>URL</span>
            <input className="mono" value={c.schemaRegistry.url} onChange={(e) => setSR({ url: e.target.value.trim() })} placeholder="https://schema-registry.example.com:8081" />
            <small>Used to decode Avro / Protobuf / JSON Schema messages and to browse schemas. Schemas are cached, so the registry is asked once per schema.</small>
          </label>
          <label className="field">
            <span>Username (basic auth, optional)</span>
            <input className="mono" value={c.schemaRegistry.username} onChange={(e) => setSR({ username: e.target.value })} autoComplete="off" />
          </label>
          <SecretInput c={c} k="schemaRegistry.password" onChange={setC} label="Password" />
          <SecretInput c={c} k="schemaRegistry.token" onChange={setC} label="…or bearer token" />
          <span />
          {tls && (
            <label className="field checkbox-field">
              <input type="checkbox" checked={c.schemaRegistry.useClusterTls} onChange={(e) => setSR({ useClusterTls: e.target.checked })} />
              <span>Use the cluster's TLS CA and client certificate</span>
            </label>
          )}
          <label className="field checkbox-field">
            <input type="checkbox" checked={c.schemaRegistry.insecureSkipVerify} onChange={(e) => setSR({ insecureSkipVerify: e.target.checked })} />
            <span>Skip certificate verification (insecure)</span>
          </label>
        </div>
      </details>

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
      {test?.schemaRegistry && (
        <div className={test.schemaRegistry.ok ? 'ok-box' : 'error-box'}>
          {test.schemaRegistry.ok ? <>Schema Registry OK · {test.schemaRegistry.subjects} subject(s)</> : <>Schema Registry: {test.schemaRegistry.error}</>}
        </div>
      )}
      {err && <div className="error-box">{err}</div>}
    </Modal>
  )
}
