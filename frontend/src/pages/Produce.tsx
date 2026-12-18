import { useState } from 'react'
import { api, type Cluster, type Format, type ProduceResult, type SchemaRef, type Template } from '../api'
import { Badge, CodeView, useToast } from '../components/ui'
import { errMsg, prettyJson, useLoad } from '../util'

const FORMATS: Format[] = ['string', 'json', 'hex', 'base64', 'int32', 'int64', 'null']

/** Picks a Schema Registry subject/version (and Protobuf message). */
function SchemaPicker(props: { clusterId: string; value: SchemaRef; onChange: (v: SchemaRef) => void; subjects: string[] }) {
  const { value, onChange } = props
  const info = useLoad(
    () => (value.subject ? api.subjectVersion(props.clusterId, value.subject, value.version || 'latest') : Promise.resolve(undefined)),
    [props.clusterId, value.subject, value.version],
  )
  const listId = `subjects-${props.clusterId}`
  return (
    <div className="schema-picker">
      <div className="row">
        <input className="mono grow" list={listId} placeholder="subject" value={value.subject} onChange={(e) => onChange({ ...value, subject: e.target.value })} />
        <datalist id={listId}>
          {props.subjects.map((s) => <option key={s} value={s} />)}
        </datalist>
        <input className="mono" style={{ width: 90 }} placeholder="latest" value={value.version} onChange={(e) => onChange({ ...value, version: e.target.value })} title="Version (latest or a number)" />
        {info.data?.messages && info.data.messages.length > 0 && (
          <select value={value.message} onChange={(e) => onChange({ ...value, message: e.target.value })} title="Protobuf message">
            {info.data.messages.map((m, i) => (
              <option key={m} value={i === 0 ? '' : m}>{m}</option>
            ))}
          </select>
        )}
      </div>
      {value.subject && info.error && <div className="small lag">{info.error}</div>}
      {info.data && (
        <details className="small">
          <summary>
            {info.data.schemaType === 'JSON' ? 'JSON Schema' : info.data.schemaType} · id {info.data.schema.id} · v{info.data.schema.version} — view schema
          </summary>
          <CodeView text={info.data.schema.schema} json={info.data.schemaType !== 'PROTOBUF'} />
        </details>
      )}
    </div>
  )
}

export default function Produce({ cluster, topic, partitions, onProduced }: { cluster: Cluster; topic: string; partitions: number; onProduced: () => void }) {
  const [key, setKey] = useState('')
  const [keyFormat, setKeyFormat] = useState<Format>('string')
  const [value, setValue] = useState('{\n  \n}')
  const [valueFormat, setValueFormat] = useState<Format>('json')
  const [headers, setHeaders] = useState<{ key: string; value: string }[]>([])
  const [partition, setPartition] = useState(-1)
  const [count, setCount] = useState(1)
  const [interpolate, setInterpolate] = useState(false)
  const [busy, setBusy] = useState(false)
  const [result, setResult] = useState<ProduceResult | null>(null)
  const [error, setError] = useState('')
  const tpl = useLoad(() => api.templates(), [])
  const [tplId, setTplId] = useState('')
  const toast = useToast()
  const hasRegistry = !!cluster.schemaRegistry?.url
  const formats: Format[] = hasRegistry ? ['schema', ...FORMATS] : FORMATS
  const [keySchema, setKeySchema] = useState<SchemaRef>({ subject: `${topic}-key`, version: '', message: '' })
  const [valueSchema, setValueSchema] = useState<SchemaRef>({ subject: `${topic}-value`, version: '', message: '' })
  const subjects = useLoad(() => (hasRegistry ? api.subjects(cluster.id).then((s) => s.map((x) => x.subject)) : Promise.resolve([] as string[])), [cluster.id, hasRegistry])

  const send = async () => {
    setBusy(true)
    setError('')
    setResult(null)
    try {
      const r = await api.produce(cluster.id, topic, {
        key: keyFormat === 'null' || key === '' ? null : key,
        keyFormat,
        keySchema: keyFormat === 'schema' ? keySchema : null,
        valueSchema: valueFormat === 'schema' ? valueSchema : null,
        value: valueFormat === 'null' ? null : value,
        valueFormat,
        headers: headers.filter((h) => h.key),
        partition,
        count,
        interpolate,
      })
      setResult(r)
      toast('ok', `Sent ${r.count} message${r.count === 1 ? '' : 's'}`)
      onProduced()
    } catch (e) {
      setError(errMsg(e))
    } finally {
      setBusy(false)
    }
  }

  const load = (id: string) => {
    setTplId(id)
    const t = tpl.data?.find((x) => x.id === id)
    if (!t) return
    setKey(t.key)
    setKeyFormat(t.keyFormat || 'string')
    setValue(t.value)
    setValueFormat(t.valueFormat || 'string')
    setHeaders(t.headers ?? [])
    if (t.keySchema) setKeySchema({ subject: t.keySchema.subject, version: t.keySchema.version ?? '', message: t.keySchema.message ?? '' })
    if (t.valueSchema) setValueSchema({ subject: t.valueSchema.subject, version: t.valueSchema.version ?? '', message: t.valueSchema.message ?? '' })
  }
  const saveTemplate = async (asNew: boolean) => {
    const existing = tpl.data?.find((x) => x.id === tplId)
    const name = asNew || !existing ? prompt('Template name', existing?.name ?? '') : existing.name
    if (!name) return
    try {
      const t: Template = {
        id: asNew ? '' : tplId, name, topic, key, keyFormat, value, valueFormat, headers,
        keySchema: keyFormat === 'schema' ? keySchema : null,
        valueSchema: valueFormat === 'schema' ? valueSchema : null,
      }
      const saved = await api.saveTemplate(t)
      await tpl.reload()
      setTplId(saved.id)
      toast('ok', `Saved template ${name}`)
    } catch (e) {
      toast('err', errMsg(e))
    }
  }

  if (cluster.readOnly) return <div className="warn-box">This cluster is in read-only mode. Producing is disabled.</div>

  return (
    <div className="produce">
      <div className="toolbar">
        <label className="field-inline">
          Template
          <select value={tplId} onChange={(e) => load(e.target.value)}>
            <option value="">— none —</option>
            {tpl.data?.map((t) => (
              <option key={t.id} value={t.id}>
                {t.name}
                {t.topic && t.topic !== topic ? ` (${t.topic})` : ''}
              </option>
            ))}
          </select>
        </label>
        <button className="btn btn-sm" onClick={() => saveTemplate(false)} disabled={!tplId}>Save</button>
        <button className="btn btn-sm" onClick={() => saveTemplate(true)}>Save as new…</button>
        {tplId && (
          <button
            className="btn btn-sm btn-danger-ghost"
            onClick={async () => {
              if (!confirm('Delete this template?')) return
              await api.deleteTemplate(tplId)
              setTplId('')
              await tpl.reload()
            }}
          >
            Delete template
          </button>
        )}
      </div>

      <div className="produce-grid">
        <div className="field">
          <div className="field-head">
            <span>Key</span>
            <select value={keyFormat} onChange={(e) => setKeyFormat(e.target.value as Format)}>
              {formats.map((f) => <option key={f}>{f}</option>)}
            </select>
          </div>
          {keyFormat === 'schema' && <SchemaPicker clusterId={cluster.id} value={keySchema} onChange={setKeySchema} subjects={subjects.data ?? []} />}
          <input className="mono" value={key} disabled={keyFormat === 'null'} onChange={(e) => setKey(e.target.value)} placeholder={keyFormat === 'schema' ? 'key as JSON' : 'empty = null key'} />
        </div>
        <label className="field">
          <span>Partition</span>
          <select value={partition} onChange={(e) => setPartition(Number(e.target.value))}>
            <option value={-1}>Automatic (by key hash)</option>
            {Array.from({ length: partitions }, (_, i) => (
              <option key={i} value={i}>
                {i}
              </option>
            ))}
          </select>
        </label>
      </div>

      <div className="field">
        <div className="field-head">
          <span>Value</span>
          <select value={valueFormat} onChange={(e) => setValueFormat(e.target.value as Format)}>
            {formats.map((f) => <option key={f}>{f}</option>)}
          </select>
          {(valueFormat === 'json' || valueFormat === 'schema') && <button className="btn btn-sm" onClick={() => setValue(prettyJson(value))}>Format JSON</button>}
          {valueFormat === 'null' && <Badge kind="warn">tombstone (null value)</Badge>}
        </div>
        {valueFormat === 'schema' && (
          <>
            <SchemaPicker clusterId={cluster.id} value={valueSchema} onChange={setValueSchema} subjects={subjects.data ?? []} />
            <small className="muted">Write the value as JSON; it is serialized with the registered schema (Avro / Protobuf / JSON Schema). The schema is never registered or changed from here.</small>
          </>
        )}
        <textarea className="mono value-editor" rows={14} value={value} disabled={valueFormat === 'null'} onChange={(e) => setValue(e.target.value)} spellCheck={false} />
      </div>

      <div className="field">
        <span>Headers</span>
        {headers.map((h, i) => (
          <div className="row" key={i}>
            <input className="mono grow" placeholder="name" value={h.key} onChange={(e) => setHeaders(headers.map((x, j) => (j === i ? { ...x, key: e.target.value } : x)))} />
            <input className="mono grow" placeholder="value" value={h.value} onChange={(e) => setHeaders(headers.map((x, j) => (j === i ? { ...x, value: e.target.value } : x)))} />
            <button className="btn-icon" onClick={() => setHeaders(headers.filter((_, j) => j !== i))}>×</button>
          </div>
        ))}
        <div>
          <button className="btn btn-sm" onClick={() => setHeaders([...headers, { key: '', value: '' }])}>+ Add header</button>
        </div>
      </div>

      <div className="toolbar">
        <label className="field-inline">
          Send
          <input type="number" min={1} max={100000} value={count} onChange={(e) => setCount(Math.max(1, Number(e.target.value)))} style={{ width: 100 }} />
          time(s)
        </label>
        <label className="check" title="Replace {{i}} (0,1,2…), {{uuid}}, {{now}} (epoch ms) and {{random}} in key, value and headers">
          <input type="checkbox" checked={interpolate} onChange={(e) => setInterpolate(e.target.checked)} /> Replace placeholders <code>{'{{i}} {{uuid}} {{now}} {{random}}'}</code>
        </label>
        <span className="spacer" />
        <button className="btn btn-primary" onClick={send} disabled={busy}>{busy ? 'Sending…' : 'Send'}</button>
      </div>
      {error && <div className="error-box">{error}</div>}
      {result && (
        <div className="ok-box">
          Sent {result.count} message{result.count === 1 ? '' : 's'} in {result.elapsedMs} ms.
          {result.records && result.records.length <= 10 && (
            <> {result.records.map((r) => `partition ${r.partition} @ offset ${r.offset}`).join(', ')}</>
          )}
        </div>
      )}
    </div>
  )
}
