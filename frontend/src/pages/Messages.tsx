import { useEffect, useMemo, useRef, useState } from 'react'
import {
  consumeStream, type ConsumeEvent, type ConsumeReq, type Filter, type FilterField, type FilterOp, type Format, type Message, type StartMode,
} from '../api'
import { Badge, CodeView, CopyButton, ErrorBox, Tabs } from '../components/ui'
import { csvCell, download, errMsg, fmtNum, fmtTime, fromLocalInput, prettyJson, toLocalInput } from '../util'

const FORMATS: Format[] = ['auto', 'schema', 'string', 'json', 'hex', 'base64', 'int32', 'int64']
const OPS: { op: FilterOp; label: string }[] = [
  { op: 'contains', label: 'contains' },
  { op: 'notContains', label: 'does not contain' },
  { op: 'equals', label: 'equals' },
  { op: 'notEquals', label: 'not equals' },
  { op: 'regex', label: 'matches regex' },
  { op: 'notRegex', label: 'not matches regex' },
  { op: 'jsonEquals', label: 'JSON field equals' },
  { op: 'jsonContains', label: 'JSON field contains' },
  { op: 'exists', label: 'exists' },
  { op: 'notExists', label: 'does not exist' },
]
const LIVE_CAP = 10000
const PAGE = 200

const newFilter = (): Filter => ({ field: 'value', header: '', op: 'contains', path: '', value: '', caseSensitive: false })

interface Stats {
  scanned: number
  matched: number
  elapsedMs: number
  total: number
  reason: string
}

const REASONS: Record<string, string> = {
  end: 'Reached the end of the selected range',
  limit: 'Reached the message limit',
  maxScan: 'Reached the scan limit',
  timeout: 'Stopped after 30 minutes (session limit, to protect the brokers)',
  stopped: 'Stopped',
}

/** Results and settings per cluster+topic, kept while the app is open so
 * switching tabs or pages does not lose a search. */
interface Saved {
  start: StartMode
  offset: string
  fromTime: string
  toTime: string
  parts: string
  limit: string
  maxScan: string
  live: boolean
  keyFormat: Format
  valueFormat: Format
  search: string
  filters: Filter[]
  mode: 'and' | 'or'
  keyHint: boolean
  showFilters: boolean
  msgs: Message[]
  stats: Stats | null
  error: string
  newestFirst: boolean
}
const saved = new Map<string, Saved>()

export default function Messages({ clusterId, topic, partitions }: { clusterId: string; topic: string; partitions: number }) {
  const prev = saved.get(`${clusterId}/${topic}`)
  const [start, setStart] = useState<StartMode>(prev?.start ?? 'lastN')
  const [offset, setOffset] = useState(prev?.offset ?? '0')
  const [fromTime, setFromTime] = useState(prev?.fromTime ?? toLocalInput(Date.now() - 3600_000))
  const [toTime, setToTime] = useState(prev?.toTime ?? '')
  const [parts, setParts] = useState(prev?.parts ?? '')
  const [limit, setLimit] = useState(prev?.limit ?? '100')
  const [maxScan, setMaxScan] = useState(prev?.maxScan ?? '')
  const [live, setLive] = useState(prev?.live ?? false)
  const [keyFormat, setKeyFormat] = useState<Format>(prev?.keyFormat ?? 'auto')
  const [valueFormat, setValueFormat] = useState<Format>(prev?.valueFormat ?? 'auto')
  const [search, setSearch] = useState(prev?.search ?? '')
  const [filters, setFilters] = useState<Filter[]>(prev?.filters ?? [])
  const [mode, setMode] = useState<'and' | 'or'>(prev?.mode ?? 'and')
  const [keyHint, setKeyHint] = useState(prev?.keyHint ?? false)
  const [showFilters, setShowFilters] = useState(prev?.showFilters ?? false)

  const [msgs, setMsgs] = useState<Message[]>(prev?.msgs ?? [])
  const [stats, setStats] = useState<Stats | null>(prev?.stats ?? null)
  const [running, setRunning] = useState(false)
  const [error, setError] = useState(prev?.error ?? '')
  const [selected, setSelected] = useState<Message | null>(null)
  const [newestFirst, setNewestFirst] = useState(prev?.newestFirst ?? true)
  const [page, setPage] = useState(0)
  const abort = useRef<AbortController | null>(null)
  const buffer = useRef<Message[]>([])

  const snapshot: Saved = {
    start, offset, fromTime, toTime, parts, limit, maxScan, live, keyFormat, valueFormat, search, filters, mode, keyHint, showFilters,
    msgs, stats: stats && running ? { ...stats, reason: stats.reason || 'stopped' } : stats, error, newestFirst,
  }
  useEffect(() => {
    saved.set(`${clusterId}/${topic}`, snapshot)
  })

  useEffect(() => () => abort.current?.abort(), [])

  // The conditions actually sent; any of them makes this a search.
  const activeFilterList = useMemo(() => {
    const fs = filters.filter((f) => f.op === 'exists' || f.op === 'notExists' || f.value !== '')
    if (search.trim()) fs.push({ ...newFilter(), field: 'any', value: search.trim() })
    return fs
  }, [filters, search])
  const isSearch = activeFilterList.length > 0
  // A search must read a bounded date/time range (except filtering only new
  // live messages, which reads no history). The server enforces this too.
  const rangeRequired = isSearch && start !== 'latest'

  useEffect(() => {
    if (!isSearch) return
    if (start !== 'timestamp' && start !== 'latest') setStart('timestamp')
    setLive(false)
    setToTime((t) => t || toLocalInput(Date.now()))
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [isSearch])

  const setRange = (ms: number) => {
    const now = Date.now()
    setStart('timestamp')
    setFromTime(toLocalInput(now - ms))
    setToTime(toLocalInput(now))
    setError('')
  }

  const rangeError = (): string => {
    if (!rangeRequired) return ''
    if (start !== 'timestamp') return 'A search needs a date/time range: choose "Date / time" in Start from.'
    const from = fromLocalInput(fromTime)
    const to = fromLocalInput(toTime)
    if (!from || !to) return 'A search needs a date/time range: set both From and Until.'
    if (to <= from) return 'Until must be after From.'
    return ''
  }

  const buildReq = (): ConsumeReq => {
    const fs = activeFilterList
    return {
      start,
      offset: Number(offset) || 0,
      timestamp: fromLocalInput(fromTime),
      endTimestamp: fromLocalInput(toTime),
      partitions: parts.split(/[\s,]+/).filter(Boolean).map(Number).filter((n) => !isNaN(n)),
      limit: Math.max(1, Number(limit) || 100),
      maxScan: Number(maxScan) || 0,
      live: live || start === 'latest',
      keyFormat,
      valueFormat,
      filters: { mode, filters: fs },
      keyPartitionHint: keyHint,
    }
  }

  const run = async () => {
    const rErr = rangeError()
    if (rErr) {
      setError(rErr)
      return
    }
    abort.current?.abort()
    const ac = new AbortController()
    abort.current = ac
    setMsgs([])
    buffer.current = []
    setSelected(null)
    setPage(0)
    setError('')
    setStats({ scanned: 0, matched: 0, elapsedMs: 0, total: 0, reason: '' })
    setRunning(true)
    const req = buildReq()
    let total = 0
    const flush = () => {
      if (buffer.current.length === 0) return
      const add = buffer.current
      buffer.current = []
      setMsgs((m) => {
        const next = m.concat(add)
        return req.live && next.length > LIVE_CAP ? next.slice(next.length - LIVE_CAP) : next
      })
    }
    const timer = setInterval(flush, 150)
    try {
      await consumeStream(
        clusterId,
        topic,
        req,
        (e: ConsumeEvent) => {
          if (e.type === 'meta') {
            total = (e.partitions ?? []).reduce((s, p) => s + Math.max(0, p.end - p.start), 0)
            setStats((s) => ({ ...s!, total }))
          } else if (e.type === 'message' && e.message) {
            buffer.current.push(e.message)
          } else if (e.type === 'progress' || e.type === 'done') {
            setStats({ scanned: e.scanned, matched: e.matched, elapsedMs: e.elapsedMs, total, reason: e.reason ?? '' })
          } else if (e.type === 'error') {
            setError(e.error ?? 'unknown error')
          }
        },
        ac.signal,
      )
    } catch (e) {
      if (!ac.signal.aborted) setError(errMsg(e))
    } finally {
      clearInterval(timer)
      flush()
      if (abort.current === ac) {
        setRunning(false)
        if (ac.signal.aborted) setStats((s) => (s ? { ...s, reason: s.reason || 'stopped' } : s))
      }
    }
  }

  const stop = () => {
    abort.current?.abort()
    setRunning(false)
    setStats((s) => (s ? { ...s, reason: s.reason || 'stopped' } : s))
  }

  const sorted = useMemo(() => {
    const out = [...msgs]
    out.sort((a, b) => (a.timestamp - b.timestamp || a.partition - b.partition || a.offset - b.offset) * (newestFirst ? -1 : 1))
    return out
  }, [msgs, newestFirst])
  const pages = Math.max(1, Math.ceil(sorted.length / PAGE))
  const visible = sorted.slice(page * PAGE, page * PAGE + PAGE)

  const exportJson = () =>
    download(
      `${topic}-messages.json`,
      JSON.stringify(
        sorted.map((m) => ({
          partition: m.partition,
          offset: m.offset,
          timestamp: new Date(m.timestamp).toISOString(),
          key: m.key.null ? null : m.key.text,
          value: m.value.null ? null : m.value.format === 'json' ? safeParse(m.value.text) : m.value.text,
          headers: Object.fromEntries(m.headers.map((h) => [h.key, h.value])),
        })),
        null,
        2,
      ),
      'application/json',
    )
  const exportCsv = () => {
    const rows = [['partition', 'offset', 'timestamp', 'key', 'value', 'headers'].join(',')]
    for (const m of sorted)
      rows.push(
        [m.partition, m.offset, new Date(m.timestamp).toISOString(), m.key.null ? '' : m.key.text, m.value.null ? '' : m.value.text, JSON.stringify(m.headers)]
          .map((x) => csvCell(String(x)))
          .join(','),
      )
    download(`${topic}-messages.csv`, rows.join('\n'), 'text/csv')
  }

  const pct = stats && stats.total > 0 && !live && start !== 'latest' ? Math.min(100, (stats.scanned / stats.total) * 100) : null
  const activeFilters = filters.length + (search.trim() ? 1 : 0)

  return (
    <div className="messages">
      <div className="consume-form">
        <label className="field">
          <span>Start from</span>
          <select
            value={start}
            onChange={(e) => {
              const v = e.target.value as StartMode
              if (!isSearch || v === 'timestamp' || v === 'latest') setStart(v)
            }}
          >
            <option value="lastN" disabled={isSearch}>Latest N (per partition)</option>
            <option value="earliest" disabled={isSearch}>Beginning</option>
            <option value="latest">New messages only (live)</option>
            <option value="offset" disabled={isSearch}>Specific offset</option>
            <option value="timestamp">Date / time</option>
          </select>
        </label>
        {start === 'offset' && (
          <label className="field">
            <span>Offset</span>
            <input type="number" min={0} value={offset} onChange={(e) => setOffset(e.target.value)} />
          </label>
        )}
        {start === 'timestamp' && (
          <label className="field">
            <span>From{rangeRequired && <span className="req"> *</span>}</span>
            <input type="datetime-local" step={1} required={rangeRequired} value={fromTime} onChange={(e) => { setFromTime(e.target.value); setError('') }} />
          </label>
        )}
        {start !== 'latest' && (
          <label className="field">
            <span>{rangeRequired ? <>Until<span className="req"> *</span></> : 'Until (optional)'}</span>
            <input type="datetime-local" step={1} required={rangeRequired} value={toTime} onChange={(e) => { setToTime(e.target.value); setError('') }} />
          </label>
        )}
        {start === 'timestamp' && (
          <div className="field range-presets">
            <span>Quick range</span>
            <div className="row">
              <button className="btn btn-sm" onClick={() => setRange(15 * 60_000)}>15 min</button>
              <button className="btn btn-sm" onClick={() => setRange(3600_000)}>1 h</button>
              <button className="btn btn-sm" onClick={() => setRange(24 * 3600_000)}>24 h</button>
            </div>
          </div>
        )}
        <label className="field narrow">
          <span>{start === 'lastN' ? 'N' : 'Max results'}</span>
          <input type="number" min={1} value={limit} onChange={(e) => setLimit(e.target.value)} />
        </label>
        <label className="field narrow">
          <span>Partitions</span>
          <input value={parts} onChange={(e) => setParts(e.target.value)} placeholder={`all (0–${partitions - 1})`} />
        </label>
        <label className="field narrow">
          <span>Key as</span>
          <select value={keyFormat} onChange={(e) => setKeyFormat(e.target.value as Format)}>
            {FORMATS.map((f) => <option key={f}>{f}</option>)}
          </select>
        </label>
        <label className="field narrow">
          <span>Value as</span>
          <select value={valueFormat} onChange={(e) => setValueFormat(e.target.value as Format)}>
            {FORMATS.map((f) => <option key={f}>{f}</option>)}
          </select>
        </label>
        <label className="check">
          <input
            type="checkbox"
            checked={live || start === 'latest'}
            disabled={start === 'latest' || rangeRequired}
            onChange={(e) => setLive(e.target.checked)}
          />{' '}
          Live
        </label>
      </div>

      <div className="search-row">
        <input
          className="search grow"
          placeholder="Search key, value and headers… (press Enter)"
          value={search}
          onChange={(e) => setSearch(e.target.value)}
          onKeyDown={(e) => e.key === 'Enter' && !running && run()}
        />
        <button className={`btn ${showFilters ? 'btn-active' : ''}`} onClick={() => setShowFilters(!showFilters)}>
          Filters{filters.length > 0 && ` (${filters.length})`}
        </button>
        {running ? (
          <button className="btn btn-danger" onClick={stop}>■ Stop</button>
        ) : (
          <button className="btn btn-primary" onClick={run}>▶ Start</button>
        )}
      </div>

      {isSearch && (
        <div className="search-note small muted">
          {rangeRequired
            ? 'Searching: only messages between From and Until are read.'
            : 'Filtering new messages as they arrive (no history is read).'}
        </div>
      )}

      {showFilters && (
        <div className="filters card">
          <div className="filters-head">
            <span>Match</span>
            <select value={mode} onChange={(e) => setMode(e.target.value as 'and' | 'or')}>
              <option value="and">all conditions (AND)</option>
              <option value="or">any condition (OR)</option>
            </select>
            <span className="spacer" />
            <label className="check" title="Only scans the partition the key hashes to with the default Java partitioner (murmur2). Much faster on big topics, but wrong if the producer used a different partitioner (e.g. librdkafka's default).">
              <input type="checkbox" checked={keyHint} onChange={(e) => setKeyHint(e.target.checked)} /> For "key equals" (case-sensitive), scan only the key's partition
            </label>
          </div>
          {filters.map((f, i) => {
            const upd = (p: Partial<Filter>) => setFilters(filters.map((x, j) => (j === i ? { ...x, ...p } : x)))
            const json = f.op === 'jsonEquals' || f.op === 'jsonContains'
            const noValue = f.op === 'exists' || f.op === 'notExists'
            return (
              <div className="filter-row" key={i}>
                <select value={f.field} onChange={(e) => upd({ field: e.target.value as FilterField })}>
                  <option value="value">Value</option>
                  <option value="key">Key</option>
                  <option value="header">Header</option>
                  <option value="any">Any field</option>
                </select>
                {f.field === 'header' && <input placeholder="header name (any)" value={f.header} onChange={(e) => upd({ header: e.target.value })} />}
                <select value={f.op} onChange={(e) => upd({ op: e.target.value as FilterOp, field: e.target.value.startsWith('json') ? 'value' : f.field })}>
                  {OPS.filter((o) => !o.op.startsWith('json') || f.field === 'value').map((o) => (
                    <option key={o.op} value={o.op}>{o.label}</option>
                  ))}
                </select>
                {json && <input className="mono" placeholder="path e.g. user.id or items[0].sku" value={f.path} onChange={(e) => upd({ path: e.target.value })} />}
                {!noValue && <input className="mono grow" placeholder="value" value={f.value} onChange={(e) => upd({ value: e.target.value })} />}
                <label className="check" title="Case sensitive">
                  <input type="checkbox" checked={f.caseSensitive} onChange={(e) => upd({ caseSensitive: e.target.checked })} /> Aa
                </label>
                <button className="btn-icon" onClick={() => setFilters(filters.filter((_, j) => j !== i))} aria-label="Remove filter">×</button>
              </div>
            )
          })}
          <div className="row">
            <button className="btn btn-sm" onClick={() => setFilters([...filters, newFilter()])}>+ Add condition</button>
            <label className="field-inline">
              Stop after scanning
              <input type="number" min={0} value={maxScan} onChange={(e) => setMaxScan(e.target.value)} placeholder="no limit" />
              messages
            </label>
          </div>
          <p className="muted small">
            Filtering runs inside kafkaclient.exe while reading, so only matches are sent to the browser. Kafka cannot filter on the server, so
            every message in the range is still downloaded: narrow the range with a start time, “Until”, or partitions to search large topics faster.
            Reading is throttled to the cluster's max read speed (default 10 MB/s) so searches never put real load on the brokers.
          </p>
        </div>
      )}

      {stats && (
        <div className="consume-status">
          {running && <span className="pulse" />}
          <span>
            Scanned <b>{fmtNum(stats.scanned)}</b>
            {pct !== null && ` of ${fmtNum(stats.total)}`} · Matched <b>{fmtNum(stats.matched)}</b> · {stats.elapsedMs < 1000 ? `${stats.elapsedMs} ms` : `${(stats.elapsedMs / 1000).toFixed(1)} s`}
          </span>
          {activeFilters > 0 && <Badge kind="info">{activeFilters} filter{activeFilters > 1 ? 's' : ''}</Badge>}
          {!running && stats.reason && <span className="muted">{REASONS[stats.reason] ?? stats.reason}</span>}
          {pct !== null && running && (
            <div className="progress">
              <div style={{ width: `${pct}%` }} />
            </div>
          )}
          <span className="spacer" />
          {msgs.length > 0 && (
            <>
              <button className="btn btn-sm" onClick={() => setNewestFirst(!newestFirst)}>{newestFirst ? 'Newest first' : 'Oldest first'}</button>
              <button className="btn btn-sm" onClick={exportJson}>Export JSON</button>
              <button className="btn btn-sm" onClick={exportCsv}>Export CSV</button>
            </>
          )}
        </div>
      )}
      <ErrorBox error={error} />

      <div className={`msg-layout ${selected ? 'with-detail' : ''}`}>
        <div className="msg-table-wrap">
          <table className="table msg-table">
            <thead>
              <tr>
                <th className="num">Partition</th>
                <th className="num">Offset</th>
                <th>Timestamp</th>
                <th>Key</th>
                <th>Value</th>
              </tr>
            </thead>
            <tbody>
              {visible.map((m) => (
                <tr
                  key={`${m.partition}-${m.offset}`}
                  className={`clickable ${selected === m ? 'selected' : ''}`}
                  onClick={() => setSelected(selected === m ? null : m)}
                >
                  <td className="num">{m.partition}</td>
                  <td className="num">{m.offset}</td>
                  <td className="nowrap">{fmtTime(m.timestamp)}</td>
                  <td className="mono cell-key">{m.key.null ? <span className="muted">null</span> : m.key.text}</td>
                  <td className="mono cell-value">{m.value.null ? <span className="muted">null</span> : m.value.text.slice(0, 300)}</td>
                </tr>
              ))}
              {stats && !running && msgs.length === 0 && !error && (
                <tr>
                  <td colSpan={5} className="center muted">No messages found.</td>
                </tr>
              )}
              {!stats && (
                <tr>
                  <td colSpan={5} className="center muted">Press ▶ Start to read messages.</td>
                </tr>
              )}
            </tbody>
          </table>
          {pages > 1 && (
            <div className="pager">
              <button className="btn btn-sm" disabled={page === 0} onClick={() => setPage(page - 1)}>‹ Prev</button>
              <span>
                Page {page + 1} of {pages} ({fmtNum(sorted.length)} messages)
              </span>
              <button className="btn btn-sm" disabled={page >= pages - 1} onClick={() => setPage(page + 1)}>Next ›</button>
            </div>
          )}
        </div>
        {selected && <MessageDetail m={selected} onClose={() => setSelected(null)} />}
      </div>
    </div>
  )
}

function safeParse(s: string): unknown {
  try {
    return JSON.parse(s)
  } catch {
    return s
  }
}

type DTab = 'value' | 'key' | 'headers' | 'meta'

function MessageDetail({ m, onClose }: { m: Message; onClose: () => void }) {
  const [tab, setTab] = useState<DTab>('value')
  const text = (d: Message['value']) => (d.null ? '' : d.format === 'json' ? prettyJson(d.text) : d.text)
  return (
    <div className="msg-detail card">
      <div className="msg-detail-head">
        <b>
          Partition {m.partition} · Offset {m.offset}
        </b>
        <span className="spacer" />
        <CopyButton label="Copy as JSON" text={JSON.stringify({ partition: m.partition, offset: m.offset, timestamp: m.timestamp, key: m.key.null ? null : m.key.text, value: m.value.null ? null : safeParse(m.value.text), headers: m.headers }, null, 2)} />
        <button className="btn-icon" onClick={onClose} aria-label="Close">×</button>
      </div>
      <Tabs<DTab>
        tabs={[
          { id: 'value', label: 'Value' },
          { id: 'key', label: 'Key' },
          { id: 'headers', label: `Headers (${m.headers.length})` },
          { id: 'meta', label: 'Metadata' },
        ]}
        active={tab}
        onChange={setTab}
      />
      {(tab === 'value' || tab === 'key') && (() => {
        const d = tab === 'value' ? m.value : m.key
        return (
          <div>
            <div className="row small muted">
              <Badge>{d.schemaType ? (d.schemaType === 'JSON' ? 'JSON Schema' : d.schemaType) : d.format}</Badge>
              {d.schemaId ? <Badge kind="info">schema id {d.schemaId}</Badge> : null}
              {d.schemaInfo ? <Badge>{d.schemaInfo}</Badge> : null}
              {d.error && <Badge kind="warn">{d.error}</Badge>}
              <span className="spacer" />
              {!d.null && <CopyButton text={text(d)} />}
            </div>
            {d.null ? <p className="muted">null</p> : <CodeView text={d.text} json={d.format === 'json'} />}
          </div>
        )
      })()}
      {tab === 'headers' && (
        <table className="table">
          <tbody>
            {m.headers.map((h, i) => (
              <tr key={i}>
                <td className="mono">{h.key}</td>
                <td className="mono wrap">{h.value}</td>
              </tr>
            ))}
            {m.headers.length === 0 && (
              <tr>
                <td className="muted">No headers</td>
              </tr>
            )}
          </tbody>
        </table>
      )}
      {tab === 'meta' && (
        <div className="kv">
          <span>Partition</span>
          <span>{m.partition}</span>
          <span>Offset</span>
          <span>{m.offset}</span>
          <span>Timestamp</span>
          <span>
            {fmtTime(m.timestamp)} <span className="muted">({m.timestamp})</span>
          </span>
          <span>Size</span>
          <span>{fmtNum(m.size)} bytes</span>
        </div>
      )}
    </div>
  )
}
