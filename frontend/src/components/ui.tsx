import { createContext, useCallback, useContext, useEffect, useState, type ReactNode } from 'react'

// ---------- Toasts ----------

type Toast = { id: number; kind: 'ok' | 'err'; text: string }
const ToastCtx = createContext<(kind: Toast['kind'], text: string) => void>(() => {})

export function ToastProvider({ children }: { children: ReactNode }) {
  const [toasts, setToasts] = useState<Toast[]>([])
  const push = useCallback((kind: Toast['kind'], text: string) => {
    const id = Date.now() + Math.random()
    setToasts((t) => [...t, { id, kind, text }])
    setTimeout(() => setToasts((t) => t.filter((x) => x.id !== id)), kind === 'err' ? 8000 : 3000)
  }, [])
  return (
    <ToastCtx.Provider value={push}>
      {children}
      <div className="toasts">
        {toasts.map((t) => (
          <div key={t.id} className={`toast toast-${t.kind}`} onClick={() => setToasts((x) => x.filter((y) => y.id !== t.id))}>
            {t.text}
          </div>
        ))}
      </div>
    </ToastCtx.Provider>
  )
}

export const useToast = () => useContext(ToastCtx)

// ---------- Modal ----------

export function Modal(props: { title: string; onClose: () => void; children: ReactNode; footer?: ReactNode; wide?: boolean }) {
  useEffect(() => {
    const h = (e: KeyboardEvent) => e.key === 'Escape' && props.onClose()
    window.addEventListener('keydown', h)
    return () => window.removeEventListener('keydown', h)
  }, [props])
  return (
    <div className="modal-backdrop" onMouseDown={(e) => e.target === e.currentTarget && props.onClose()}>
      <div className={`modal ${props.wide ? 'modal-wide' : ''}`} role="dialog" aria-label={props.title}>
        <div className="modal-head">
          <h3>{props.title}</h3>
          <button className="btn-icon" onClick={props.onClose} aria-label="Close">×</button>
        </div>
        <div className="modal-body">{props.children}</div>
        {props.footer && <div className="modal-foot">{props.footer}</div>}
      </div>
    </div>
  )
}

/** Confirmation dialog; with `typeToConfirm` the user must type that text. */
export function Confirm(props: {
  title: string
  message: ReactNode
  confirmLabel?: string
  danger?: boolean
  typeToConfirm?: string
  onConfirm: () => Promise<void> | void
  onClose: () => void
}) {
  const [typed, setTyped] = useState('')
  const [busy, setBusy] = useState(false)
  const [err, setErr] = useState('')
  const ok = !props.typeToConfirm || typed === props.typeToConfirm
  const run = async () => {
    setBusy(true)
    setErr('')
    try {
      await props.onConfirm()
      props.onClose()
    } catch (e) {
      setErr(e instanceof Error ? e.message : String(e))
    } finally {
      setBusy(false)
    }
  }
  return (
    <Modal
      title={props.title}
      onClose={props.onClose}
      footer={
        <>
          <button className="btn" onClick={props.onClose}>Cancel</button>
          <button className={`btn ${props.danger ? 'btn-danger' : 'btn-primary'}`} disabled={!ok || busy} onClick={run}>
            {busy ? 'Working…' : props.confirmLabel ?? 'Confirm'}
          </button>
        </>
      }
    >
      <div className="confirm-msg">{props.message}</div>
      {props.typeToConfirm && (
        <label className="field">
          <span>
            Type <code>{props.typeToConfirm}</code> to confirm
          </span>
          <input autoFocus value={typed} onChange={(e) => setTyped(e.target.value)} />
        </label>
      )}
      {err && <div className="error-box">{err}</div>}
    </Modal>
  )
}

// ---------- small pieces ----------

export function ErrorBox({ error, onRetry }: { error: string; onRetry?: () => void }) {
  if (!error) return null
  return (
    <div className="error-box">
      <span>{error}</span>
      {onRetry && <button className="btn btn-sm" onClick={onRetry}>Retry</button>}
    </div>
  )
}

export function Spinner({ label }: { label?: string }) {
  return (
    <div className="spinner-wrap">
      <div className="spinner" />
      {label && <span>{label}</span>}
    </div>
  )
}

export function CopyButton({ text, label = 'Copy' }: { text: string; label?: string }) {
  const [done, setDone] = useState(false)
  return (
    <button
      className="btn btn-sm"
      onClick={async (e) => {
        e.stopPropagation()
        try {
          await navigator.clipboard.writeText(text)
        } catch {
          const ta = document.createElement('textarea')
          ta.value = text
          document.body.appendChild(ta)
          ta.select()
          document.execCommand('copy')
          ta.remove()
        }
        setDone(true)
        setTimeout(() => setDone(false), 1200)
      }}
    >
      {done ? 'Copied' : label}
    </button>
  )
}

export function Stat({ label, value, warn }: { label: string; value: ReactNode; warn?: boolean }) {
  return (
    <div className={`stat ${warn ? 'stat-warn' : ''}`}>
      <div className="stat-value">{value}</div>
      <div className="stat-label">{label}</div>
    </div>
  )
}

export function Badge({ children, kind = 'default' }: { children: ReactNode; kind?: 'default' | 'ok' | 'warn' | 'err' | 'info' }) {
  return <span className={`badge badge-${kind}`}>{children}</span>
}

/** Renders JSON with simple syntax highlighting; falls back to plain text. */
export function CodeView({ text, json }: { text: string; json?: boolean }) {
  if (!json) return <pre className="code">{text}</pre>
  let pretty: string
  try {
    pretty = JSON.stringify(JSON.parse(text), null, 2)
  } catch {
    return <pre className="code">{text}</pre>
  }
  const parts: ReactNode[] = []
  const re = /("(?:\\.|[^"\\])*")(\s*:)?|\b(true|false|null)\b|(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)/g
  let last = 0
  let m: RegExpExecArray | null
  let i = 0
  while ((m = re.exec(pretty))) {
    if (m.index > last) parts.push(pretty.slice(last, m.index))
    if (m[1]) {
      parts.push(<span key={i++} className={m[2] ? 'j-key' : 'j-str'}>{m[1]}</span>)
      if (m[2]) parts.push(m[2])
    } else if (m[3]) parts.push(<span key={i++} className="j-lit">{m[3]}</span>)
    else if (m[4]) parts.push(<span key={i++} className="j-num">{m[4]}</span>)
    last = re.lastIndex
  }
  parts.push(pretty.slice(last))
  return <pre className="code">{parts}</pre>
}

export function Tabs<T extends string>(props: { tabs: { id: T; label: ReactNode }[]; active: T; onChange: (t: T) => void }) {
  return (
    <div className="tabs" role="tablist">
      {props.tabs.map((t) => (
        <button key={t.id} role="tab" className={`tab ${props.active === t.id ? 'tab-active' : ''}`} onClick={() => props.onChange(t.id)}>
          {t.label}
        </button>
      ))}
    </div>
  )
}
