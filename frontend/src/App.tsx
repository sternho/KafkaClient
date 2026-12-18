import { createContext, useContext, useEffect, useState } from 'react'
import { Navigate, NavLink, Route, Routes, useLocation, useNavigate, useParams } from 'react-router-dom'
import { api, type Cluster } from './api'
import { ErrorBox, Spinner } from './components/ui'
import Acls from './pages/Acls'
import Broker from './pages/Broker'
import Clusters from './pages/Clusters'
import Group from './pages/Group'
import Groups from './pages/Groups'
import OverviewPage from './pages/Overview'
import Topic from './pages/Topic'
import Topics from './pages/Topics'
import Schemas from './pages/Schemas'
import Subject from './pages/Subject'
import { useLoad } from './util'

interface ClustersCtx {
  clusters: Cluster[]
  reload: () => Promise<void>
}
const Ctx = createContext<ClustersCtx>({ clusters: [], reload: async () => {} })
export const useClusters = () => useContext(Ctx)

/** The cluster selected in the URL. */
export function useCluster(): Cluster | undefined {
  const { cid } = useParams()
  return useClusters().clusters.find((c) => c.id === cid)
}

const LAST_KEY = 'kafkaclient-last-cluster'

function Home() {
  const { clusters } = useClusters()
  const last = localStorage.getItem(LAST_KEY)
  if (last && clusters.some((c) => c.id === last)) return <Navigate to={`/c/${last}`} replace />
  return <Navigate to="/clusters" replace />
}

function ClusterLayout() {
  const cluster = useCluster()
  const { cid } = useParams()
  useEffect(() => {
    if (cid) localStorage.setItem(LAST_KEY, cid)
  }, [cid])
  if (!cluster) return <ErrorBox error="This cluster no longer exists." />
  return (
    <Routes>
      <Route index element={<OverviewPage />} />
      <Route path="topics" element={<Topics />} />
      <Route path="topics/:topic" element={<Topic />} />
      <Route path="topics/:topic/:tab" element={<Topic />} />
      <Route path="groups" element={<Groups />} />
      <Route path="groups/:group" element={<Group />} />
      <Route path="schemas" element={<Schemas />} />
      <Route path="schemas/:subject" element={<Subject />} />
      <Route path="acls" element={<Acls />} />
      <Route path="brokers/:broker" element={<Broker />} />
    </Routes>
  )
}

function Sidebar() {
  const { clusters } = useClusters()
  const nav = useNavigate()
  const { '*': rest } = useParams()
  const cid = rest?.startsWith('c/') ? rest.split('/')[1] : undefined
  const current = clusters.find((c) => c.id === cid)
  return (
    <aside className="sidebar">
      <div className="brand">
        <span className="brand-dot" />
        KafkaClient
      </div>
      <label className="side-label">Cluster</label>
      <select
        className="cluster-select"
        value={current?.id ?? ''}
        onChange={(e) => nav(e.target.value ? `/c/${e.target.value}` : '/clusters')}
      >
        <option value="">— Select cluster —</option>
        {clusters.map((c) => (
          <option key={c.id} value={c.id}>
            {c.name}
          </option>
        ))}
      </select>
      {current && (
        <nav className="side-nav">
          <NavLink end to={`/c/${current.id}`}>Overview</NavLink>
          <NavLink to={`/c/${current.id}/topics`}>Topics</NavLink>
          <NavLink to={`/c/${current.id}/groups`}>Consumer Groups</NavLink>
          {current.schemaRegistry?.url && <NavLink to={`/c/${current.id}/schemas`}>Schema Registry</NavLink>}
          <NavLink to={`/c/${current.id}/acls`}>ACLs</NavLink>
        </nav>
      )}
      <div className="side-bottom">
        <ThemeToggle />
        <NavLink to="/clusters">Manage clusters</NavLink>
      </div>
    </aside>
  )
}

function TopBar() {
  const cluster = useCluster()
  if (!cluster) return null
  return (
    <div className="topbar" style={{ borderTopColor: cluster.color || '#2563eb' }}>
      <span className="topbar-name">{cluster.name}</span>
      <span className="topbar-servers">{cluster.bootstrapServers.join(', ')}</span>
      {cluster.readOnly && <span className="badge badge-warn">READ-ONLY</span>}
    </div>
  )
}

// ---------- theme ----------

type Theme = 'light' | 'dark' | 'system'
const THEME_KEY = 'kafkaclient-theme'

function applyTheme(t: Theme) {
  const dark = t === 'dark' || (t === 'system' && window.matchMedia('(prefers-color-scheme: dark)').matches)
  document.documentElement.dataset.theme = dark ? 'dark' : 'light'
}

function ThemeToggle() {
  const [theme, setTheme] = useState<Theme>(() => (localStorage.getItem(THEME_KEY) as Theme) || 'system')
  useEffect(() => {
    localStorage.setItem(THEME_KEY, theme)
    applyTheme(theme)
    if (theme !== 'system') return
    const mq = window.matchMedia('(prefers-color-scheme: dark)')
    const h = () => applyTheme('system')
    mq.addEventListener('change', h)
    return () => mq.removeEventListener('change', h)
  }, [theme])
  const next: Record<Theme, Theme> = { system: 'light', light: 'dark', dark: 'system' }
  const label: Record<Theme, string> = { system: '◐ Theme: system', light: '☀ Theme: light', dark: '☾ Theme: dark' }
  return (
    <button className="theme-toggle" onClick={() => setTheme(next[theme])} title="Switch light / dark theme">
      {label[theme]}
    </button>
  )
}

// ---------- cluster tabs ----------

const TABS_KEY = 'kafkaclient-tabs'
const PATHS_KEY = 'kafkaclient-tab-paths'

function load<T>(key: string, def: T): T {
  try {
    return JSON.parse(localStorage.getItem(key) ?? '') as T
  } catch {
    return def
  }
}

/** One tab per opened cluster; each remembers the page you were on. */
function ClusterTabs() {
  const { clusters } = useClusters()
  const loc = useLocation()
  const nav = useNavigate()
  const [tabs, setTabs] = useState<string[]>(() => load(TABS_KEY, []))
  const [paths, setPaths] = useState<Record<string, string>>(() => load(PATHS_KEY, {}))
  const m = loc.pathname.match(/^\/c\/([^/]+)/)
  const current = m?.[1]

  useEffect(() => {
    if (!current) return
    setTabs((t) => (t.includes(current) ? t : [...t, current]))
    setPaths((p) => ({ ...p, [current]: loc.pathname }))
  }, [current, loc.pathname])
  useEffect(() => localStorage.setItem(TABS_KEY, JSON.stringify(tabs)), [tabs])
  useEffect(() => localStorage.setItem(PATHS_KEY, JSON.stringify(paths)), [paths])

  const open = tabs.map((id) => clusters.find((c) => c.id === id)).filter((c): c is Cluster => !!c)
  if (open.length === 0) return null
  const close = (id: string) => {
    const rest = tabs.filter((t) => t !== id)
    setTabs(rest)
    if (id === current) {
      const nextId = rest[rest.length - 1]
      nav(nextId ? paths[nextId] ?? `/c/${nextId}` : '/clusters')
    }
  }
  return (
    <div className="cluster-tabs" role="tablist">
      {open.map((c) => (
        <div key={c.id} className={`cluster-tab ${c.id === current ? 'cluster-tab-on' : ''}`} style={{ borderTopColor: c.color || '#2563eb' }}>
          <button className="cluster-tab-name" role="tab" onClick={() => nav(paths[c.id] ?? `/c/${c.id}`)}>
            <span className="tab-dot" style={{ background: c.color || '#2563eb' }} />
            {c.name}
            {c.readOnly && <span className="tab-ro">RO</span>}
          </button>
          <button className="cluster-tab-close" onClick={() => close(c.id)} aria-label={`Close ${c.name}`}>×</button>
        </div>
      ))}
      <button className="cluster-tab-add" onClick={() => nav('/clusters')} title="Open another cluster">+</button>
    </div>
  )
}

function Shell() {
  return (
    <div className="app">
      <Routes>
        <Route path="*" element={<Sidebar />} />
      </Routes>
      <main className="main">
        <ClusterTabs />
        <Routes>
          <Route path="/c/:cid/*" element={<TopBar />} />
        </Routes>
        <div className="content">
          <Routes>
            <Route path="/" element={<Home />} />
            <Route path="/clusters" element={<Clusters />} />
            <Route path="/c/:cid/*" element={<ClusterLayout />} />
            <Route path="*" element={<Navigate to="/" replace />} />
          </Routes>
        </div>
      </main>
    </div>
  )
}

export default function App() {
  const { data, error, loading, reload } = useLoad(() => api.clusters(), [])
  const info = useLoad(() => api.info(), [])
  if (loading && !data) return <Spinner label="Starting…" />
  if (error && !data)
    return (
      <div className="fatal">
        <h2>Cannot reach KafkaClient</h2>
        <ErrorBox error={error} onRetry={reload} />
        <p>Make sure kafkaclient.exe is still running, then open the link it printed.</p>
      </div>
    )
  return (
    <Ctx.Provider value={{ clusters: data ?? [], reload }}>
      {info.data?.warnings?.map((w) => (
        <div key={w} className="warn-banner">{w}</div>
      ))}
      <Shell />
    </Ctx.Provider>
  )
}
