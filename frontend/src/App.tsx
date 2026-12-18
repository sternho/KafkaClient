import { createContext, useContext, useEffect } from 'react'
import { Navigate, NavLink, Route, Routes, useNavigate, useParams } from 'react-router-dom'
import { api, type Cluster } from './api'
import { ErrorBox, Spinner } from './components/ui'
import Clusters from './pages/Clusters'
import Group from './pages/Group'
import Groups from './pages/Groups'
import OverviewPage from './pages/Overview'
import Topic from './pages/Topic'
import Topics from './pages/Topics'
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
        </nav>
      )}
      <div className="side-bottom">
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

function Shell() {
  return (
    <div className="app">
      <Routes>
        <Route path="*" element={<Sidebar />} />
      </Routes>
      <main className="main">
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
