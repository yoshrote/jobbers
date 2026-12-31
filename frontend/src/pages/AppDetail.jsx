import mermaid from 'mermaid'
import { useEffect, useRef, useState } from 'react'
import { Link, useParams } from 'react-router-dom'
import { fillSampleDag, getAllQueues, getApp } from '../api/client'
import MigrationStatusBadge from '../components/MigrationStatusBadge'

mermaid.initialize({ startOnLoad: false, theme: 'default' })

let renderCount = 0

function MermaidDiagram({ diagram }) {
  const [svg, setSvg] = useState('')
  const [err, setErr] = useState(null)

  useEffect(() => {
    let cancelled = false
    renderCount += 1
    mermaid.render(`app-sample-dag-${renderCount}`, diagram)
      .then(({ svg }) => { if (!cancelled) { setSvg(svg); setErr(null) } })
      .catch((e) => { if (!cancelled) { setSvg(''); setErr(e.message ?? 'Render error') } })
    return () => { cancelled = true }
  }, [diagram])

  if (err) return <p className="error-msg">Could not render diagram: {err}</p>
  if (!svg) return <p className="loading-msg">Rendering diagram…</p>
  return <div dangerouslySetInnerHTML={{ __html: svg }} style={{ overflowX: 'auto' }} />
}

function formatTs(ts) {
  return ts ? new Date(ts).toLocaleString() : '—'
}

function formatValue(info) {
  if (!info.is_set) return <span className="empty-msg">not set</span>
  if (info.value === '**********') return <span title="Redacted">••••••••••</span>
  return <span className="monospace">{JSON.stringify(info.value)}</span>
}

function suggestionText(config) {
  if (!config) return '—'
  const parts = [config.max_concurrent ? `${config.max_concurrent} at once` : 'no concurrency limit']
  if (config.rate_numerator) {
    parts.push(`${config.rate_numerator} per ${config.rate_denominator} ${config.rate_period}`)
  }
  if (config.priority) parts.push(`priority ${config.priority}`)
  return parts.join(', ')
}

// existing: names of the queues that exist, or null when they could not be loaded.
function SampleQueues({ queues, chosen, existing, onChoose }) {
  return (
    <table>
      <thead>
        <tr><th>Queue</th><th>What it is for</th><th>Suggested</th><th>Use</th></tr>
      </thead>
      <tbody>
        {queues.map((q) => {
          const value = chosen[q.name] ?? q.name
          const missing = existing !== null && !existing.includes(value)
          const options = [...new Set([q.name, ...(existing ?? [])])]
          return (
            <tr key={q.name}>
              <td className="monospace">{q.name}</td>
              <td>{q.purpose || '—'}</td>
              <td>{suggestionText(q.suggested_config)}</td>
              <td>
                <select
                  aria-label={`Queue to use for ${q.name}`}
                  value={value}
                  onChange={(e) => onChoose(q.name, e.target.value)}
                >
                  {options.map((o) => <option key={o} value={o}>{o}</option>)}
                </select>
                {missing && (
                  <>
                    {' '}No such queue yet.{' '}
                    <Link to="/queues" state={{ newQueue: q.suggested_config ?? { name: q.name } }}>Create it</Link>
                  </>
                )}
              </td>
            </tr>
          )
        })}
      </tbody>
    </table>
  )
}

function SampleDag({ app, sample, existingQueues }) {
  const [showSource, setShowSource] = useState(false)
  const [chosen, setChosen]   = useState({}) // sample queue name → queue to use
  const [diagram, setDiagram] = useState(sample.diagram) // null while the choices are filled in, or if they can't be
  const [error, setError]     = useState(null)
  const fillRef = useRef(0)

  async function handleChoose(name, queue) {
    const next = { ...chosen, [name]: queue }
    const id = ++fillRef.current
    setChosen(next)
    setError(null)
    setDiagram(null)
    try {
      const res = await fillSampleDag(app, sample.name, next)
      if (id === fillRef.current) setDiagram(res.diagram)
    } catch (e) {
      if (id === fillRef.current) setError(e.message)
    }
  }

  return (
    <div className="sample-dag">
      <h3>{sample.name}</h3>
      {sample.description && <p>{sample.description}</p>}
      {sample.queues.length > 0 && (
        <SampleQueues queues={sample.queues} chosen={chosen} existing={existingQueues} onChoose={handleChoose} />
      )}
      {error && <p className="error-msg">{error}</p>}
      {diagram !== null && (
        <>
          <MermaidDiagram diagram={diagram} />
          <div className="sample-dag-actions">
            <Link className="btn-secondary btn-sm" to="/submit-dag" state={{ diagram, name: sample.name }}>
              Open in Submit DAG
            </Link>
            <button type="button" className="btn-secondary btn-sm" onClick={() => setShowSource((s) => !s)}>
              {showSource ? 'Hide source' : 'Show source'}
            </button>
          </div>
          {showSource && <pre>{diagram}</pre>}
        </>
      )}
    </div>
  )
}

export default function AppDetail() {
  const { name } = useParams()
  const [app, setApp]     = useState(null)
  const [error, setError] = useState(null)
  const [existingQueues, setExistingQueues] = useState(null)

  useEffect(() => {
    setApp(null)
    setError(null)
    getApp(name).then(setApp).catch((e) => setError(e.message))
  }, [name])

  useEffect(() => {
    // Only to offer them for the sample DAGs: the page works without the list.
    getAllQueues().then((r) => setExistingQueues(r.queues ?? [])).catch(() => setExistingQueues(null))
  }, [])

  if (error) return <p className="error-msg">{error}</p>
  if (app === null) return <p className="loading-msg">Loading…</p>

  const requires = Object.entries(app.requires_apps)
  const hasPending = app.migrations.some((m) => m.state === 'pending')

  return (
    <div>
      <p><Link to="/apps">← Applications</Link></p>
      <h1>{app.name} <span className="loading-msg">{app.version}</span></h1>
      {app.description && <p>{app.description}</p>}
      <div className="card">
        <p>Loaded from <code>{app.ref}</code></p>
        <p>
          Requires Jobbers <code>{app.requires_jobbers || 'any version'}</code>
          {requires.map(([dep, spec], i) => (
            <span key={dep}>{i === 0 ? ' and ' : ', '}<code>{dep}{spec}</code></span>
          ))}
        </p>
      </div>

      <h2>Tasks</h2>
      {app.tasks.length === 0 ? <p className="empty-msg">No tasks.</p> : (
        <ul className="monospace">
          {app.tasks.map((t) => <li key={`${t.name}@${t.version}`}>{t.name}@{t.version}</li>)}
        </ul>
      )}

      <h2>Routers</h2>
      {app.routers.length === 0 ? <p className="empty-msg">No routers.</p> : (
        <ul className="monospace">
          {app.routers.map((r) => <li key={`${r.name}@${r.version}`}>{r.name}@{r.version}</li>)}
        </ul>
      )}

      <h2>Sample DAGs</h2>
      {app.sample_dags.length === 0 ? <p className="empty-msg">No sample DAGs.</p> : (
        <>
          <p className="loading-msg">
            Examples of how this app's tasks fit together. Choose which of your queues to use for
            each one a sample names, then open it in Submit DAG. A new queue also has to be added to
            a role, or no worker takes work from it.
          </p>
          {app.sample_dags.map((s) => <SampleDag key={s.name} app={app.name} sample={s} existingQueues={existingQueues} />)}
        </>
      )}

      <h2>
        Migrations{' '}
        <MigrationStatusBadge
          status={app.migration_status}
          expected={app.schema_version_expected}
          applied={app.schema_version_applied}
        />
      </h2>
      {app.migration_errors.length > 0 && (
        <div className="warning-banner" role="alert">
          The migration ledger could not be read:
          <ul>{app.migration_errors.map((e) => <li key={e}>{e}</li>)}</ul>
        </div>
      )}
      {hasPending && (
        <div className="warning-banner">
          Apply the pending migrations with <code>{app.migrate_command}</code>
        </div>
      )}
      {app.migrations.length === 0 ? <p className="empty-msg">No migrations.</p> : (
        <table>
          <thead>
            <tr><th>ID</th><th>Name</th><th>Target</th><th>State</th><th>Applied at</th></tr>
          </thead>
          <tbody>
            {app.migrations.map((m) => (
              <tr key={m.id}>
                <td>{m.id}</td>
                <td>
                  {m.name}
                  {m.checksum_mismatch && (
                    <span className="error-msg" title="Edited after it was applied"> ⚠ changed since applied</span>
                  )}
                </td>
                <td>{m.target}</td>
                <td>{m.state}</td>
                <td>{formatTs(m.applied_at)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {app.unknown_migrations.length > 0 && (
        <>
          <h3>Applied but unknown to this code</h3>
          <table>
            <thead><tr><th>ID</th><th>Name</th><th>Applied at</th><th>By version</th></tr></thead>
            <tbody>
              {app.unknown_migrations.map((m) => (
                <tr key={m.id}>
                  <td>{m.id}</td><td>{m.name}</td><td>{formatTs(m.applied_at)}</td><td>{m.app_version}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </>
      )}

      <h2>Settings</h2>
      {app.settings === null ? <p className="empty-msg">This app has no settings.</p> : (
        <>
          <p className="loading-msg">
            Settings come from the deployment config and environment; they are not editable here.
          </p>
          <table>
            <thead><tr><th>Setting</th><th>Value</th><th>Source</th><th>Environment variable</th><th>Notes</th></tr></thead>
            <tbody>
              {Object.entries(app.settings).map(([field, info]) => (
                <tr key={field}>
                  <td className="monospace">{field}</td>
                  <td>{formatValue(info)}</td>
                  <td><span className="source-chip">{info.source}</span></td>
                  <td className="monospace">{info.env_var}</td>
                  <td>
                    {[info.secret && 'secret', info.deploy_only && !info.secret && 'deploy only',
                      info.restart_required && 'restart required'].filter(Boolean).join(', ')}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </>
      )}
    </div>
  )
}
