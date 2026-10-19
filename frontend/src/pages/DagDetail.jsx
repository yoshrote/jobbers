import mermaid from 'mermaid'
import { useEffect, useMemo, useState } from 'react'
import { Link, useParams } from 'react-router-dom'
import { cancelDag, getDag, getDagResumeCheck, getTaskStatus, resumeDag } from '../api/client'
import DagStatusBadge from '../components/DagStatusBadge'
import StatusBadge from '../components/StatusBadge'
import { VIEWS, mapTasks, parsePlanDiagram, renderView } from '../utils/dagViews'

mermaid.initialize({ startOnLoad: false, theme: 'default' })

const DAG_CANCELLABLE = new Set(['running', 'partial_failure', 'failed'])
// Statuses where a run might have stuck (FAILED/STALLED/CANCELLED/DROPPED) tasks to
// retry -- worth spending a resume-check call on. 'running'/'cancelling'/'complete'
// never do.
const DAG_RESUME_CHECKABLE = new Set(['partial_failure', 'failed', 'cancelled'])

const VIEW_OPTIONS = [
  { value: VIEWS.PLAN,      label: 'Plan',      title: 'The DAG as submitted: every branch and error path' },
  { value: VIEWS.SUMMARY,   label: 'Summary',   title: 'What ran, with each fan-out arm aggregated across its instances' },
  { value: VIEWS.EXECUTION, label: 'Execution', title: 'What ran, with every fan-out arm instance drawn' },
]

// The run's roots carry its plan. Arm tasks carry a dag_diagram too (each is a copy of the
// arm template), so only parentless tasks count.
function planDiagrams(tasks) {
  const roots = tasks.filter((t) => t.dag_diagram && !(t.parent_ids?.length))
  return roots.map((t) => t.dag_diagram)
}

function MermaidDiagram({ diagram }) {
  const [svg, setSvg] = useState('')
  const [err, setErr] = useState(null)

  useEffect(() => {
    if (!diagram) return
    let cancelled = false
    const id = `dag-detail-${Date.now()}`
    mermaid.render(id, diagram)
      .then(({ svg }) => { if (!cancelled) { setSvg(svg); setErr(null) } })
      .catch((e) => { if (!cancelled) { setSvg(''); setErr(e.message ?? 'Render error') } })
    return () => { cancelled = true }
  }, [diagram])

  if (err) return <p className="error-msg">Could not render diagram: {err}</p>
  if (!svg) return <p className="loading-msg">Rendering diagram…</p>
  return <div dangerouslySetInnerHTML={{ __html: svg }} style={{ overflowX: 'auto' }} />
}

function formatTs(ts) {
  if (!ts) return '—'
  return new Date(ts).toLocaleString()
}

export default function DagDetail() {
  const { dagRunId } = useParams()
  const [run, setRun]         = useState(null)
  const [tasks, setTasks]     = useState([])
  const [view, setView]       = useState(VIEWS.SUMMARY)
  const [loading, setLoading] = useState(true)
  const [error, setError]     = useState(null)
  const [msg, setMsg]         = useState(null)
  const [resumeCheck, setResumeCheck] = useState(null)

  async function load() {
    setLoading(true)
    setError(null)
    try {
      const dagRun = await getDag(dagRunId)
      setRun(dagRun)

      const taskResults = await Promise.all(
        (dagRun.task_ids ?? []).map((id) => getTaskStatus(id).catch(() => ({ id, error: true })))
      )
      setTasks(taskResults)

      if (DAG_RESUME_CHECKABLE.has(dagRun.status)) {
        getDagResumeCheck(dagRunId).then(setResumeCheck).catch(() => setResumeCheck(null))
      } else {
        setResumeCheck(null)
      }
    } catch (e) {
      setError(e.message)
    } finally {
      setLoading(false)
    }
  }

  useEffect(() => { load() }, [dagRunId]) // eslint-disable-line react-hooks/exhaustive-deps

  // Re-rendered locally on a view change; nothing is refetched.
  const { diagram, ambiguous } = useMemo(() => {
    const texts = planDiagrams(tasks)
    if (!texts.length) return { diagram: null, ambiguous: 0 }
    const plan = parsePlanDiagram(...texts)
    const known = tasks.filter((t) => !t.error)
    const mapping = mapTasks(plan, known)
    return { diagram: renderView(plan, known, view, mapping), ambiguous: mapping.ambiguous.size }
  }, [tasks, view])

  async function handleCancel() {
    if (!window.confirm('Cancel this DAG run? Non-terminal tasks will be stopped.')) return
    try {
      const res = await cancelDag(dagRunId)
      setMsg(
        `Cancellation requested: ${res.cancelled_immediately} cancelled immediately, ` +
        `${res.signalled_running} signalled, ${res.already_terminal} already terminal.`
      )
      load()
    } catch (e) {
      setError(e.message)
    }
  }

  async function handleResume() {
    if (!window.confirm('Resume this DAG run? Stuck tasks will be retried from their stored parameters.')) return
    try {
      const res = await resumeDag(dagRunId)
      setMsg(`Resume requested: ${res.resumed_task_ids.length} task(s) resubmitted.`)
      load()
    } catch (e) {
      setError(e.message)
    }
  }

  if (loading) return <p className="loading-msg">Loading…</p>
  if (error)   return <p className="error-msg">{error}</p>
  if (!run)    return <p className="empty-msg">DAG run not found.</p>

  return (
    <div>
      <div style={{ display: 'flex', alignItems: 'center', gap: '1rem', marginBottom: '1rem' }}>
        <h1 style={{ margin: 0 }}>DAG Run</h1>
        <button className="btn btn-secondary" onClick={load}>Refresh</button>
        {DAG_CANCELLABLE.has(run.status) && (
          <button className="btn btn-danger" onClick={handleCancel}>Cancel DAG</button>
        )}
        {DAG_RESUME_CHECKABLE.has(run.status) && (
          <button
            className="btn btn-primary"
            onClick={handleResume}
            disabled={!resumeCheck?.resumable}
            title={resumeCheck && !resumeCheck.resumable ? resumeCheck.reason : undefined}
          >
            Resume DAG
          </button>
        )}
      </div>

      {msg && <p className="empty-msg">{msg}</p>}

      <div className="card">
        <table style={{ width: 'auto' }}>
          <tbody>
            <tr><th>DAG Run ID</th><td className="monospace" style={{ fontSize: '0.85rem' }}>{run.dag_run_id}</td></tr>
            <tr><th>Name</th><td>{run.name ?? '—'}</td></tr>
            <tr><th>Status</th><td><DagStatusBadge status={run.status} /></td></tr>
            <tr><th>Submitted at</th><td>{formatTs(run.submitted_at)}</td></tr>
            <tr><th>Tasks</th><td>{run.task_ids?.length ?? 0}</td></tr>
          </tbody>
        </table>
      </div>

      {diagram && (
        <div className="card">
          <div style={{ display: 'flex', alignItems: 'center', gap: '1rem', marginBottom: '0.5rem' }}>
            <h2 style={{ margin: 0 }}>DAG Structure</h2>
            <div role="group" aria-label="Diagram view" style={{ display: 'flex', gap: '0.25rem' }}>
              {VIEW_OPTIONS.map((opt) => (
                <button
                  key={opt.value}
                  className={`btn ${view === opt.value ? 'btn-primary' : 'btn-secondary'}`}
                  aria-pressed={view === opt.value}
                  title={opt.title}
                  onClick={() => setView(opt.value)}
                >
                  {opt.label}
                </button>
              ))}
            </div>
          </div>
          {ambiguous > 0 && view !== VIEWS.PLAN && (
            <p className="empty-msg">
              {ambiguous} task(s) could not be placed with certainty: a node has two successors with the
              same name, version and queue.
            </p>
          )}
          <MermaidDiagram diagram={diagram} />
        </div>
      )}

      <div className="card">
        <h2 style={{ marginTop: 0 }}>Tasks</h2>
        {tasks.length === 0 ? (
          <p className="empty-msg">No tasks found.</p>
        ) : (
          <table style={{ width: '100%' }}>
            <thead>
              <tr>
                <th>Task ID</th>
                <th>Name</th>
                <th>Status</th>
                <th>Retry</th>
                <th>Submitted at</th>
                <th>Scheduled for</th>
                <th>Last error</th>
              </tr>
            </thead>
            <tbody>
              {tasks.map((task) => (
                <tr key={task.id}>
                  <td>
                    <Link to={`/tasks/${task.id}`} className="monospace" style={{ fontSize: '0.82rem' }}>
                      {task.id}
                    </Link>
                  </td>
                  <td>{task.name ?? '—'}</td>
                  <td>{task.status ? <StatusBadge status={task.status} /> : '—'}</td>
                  <td style={{ textAlign: 'center' }}>{task.retry_attempt ?? '—'}</td>
                  <td style={{ whiteSpace: 'nowrap' }}>{formatTs(task.submitted_at)}</td>
                  <td style={{ whiteSpace: 'nowrap' }}>{formatTs(task.scheduled_at)}</td>
                  <td style={{ color: '#dc3545', maxWidth: 300, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                    {task.last_error ?? ''}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </div>
  )
}
