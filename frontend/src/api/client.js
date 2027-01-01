/**
 * Jobbers API client.
 *
 * All requests go through /api, which Vite proxies to the backend in dev.
 * Set VITE_API_BASE in .env to override (e.g. for production builds).
 */

const BASE = import.meta.env.VITE_API_BASE ?? '/api'

async function request(method, path, body, params) {
  let url = `${BASE}${path}`
  if (params) {
    const qs = new URLSearchParams(
      Object.fromEntries(Object.entries(params).filter(([, v]) => v != null && v !== ''))
    )
    if ([...qs].length) url += `?${qs}`
  }
  const res = await fetch(url, {
    method,
    headers: body ? { 'Content-Type': 'application/json' } : undefined,
    body: body ? JSON.stringify(body) : undefined,
  })
  const data = await res.json()
  if (!res.ok) {
    // A 422 from FastAPI carries a list of validation errors rather than a string.
    const detail = Array.isArray(data.detail) ? data.detail.map(d => d.msg).join('; ') : data.detail
    const err = new Error(detail ?? `HTTP ${res.status}`)
    err.status = res.status
    throw err
  }
  return data
}

const get  = (path, params)         => request('GET',    path, null, params)
const post = (path, body, params)   => request('POST',   path, body, params)
const put  = (path, body)           => request('PUT',    path, body)
const del  = (path, params)         => request('DELETE', path, null, params)

// ── Registered tasks ───────────────────────────────────────────────────────

/** GET /  →  { message, tasks: [string, number][] } */
export const getRegisteredTasks = () => get('/')

// ── Tasks ──────────────────────────────────────────────────────────────────

/**
 * GET /task-list
 * @param {{
 *   queue: string,
 *   limit?: number,
 *   start?: string,
 *   order_by?: 'submitted_at' | 'task_id',
 *   task_name?: string,
 *   task_version?: number
 * }} params
 */
export const getTaskList = (params) => get('/task-list', params)

/** GET /task-status/{task_id}  →  task summary object */
export const getTaskStatus = (taskId) => get(`/task-status/${taskId}`)

/**
 * POST /submit-task
 * @param {{
 *   id: string,
 *   name: string,
 *   queue?: string,
 *   version?: number,
 *   parameters?: object,
 *   results?: object,
 *   errors?: string[],
 *   retry_attempt?: number,
 *   status?: string,
 *   submitted_at?: string,
 *   retried_at?: string,
 *   started_at?: string,
 *   heartbeat_at?: string,
 *   completed_at?: string,
 *   task_config?: object
 * }} task
 */
export const submitTask = (task) => post('/submit-task', task)

/** POST /task/{task_id}/cancel  →  { message, task } */
export const cancelTask = (taskId) => post(`/task/${taskId}/cancel`)

/**
 * POST /tasks/cancel
 * @param {string[]} taskIds
 */
export const cancelTasks = (taskIds) => post('/tasks/cancel', { task_ids: taskIds })

/**
 * GET /active-tasks
 * @param {{ queue?: string }} [params]
 */
export const getActiveTasks = (params) => get('/active-tasks', params)

// ── Scheduled tasks ────────────────────────────────────────────────────────

/**
 * GET /scheduled-tasks
 * @param {{
 *   queue: string,
 *   limit?: number,
 *   start?: string,
 *   order_by?: 'submitted_at' | 'task_id',
 *   task_name?: string,
 *   task_version?: number
 * }} params
 */
export const getScheduledTasks = (params) => get('/scheduled-tasks', params)

// ── Dead letter queue ──────────────────────────────────────────────────────

/**
 * GET /dead-letter-queue
 * @param {{ queue?: string, task_name?: string, task_version?: number, limit?: number }} params
 */
export const getDLQ = (params) => get('/dead-letter-queue', params)

/** GET /dead-letter-queue/{task_id}/history  →  { task_id, history: [] } */
export const getDLQHistory = (taskId) => get(`/dead-letter-queue/${taskId}/history`)

/**
 * POST /dead-letter-queue/resubmit
 * @param {{
 *   task_ids?: string[],
 *   queue?: string,
 *   task_name?: string,
 *   task_version?: number,
 *   reset_retry_count?: boolean,
 *   limit?: number
 * }} body
 */
export const resubmitFromDLQ = (body) => post('/dead-letter-queue/resubmit', body)

/**
 * DELETE /dead-letter-queue
 * @param {string[]} taskIds
 */
export const removeManyFromDLQ = (taskIds) => request('DELETE', '/dead-letter-queue', { task_ids: taskIds })

// ── Queues ─────────────────────────────────────────────────────────────────

/** GET /queues  →  { queues: string[] } */
export const getAllQueues = () => get('/queues')

/**
 * POST /queues  →  201 { message, queue, warning? }  (warning: no role holds the queue)
 * @param {{ name: string, max_concurrent?: number|null, rate_numerator?: number|null, rate_denominator?: number|null, rate_period?: 'second'|'minute'|'hour'|'day'|null, paused?: boolean, priority?: number }} config
 */
export const createQueue = (config) => post('/queues', config)

/** GET /queues/{queue_name}/config  →  { queue: QueueConfig } */
export const getQueueConfig = (name) => get(`/queues/${name}/config`)

/**
 * PUT /queues/{queue_name}  →  { message, queue, warning? }  (warning: no role holds the queue)
 * @param {string} name
 * @param {{ name: string, max_concurrent?: number|null, rate_numerator?: number|null, rate_denominator?: number|null, rate_period?: 'second'|'minute'|'hour'|'day'|null, paused?: boolean, priority?: number }} config
 */
export const updateQueue = (name, config) => put(`/queues/${name}`, config)

/**
 * DELETE /queues/{queue_name}  →  { message }
 * 409 while the queue still has queued, running or scheduled tasks, unless force is set.
 */
export const deleteQueue = (name, { force = false } = {}) =>
  del(`/queues/${name}`, force ? { force: 'true' } : undefined)

// ── Roles ──────────────────────────────────────────────────────────────────

/** GET /roles  →  { roles: string[] } */
export const getRoles = () => get('/roles')

/** GET /roles/{role_name}  →  { role: string, queues: string[] } */
export const getRole = (name) => get(`/roles/${name}`)

/**
 * POST /roles  →  201 { message, role, queues }
 * @param {string} name
 * @param {string[]} queues
 */
export const createRole = (name, queues) => post('/roles', { name, queues })

/**
 * PUT /roles/{role_name}  →  { message, role, queues }
 * @param {string} name
 * @param {string[]} queues
 */
export const updateRole = (name, queues) => put(`/roles/${name}`, queues)

/** DELETE /roles/{role_name}  →  { message } */
export const deleteRole = (name) => del(`/roles/${name}`)

// ── DAG submission ─────────────────────────────────────────────────────────────

/**
 * POST /submit-dag
 * @param {string} diagram  Mermaid flowchart TD text
 * @param {string} [name]  Human-readable name for this DAG run. Defaults to the generated dag_run_id if omitted.
 * @returns {{ dag_run_id: string, root_task_ids: string[] }}
 */
export const submitDag = (diagram, name) => post('/submit-dag', { diagram, name: name || null })

// ── Cron DAGs ──────────────────────────────────────────────────────────────────

/**
 * GET /cron-dags
 * @param {{ offset?: number, limit?: number }} [params]
 * @returns {{ total: number, cron_dags: CronDAGResponse[] }}
 */
export const getCronDags = (params) => get('/cron-dags', params)

/**
 * GET /cron-dags/{cron_id}
 * @param {string} cronId
 * @returns {CronDAGResponse}
 */
export const getCronDag = (cronId) => get(`/cron-dags/${cronId}`)

/**
 * POST /cron-dags  →  201 CronDAGResponse
 * @param {{
 *   name: string,
 *   cron_expr: string,
 *   diagram: string,
 *   enabled?: boolean,
 *   concurrency_policy?: 'always' | 'skip_if_running'
 * }} body
 */
export const createCronDag = (body) => post('/cron-dags', body)

/**
 * PUT /cron-dags/{cron_id}  →  CronDAGResponse
 * @param {string} cronId
 * @param {{
 *   name: string,
 *   cron_expr: string,
 *   diagram: string,
 *   enabled?: boolean,
 *   concurrency_policy?: 'always' | 'skip_if_running'
 * }} body
 */
export const updateCronDag = (cronId, body) => put(`/cron-dags/${cronId}`, body)

/**
 * DELETE /cron-dags/{cron_id}  →  { message }
 * @param {string} cronId
 */
export const deleteCronDag = (cronId) => del(`/cron-dags/${cronId}`)

// ── DAG run inspection ─────────────────────────────────────────────────────────

/**
 * GET /dags
 * @param {{ limit?: number, offset?: number }} [params]
 * @returns {{ total: number, dags: { dag_run_id: string, name: string, status: string, submitted_at: string }[] }}
 */
export const listDags = (params) => get('/dags', params)

/**
 * GET /dags/{dag_run_id}
 * @param {string} dagRunId
 * @returns {{ dag_run_id: string, name: string, status: string, submitted_at: string, task_ids: string[] }}
 */
export const getDag = (dagRunId) => get(`/dags/${dagRunId}`)

/**
 * POST /dags/{dag_run_id}/cancel
 *
 * Cancels every non-terminal task in the run. SCHEDULED/SUBMITTED tasks are
 * cancelled immediately; STARTED tasks are signalled via a single broadcast.
 * @param {string} dagRunId
 * @param {boolean} [verbose] Include a per-task breakdown in the response.
 * @returns {{
 *   dag_run_id: string,
 *   already_terminal: number,
 *   cancelled_immediately: number,
 *   signalled_running: number,
 *   tasks?: { task_id: string, status: string }[]
 * }}
 */
export const cancelDag = (dagRunId, verbose) =>
  post(`/dags/${dagRunId}/cancel`, null, verbose ? { verbose: true } : undefined)

/**
 * GET /dags/{dag_run_id}/resume-check
 *
 * Read-only check for whether a DAG run can currently be resumed. No side effects.
 * @param {string} dagRunId
 * @returns {{
 *   dag_run_id: string,
 *   resumable: boolean,
 *   reason: 'dag_run_not_found_or_expired' | 'task_history_incomplete' | 'no_stuck_tasks' | 'fan_in_tracking_expired' | null,
 *   stuck_task_ids: string[]
 * }}
 */
export const getDagResumeCheck = (dagRunId) => get(`/dags/${dagRunId}/resume-check`)

/**
 * POST /dags/{dag_run_id}/resume
 *
 * Retries every FAILED/STALLED/CANCELLED/DROPPED/CONTINUATION_FAILED task in the run from its stored
 * parameters and lets the DAG continue from there.
 * @param {string} dagRunId
 * @returns {{ dag_run_id: string, resumed_task_ids: string[] }}
 */
export const resumeDag = (dagRunId) => post(`/dags/${dagRunId}/resume`)

// ── Applications ─────────────────────────────────────────────────────────────

/**
 * GET /apps
 *
 * Every application the Manager loaded, in load order.
 * @returns {Array<{
 *   name: string,
 *   version: string,
 *   ref: string,
 *   description: string,
 *   tasks: Array<{ name: string, version: number }>,
 *   routers: Array<{ name: string, version: number }>,
 *   schema_version_expected: number,
 *   schema_version_applied: number | null,
 *   migration_status: 'up_to_date' | 'pending' | 'ahead' | 'unknown',
 *   has_settings: boolean,
 *   settings_editable: boolean
 * }>}
 */
export const getApps = () => get('/apps')

/**
 * GET /apps/{name}
 *
 * One loaded application: everything getApps returns, plus its migrations, settings and
 * sample DAGs. Secret and deploy-only settings come back redacted ('**********').
 * @param {string} name
 * @returns {{
 *   name: string, version: string, ref: string, description: string,
 *   tasks: Array<{ name: string, version: number }>,
 *   routers: Array<{ name: string, version: number }>,
 *   schema_version_expected: number,
 *   schema_version_applied: number | null,
 *   migration_status: 'up_to_date' | 'pending' | 'ahead' | 'unknown',
 *   has_settings: boolean,
 *   settings_editable: boolean,
 *   requires_jobbers: string,
 *   requires_apps: Object<string, string>,
 *   migrations: Array<{ id: number, name: string, target: string, state: 'applied' | 'pending' | 'unknown', applied_at: string | null, checksum_mismatch: boolean }>,
 *   unknown_migrations: Array<{ id: number, name: string, applied_at: string | null, app_version: string }>,
 *   migration_errors: string[],
 *   migrate_command: string,
 *   settings_schema: Object | null,
 *   settings: Object<string, { value: any, source: string, env_var: string, is_set: boolean, deploy_only: boolean, restart_required: boolean, secret: boolean }> | null,
 *   sample_dags: Array<{
 *     name: string, description: string, diagram: string,
 *     queues: Array<{ name: string, purpose: string, suggested_config: QueueConfig | null }>
 *   }>
 * }}
 */
export const getApp = (name) => get(`/apps/${encodeURIComponent(name)}`)

/**
 * POST /apps/{name}/sample-dags/{sample_name}/fill
 *
 * A sample DAG with your own queues in it, ready for submitDag. Submits nothing.
 * 400 if the diagram does not work with the chosen queues.
 * @param {string} name  App name
 * @param {string} sampleName
 * @param {Object<string, string>} queues  Sample queue name → queue to use; one left out keeps its name
 * @returns {{ diagram: string }}
 */
export const fillSampleDag = (name, sampleName, queues) =>
  post(`/apps/${encodeURIComponent(name)}/sample-dags/${encodeURIComponent(sampleName)}/fill`, { queues })
