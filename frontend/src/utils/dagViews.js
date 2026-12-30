/**
 * Views of a DAG run, built on the frontend from what GET /task-status returns for each id
 * in GET /dags/{id}:
 *
 *   - the plan: each root task's `dag_callbacks`, the DAG as submitted, as data;
 *   - each task's `status`, `parent_ids`, `scope_id` and its own `dag_callbacks`.
 *
 * Three views:
 *
 *   PLAN       the DAG as submitted. Every router candidate.
 *   SUMMARY    how the run went, one node per plan node. A fan-out arm is drawn once and
 *              each node carries the aggregate status of its instances. Router candidates
 *              that were not taken are hidden.
 *   EXECUTION  as SUMMARY, but each fan-out arm instance is drawn as its own subgraph.
 *
 * In SUMMARY and EXECUTION an unconditional node that has not run yet is still drawn,
 * uncoloured; only conditional nodes (router candidates) wait for a task before they
 * appear.
 *
 * Placing tasks is exact. A task outside any fan-out arm has its plan node's id. An arm
 * instance is a fresh copy of its arm template -- same shape, new ids -- and its root task
 * stores that copy as its `dag_callbacks`, so walking the template and the copy side by side
 * maps every id in the instance back to the template node it was cloned from.
 */

export const VIEWS = Object.freeze({ PLAN: 'plan', SUMMARY: 'summary', EXECUTION: 'execution' })

// The task that stands in for a failed router node (see jobbers/system_tasks.py).
export const RERUN_ROUTER_TASK = 'jobbers__rerun_router'

// The start marker drawn for a root that does not run on the default queue, matching the
// backend generator's.
const START_ID = 'start'

// `|queue|` for an edge into a node on `queue`; nothing for the default queue.
const queueLabel = (queue) => (queue && queue !== 'default' ? `|${queue}|` : '')

// Edge kinds a node's visibility propagates along. The rest -- router_choice -- are
// conditional: their target appears only once a task exists for it.
const UNCONDITIONAL = new Set(['chain', 'router'])

const ARROWS = {
  chain: '-->',
  router: '-->',
  router_choice: '-->',
  fan_out: '==>',
  collect: '--o',
}

// ── Status colouring ─────────────────────────────────────────────────────────

const STATUS_CLASS = {
  failed:      'status_error',
  dropped:     'status_error',
  stalled:     'status_error',
  continuation_failed: 'status_error',
  completed:   'status_done',
  scheduled:   'status_scheduled',
  submitted:   'status_scheduled',
  unsubmitted: 'status_scheduled',
  cancelled:   'status_cancelled',
}

// Worst first: the class a node with several instances takes.
const CLASS_SEVERITY = [
  'status_error', 'status_active', 'status_scheduled', 'status_cancelled', 'status_done', 'router',
]

// Status order inside an aggregate label: the ones worth noticing first.
const STATUS_ORDER = [
  'failed', 'continuation_failed', 'dropped', 'stalled', 'cancelled', 'started', 'submitted', 'scheduled', 'unsubmitted', 'completed',
]

export const CLASS_DEFS = [
  '    classDef status_error     fill:#f8d7da,stroke:#dc3545,color:#000',
  '    classDef status_done      fill:#d4edda,stroke:#28a745,color:#000',
  '    classDef status_scheduled fill:#fff3cd,stroke:#ffc107,color:#000',
  '    classDef status_cancelled fill:#e2e3e5,stroke:#6c757d,color:#000',
  '    classDef status_active    fill:#cce5ff,stroke:#0d6efd,color:#000',
  '    classDef router           fill:#E6D7FF,stroke:#7A4FBF,color:#000',
].join('\n')

// A placeholder carries the router node's own id, so its status colours the rhombus. A
// COMPLETED one is a routing that was resumed and succeeded: the rhombus goes back to plain
// router purple, as for any router that resolved -- the thing that went green is the
// candidate it picked.
export function nodeClass(task) {
  if (task.name === RERUN_ROUTER_TASK && task.status === 'completed') return 'router'
  return STATUS_CLASS[task.status] ?? 'status_active'
}

function worstClass(tasks) {
  const classes = new Set(tasks.map(nodeClass))
  return CLASS_SEVERITY.find((c) => classes.has(c))
}

function statusSuffix(tasks) {
  if (!tasks.length) return ''
  const counts = new Map()
  for (const t of tasks) counts.set(t.status, (counts.get(t.status) ?? 0) + 1)
  const rank = (s) => {
    const i = STATUS_ORDER.indexOf(s)
    return i === -1 ? STATUS_ORDER.length : i
  }
  const parts = [...counts.entries()]
    .sort(([a], [b]) => rank(a) - rank(b))
    .map(([s, n]) => (tasks.length === 1 ? s.toUpperCase() : `${s.toUpperCase()} ×${n}`))
  return `{${parts.join(' · ')}}`
}

const escapeLabel = (label) => label.replace(/"/g, '#quot;')

// ── Labels ───────────────────────────────────────────────────────────────────

// Display only: the plan is never re-parsed, so complex values are shown as JSON rather
// than in the generator's base64 form.
function serializeParams(params) {
  return Object.entries(params ?? {})
    .map(([k, v]) => {
      if (v === null) return `${k}=null`
      if (typeof v === 'boolean' || typeof v === 'number') return `${k}=${v}`
      if (typeof v === 'string') return /[, "]/.test(v) ? `${k}="${v}"` : `${k}=${v}`
      return `${k}=${JSON.stringify(v)}`
    })
    .join(', ')
}

function specLabel(name, version, params) {
  let label = version ? `${name}@${version}` : name
  const p = serializeParams(params)
  if (p) label += `(${p})`
  return label
}

const labelHead = (node) => (node.version ? `${node.name}@${node.version}` : node.name)

// ── Building the plan ────────────────────────────────────────────────────────

/**
 * The plan of a run from its root task specs (`{id, name, version, queue, parameters,
 * dag_callbacks}`), as a graph.
 *
 * Returns `{nodes, edges, out, roots, topLevel, fanouts, armOf, specOf}`:
 *   - `nodes`: Map id -> {id, kind: 'task'|'router', label, name, version, queue}
 *   - `edges`: [{src, dst, kind, arrow}], kind one of chain | router | router_choice |
 *     fan_out | collect
 *   - `fanouts`: Map dispatcher id -> {dispatcher, router, entries, collector, members}.
 *     `router` is a per-item rhombus (`D ==> R`), which sits beside the dispatcher, not in
 *     the arm; `entries` are the arm roots (or the rhombus's candidates); `members` are the
 *     arm's own nodes, including a nested fan-out's dispatcher, rhombus and collector but
 *     not that nested fan-out's arm.
 *   - `armOf`: Map node id -> dispatcher id of the innermost arm it belongs to. A node
 *     absent from it is at the top level of the run, as listed in `topLevel`.
 *   - `specOf`: Map task node id -> its spec, for pairing arm instances with templates.
 *
 * Edges are drawn the way the backend generator draws them: an arm's leaves join its
 * collector with `--o`.
 */
export function buildPlan(...rootSpecs) {
  const nodes = new Map()
  const edges = []
  const edgeSeen = new Set()
  const specOf = new Map()
  const visited = new Set()

  const addTask = (s) => {
    specOf.set(s.id, s)
    nodes.set(s.id, {
      id: s.id,
      kind: 'task',
      label: specLabel(s.name, s.version, s.parameters),
      name: s.name,
      version: s.version ?? 0,
      queue: s.queue ?? 'default',
    })
  }
  const addRouter = (r) => {
    nodes.set(r.id, {
      id: r.id,
      kind: 'router',
      label: specLabel(r.router, r.version, r.parameters),
      name: r.router,
      version: r.version ?? 0,
      queue: null,
    })
  }
  const addEdge = (src, dst, kind) => {
    const key = `${src} ${kind} ${dst}`
    if (edgeSeen.has(key)) return
    edgeSeen.add(key)
    edges.push({ src, dst, kind, arrow: ARROWS[kind] })
  }

  // `collector` is the enclosing arm's collector id, or null outside an arm.
  function walk(s, collector) {
    if (visited.has(s.id)) return
    visited.add(s.id)
    addTask(s)
    const cbs = s.dag_callbacks ?? []
    const successors = cbs.filter((cb) => cb.type === 'simple' || cb.type === 'fan_in')
    const routers = cbs.filter((cb) => cb.type === 'router')
    const fanouts = cbs.filter((cb) => cb.type === 'dynamic_fanout')
    if (collector && !successors.length && !routers.length && !fanouts.length) {
      addEdge(s.id, collector, 'collect')
      return
    }
    for (const cb of routers) {
      addRouter(cb.router)
      addEdge(s.id, cb.router.id, 'router')
      for (const c of cb.router.candidates) {
        addEdge(cb.router.id, c.id, 'router_choice')
        walk(c, collector)
      }
    }
    for (const cb of successors) {
      addEdge(s.id, cb.task.id, 'chain')
      walk(cb.task, collector)
    }
    for (const cb of fanouts) {
      if (cb.arm_router) {
        addRouter(cb.arm_router)
        addEdge(s.id, cb.arm_router.id, 'fan_out')
        for (const c of cb.arm_router.candidates) {
          addEdge(cb.arm_router.id, c.id, 'router_choice')
          walk(c, cb.collector.id)
        }
      } else {
        addEdge(s.id, cb.arm_root.id, 'fan_out')
        walk(cb.arm_root, cb.collector.id)
      }
      // The collector continues the enclosing arm, if there is one.
      walk(cb.collector, collector)
    }
  }
  for (const root of rootSpecs) walk(root, null)

  const out = new Map([...nodes.keys()].map((id) => [id, []]))
  for (const edge of edges) out.get(edge.src)?.push(edge)
  const roots = rootSpecs.map((s) => s.id)

  const fanouts = new Map()
  const armOf = new Map()
  const routerDispatcher = new Map()
  const isRouter = (id) => nodes.get(id)?.kind === 'router'
  const choicesOf = (r) => (out.get(r) ?? []).filter((e) => e.kind === 'router_choice').map((e) => e.dst)

  // Walk one scope (the top level, or one arm) from its starting nodes. A fan-out met on
  // the way is walked as its own arm; its rhombus and collector belong to *this* scope.
  function walkScope(start, members, armKey) {
    let collector = null
    const stack = [...start]
    while (stack.length) {
      const n = stack.pop()
      if (members.has(n)) continue
      members.add(n)
      if (armKey) armOf.set(n, armKey)
      // A per-item rhombus's candidates are its fan-out's arm entries, walked by buildFanout.
      if (routerDispatcher.has(n)) continue
      for (const e of out.get(n) ?? []) {
        if (e.kind === 'collect') {
          collector = e.dst
        } else if (e.kind === 'fan_out') {
          const fo = buildFanout(n, e.dst)
          if (fo.router) stack.push(fo.router)
          if (fo.collector) stack.push(fo.collector)
        } else {
          stack.push(e.dst)
        }
      }
    }
    return collector
  }

  function buildFanout(dispatcher, target) {
    if (fanouts.has(dispatcher)) return fanouts.get(dispatcher)
    const router = isRouter(target) ? target : null
    const fo = { dispatcher, router, entries: router ? choicesOf(router) : [target], collector: null, members: new Set() }
    fanouts.set(dispatcher, fo)
    if (router) routerDispatcher.set(router, dispatcher)
    fo.collector = walkScope(fo.entries, fo.members, dispatcher)
    return fo
  }

  const topLevel = new Set()
  walkScope(roots, topLevel, null)

  return { nodes, edges, out, roots, topLevel, fanouts, armOf, specOf }
}

// The run's roots carry its plan, as the specs they were submitted with. Arm tasks carry
// specs too (each is a copy of its arm template), so only top-level parentless tasks count,
// and of those only the ones no other task's specs name: a fan-out's collector has no
// parents until its arms finish (and none at all with no arms or no terminals), but it is
// part of its dispatcher's plan, not a root of its own.
export function runRootSpecs(tasks) {
  const named = new Set()
  const visit = (s) => {
    for (const child of callbackSpecs(s)) {
      if (named.has(child.id)) continue
      named.add(child.id)
      visit(child)
    }
  }
  tasks.forEach(visit)
  return tasks.filter((t) => !t.parent_ids?.length && !t.scope_id && !named.has(t.id)).map(taskSpec)
}

// The task specs one spec's callbacks carry: successors, router candidates, arm roots, collectors.
function callbackSpecs(s) {
  return (s.dag_callbacks ?? []).flatMap((cb) => [
    cb.task,
    ...(cb.router?.candidates ?? []),
    cb.arm_root,
    ...(cb.arm_router?.candidates ?? []),
    cb.collector,
  ]).filter(Boolean)
}

/** A task record as the spec it was built from. */
export const taskSpec = (t) => ({
  id: t.id,
  name: t.name,
  version: t.version ?? 0,
  queue: t.queue ?? 'default',
  parameters: t.parameters ?? {},
  dag_callbacks: t.dag_callbacks ?? [],
})

// ── Matching tasks to plan nodes ─────────────────────────────────────────────

// What a spec is, apart from its id: two specs with the same signature are the same node
// of a template. Parameters are part of it, so siblings that differ only in parameters
// still pair up correctly.
const specSig = (s) => `${s.name}@${s.version ?? 0}:${s.queue ?? 'default'}:${JSON.stringify(s.parameters ?? {})}`
const routerSig = (r) => `${r.router}@${r.version ?? 0}:${JSON.stringify(r.parameters ?? {})}:${r.candidates.map(specSig).join('|')}`

function callbackSig(cb) {
  switch (cb.type) {
    case 'simple':
    case 'fan_in': return `${cb.type}:${specSig(cb.task)}`
    case 'router': return `router:${routerSig(cb.router)}`
    case 'dynamic_fanout':
      return `fanout:${cb.arm_router ? routerSig(cb.arm_router) : specSig(cb.arm_root)}:${specSig(cb.collector)}`
    default: return `${cb.type}`
  }
}

// Pair two lists of specs by signature, each instance spec used at most once.
function pairBySig(templates, instances, sig, visit) {
  const unused = [...instances]
  for (const t of templates) {
    const i = unused.findIndex((x) => sig(x) === sig(t))
    if (i !== -1) visit(t, unused.splice(i, 1)[0])
  }
}

/**
 * Walk template spec `t` and its fresh copy `inst` side by side, recording each copy id's
 * template id in `nodeOf`. Callbacks are matched by what they point at, not by position:
 * an instance's callbacks are rebuilt at runtime and need not keep the template's order.
 */
function pairSpecs(t, inst, nodeOf) {
  if (!t || !inst) return
  nodeOf.set(inst.id, t.id)
  const optional = (a, b) => {
    if (a && b) pairSpecs(a, b, nodeOf)
  }
  pairBySig(t.dag_callbacks ?? [], inst.dag_callbacks ?? [], callbackSig, (tc, ic) => {
    switch (tc.type) {
      case 'simple':
      case 'fan_in':
        pairSpecs(tc.task, ic.task, nodeOf)
        break
      case 'router':
        nodeOf.set(ic.router.id, tc.router.id)
        pairBySig(tc.router.candidates, ic.router.candidates, specSig, (a, b) => pairSpecs(a, b, nodeOf))
        break
      case 'dynamic_fanout':
        if (tc.arm_router) {
          nodeOf.set(ic.arm_router.id, tc.arm_router.id)
          pairBySig(tc.arm_router.candidates, ic.arm_router.candidates, specSig, (a, b) => pairSpecs(a, b, nodeOf))
        } else {
          optional(tc.arm_root, ic.arm_root)
        }
        pairSpecs(tc.collector, ic.collector, nodeOf)
        break
      default:
        break
    }
  })
}

// The arm entry an instance root task was cloned from: the one entry of a plain fan-out, or
// the router candidate it was routed to. Candidates are distinct on (name, version, queue)
// -- the parser rejects any two a RouteTo could not tell apart -- so the match is exact.
function entryFor(plan, fo, task) {
  return fo.entries.find((id) => {
    const node = plan.nodes.get(id)
    return node.name === task.name && node.version === (task.version ?? 0) && node.queue === (task.queue ?? 'default')
  })
}

/**
 * Match each task to the plan node it is an instance of.
 *
 * Returns `{nodeOf: Map id -> plan node id}`. It also holds ids of instance nodes that have
 * no task yet. A task left out of it matches nothing in the plan: an arm of a fan-out a task
 * function returned at runtime, say, which no spec describes.
 */
export function mapTasks(plan, tasks) {
  const nodeOf = new Map([...plan.nodes.keys()].map((id) => [id, id]))
  const childrenOf = new Map()
  for (const t of tasks) {
    for (const p of t.parent_ids ?? []) {
      if (!childrenOf.has(p)) childrenOf.set(p, [])
      childrenOf.get(p).push(t)
    }
  }

  const queued = new Set()
  const queue = []
  const enqueue = (t) => {
    if (!queued.has(t.id)) {
      queued.add(t.id)
      queue.push(t)
    }
  }
  for (const t of tasks) if (plan.nodes.has(t.id)) enqueue(t)

  // Parents before children, so an instance is paired once its dispatcher is placed. An
  // index rather than shift(): this runs over every task of a run.
  for (let i = 0; i < queue.length; i++) {
    const parent = queue[i]
    const fo = plan.fanouts.get(nodeOf.get(parent.id))
    for (const child of childrenOf.get(parent.id) ?? []) {
      if (!nodeOf.has(child.id) && fo && child.scope_id && child.scope_id !== (parent.scope_id ?? null)) {
        // An arm instance's root: pair its stored copy with the arm template.
        const entry = entryFor(plan, fo, child)
        if (entry) pairSpecs(plan.specOf.get(entry), taskSpec(child), nodeOf)
      }
      if (nodeOf.has(child.id)) enqueue(child)
    }
  }
  return { nodeOf }
}

// ── Rendering ────────────────────────────────────────────────────────────────

// A start marker for each root that runs off the default queue, so a root's queue is
// drawn the way every other node's is: on the edge into it.
function startLines(plan) {
  const rooted = plan.roots.filter((n) => {
    const node = plan.nodes.get(n)
    return node?.kind === 'task' && node.queue !== 'default'
  })
  if (!rooted.length) return { nodes: [], edges: [] }
  return {
    nodes: [`    ${START_ID}((start))`],
    edges: rooted.map((n) => `    ${START_ID} -->${queueLabel(plan.nodes.get(n).queue)} ${n}`),
  }
}

function renderPlan(plan) {
  const start = startLines(plan)
  const lines = ['flowchart TD', ...start.nodes]
  for (const node of plan.nodes.values()) {
    lines.push(node.kind === 'router'
      ? `    ${node.id}{"${escapeLabel(node.label)}"}:::router`
      : `    ${node.id}["${escapeLabel(node.label)}"]`)
  }
  lines.push(...start.edges)
  for (const e of plan.edges) {
    lines.push(`    ${e.src} ${e.arrow}${queueLabel(plan.nodes.get(e.dst)?.queue)} ${e.dst}`)
  }
  lines.push(CLASS_DEFS)
  return lines.join('\n')
}

class RunRenderer {
  constructor(plan, tasks, nodeOf, enumerate) {
    this.plan = plan
    this.enumerate = enumerate
    this.nodeOf = nodeOf
    this.tasks = tasks
    this.byNode = new Map()
    for (const t of tasks) {
      const n = nodeOf.get(t.id)
      if (n == null) continue
      if (!this.byNode.has(n)) this.byNode.set(n, [])
      this.byNode.get(n).push(t)
    }
    this.order = [...plan.nodes.keys()]
    this.lines = []
    this.edgeLines = []
    this.edgeSeen = new Set()
    this.taskKey = new Map() // task id -> the diagram node it is drawn as
  }

  edge(src, arrow, dst, queue = null) {
    const line = `    ${src} ${arrow}${queueLabel(queue)} ${dst}`
    if (!this.edgeSeen.has(line)) {
      this.edgeSeen.add(line)
      this.edgeLines.push(line)
    }
  }

  // The tasks a context draws for plan node `n`. A context is the top level, an arm
  // aggregated across its instances (SUMMARY), or one arm instance (EXECUTION).
  tasksIn(ctx, n) {
    const all = this.byNode.get(n) ?? []
    if (ctx.pending) return []
    if (!this.enumerate || ctx.scope === undefined) return all
    return all.filter((t) => (t.scope_id ?? null) === ctx.scope)
  }

  keyOf(ctx, n) {
    if (!this.enumerate || ctx.scope === undefined) return n
    const task = this.tasksIn(ctx, n)[0]
    return task ? task.id : `${n}_${ctx.instanceKey}`
  }

  membersOf(ctx) {
    return ctx.fanout ? this.plan.fanouts.get(ctx.fanout).members : this.plan.topLevel
  }

  visible(ctx) {
    const members = this.membersOf(ctx)
    const shown = new Set()
    const stack = []
    const show = (n) => {
      if (members.has(n) && !shown.has(n)) {
        shown.add(n)
        stack.push(n)
      }
    }
    if (ctx.fanout) {
      const fo = this.plan.fanouts.get(ctx.fanout)
      if (!fo.router) fo.entries.forEach(show)
    } else {
      this.plan.roots.forEach(show)
    }
    for (const n of members) if (this.tasksIn(ctx, n).length) show(n)
    while (stack.length) {
      const n = stack.pop()
      for (const e of this.plan.out.get(n) ?? []) if (UNCONDITIONAL.has(e.kind)) show(e.dst)
      const fo = this.plan.fanouts.get(n)
      if (fo) {
        if (fo.router) show(fo.router)
        if (fo.collector) show(fo.collector)
      }
    }
    return shown
  }

  declare(ctx, n, indent) {
    const node = this.plan.nodes.get(n)
    const tasks = this.tasksIn(ctx, n)
    const key = this.keyOf(ctx, n)
    for (const t of tasks) this.taskKey.set(t.id, key)
    const inInstance = this.enumerate && ctx.fanout
    const label = escapeLabel((inInstance ? labelHead(node) : node.label) + statusSuffix(tasks))
    if (node.kind === 'router') {
      this.lines.push(`${indent}${key}{"${label}"}:::${tasks.length ? worstClass(tasks) : 'router'}`)
    } else {
      this.lines.push(`${indent}${key}["${label}"]${tasks.length ? `:::${worstClass(tasks)}` : ''}`)
    }
  }

  // Draw a context's nodes, edges and fan-outs. Returns the nodes it showed (empty if none).
  renderContext(ctx, indent) {
    const shown = this.visible(ctx)
    if (!shown.size) return shown
    const members = this.order.filter((n) => shown.has(n))
    for (const n of members) this.declare(ctx, n, indent)

    for (const n of members) {
      for (const e of this.plan.out.get(n) ?? []) {
        if (!shown.has(e.dst)) continue
        const src = this.keyOf(ctx, n)
        const dst = this.keyOf(ctx, e.dst)
        const queue = this.plan.nodes.get(e.dst)?.queue
        if (e.kind === 'fan_out') this.edge(src, '==>', dst) // dispatcher ==> its rhombus
        else if (e.kind !== 'collect') this.edge(src, '-->', dst, queue)
      }
    }
    for (const n of members) if (this.plan.fanouts.has(n)) this.renderFanout(ctx, n, indent)
    return shown
  }

  renderFanout(ctx, dispatcher, indent) {
    const fo = this.plan.fanouts.get(dispatcher)
    const dKey = this.keyOf(ctx, dispatcher)
    const srcKey = fo.router ? this.keyOf(ctx, fo.router) : dKey
    const collectorKey = fo.collector ? this.keyOf(ctx, fo.collector) : null
    const dispatcherTask = this.tasksIn(ctx, dispatcher)[0]

    // Instances: one scope per arm instance, found from the tasks at the arm's entries. When
    // enumerating, only the instances *this* dispatcher task started -- a nested fan-out has
    // one dispatcher task per outer instance.
    let roots = fo.entries.flatMap((n) => this.byNode.get(n) ?? [])
    if (this.enumerate) roots = dispatcherTask ? roots.filter((t) => t.parent_ids?.includes(dispatcherTask.id)) : []
    const byScope = new Map()
    for (const t of roots) {
      const s = t.scope_id ?? t.id
      if (!byScope.has(s) || t.id < byScope.get(s).id) byScope.set(s, t)
    }
    const instances = [...byScope.entries()].sort(([, a], [, b]) => (a.id < b.id ? -1 : 1))

    const dispatched = dispatcherTask?.status === 'completed'
    const drawn = []
    const sub = (subCtx, id, title, link) => {
      const start = this.lines.length
      this.lines.push(`${indent}subgraph ${id} ["${title}"]`)
      const shown = this.renderContext(subCtx, indent + '    ')
      if (shown.size) {
        this.lines.push(`${indent}end`)
        drawn.push(id)
        link(shown)
      } else {
        this.lines.length = start
      }
    }
    const linkEntries = (subCtx, arrow) => (shown) => {
      for (const entry of fo.entries) {
        if (!shown.has(entry)) continue
        const queue = this.plan.nodes.get(entry).queue
        this.edge(srcKey, fo.router ? '-->' : arrow, this.keyOf(subCtx, entry), queue)
      }
    }

    if (this.enumerate && instances.length) {
      instances.forEach(([scope], i) => {
        const subCtx = { fanout: dispatcher, scope, instanceKey: scope }
        sub(subCtx, `in_${scope}`, `item ${i + 1}`, linkEntries(subCtx, '-->'))
      })
    } else if (!this.enumerate && instances.length) {
      const subCtx = { fanout: dispatcher }
      const n = instances.length
      sub(subCtx, `fo_${dKey}`, `${n} ${n === 1 ? 'item' : 'items'}`, linkEntries(subCtx, '==>'))
    } else if (!dispatched) {
      // Not dispatched yet: the arm template, drawn once and uncoloured.
      const subCtx = { fanout: dispatcher, scope: this.enumerate ? `${dKey}_p` : undefined, instanceKey: `${dKey}_p`, pending: true }
      sub(subCtx, `in_${dKey}_p`, 'pending', linkEntries(subCtx, '==>'))
    }

    if (collectorKey) {
      const queue = this.plan.nodes.get(fo.collector).queue
      if (drawn.length) drawn.forEach((id) => this.edge(id, '--o', collectorKey, queue))
      else this.edge(srcKey, '--o', collectorKey, queue)
    }
  }

  // Tasks that match no plan node, drawn off their parents. SUMMARY groups siblings with
  // the same parent node and task name, so a large runtime fan-out stays one node.
  renderLeftovers() {
    const leftovers = this.tasks
      .filter((t) => !this.taskKey.has(t.id))
      .sort((a, b) => (a.id < b.id ? -1 : 1))
    if (!leftovers.length) return
    const byId = new Map(leftovers.map((t) => [t.id, t]))
    const groupOf = new Map()
    const groups = new Map()

    const keyFor = (t) => {
      if (this.taskKey.has(t.id)) return this.taskKey.get(t.id)
      if (groupOf.has(t.id)) return groupOf.get(t.id)
      groupOf.set(t.id, null) // cycle guard
      const parent = (t.parent_ids ?? []).find((p) => this.taskKey.has(p) || byId.has(p))
      const parentKey = parent == null ? 'root' : (this.taskKey.get(parent) ?? keyFor(byId.get(parent)))
      const sig = this.enumerate ? t.id : `${parentKey}|${t.name}|${t.queue}`
      if (!groups.has(sig)) groups.set(sig, { id: this.enumerate ? t.id : `lo_${groups.size}`, tasks: [] })
      const g = groups.get(sig)
      g.tasks.push(t)
      groupOf.set(t.id, g.id)
      return g.id
    }
    leftovers.forEach(keyFor)

    for (const g of groups.values()) {
      const t = g.tasks[0]
      const head = labelHead({ name: t.name, version: t.version })
      this.lines.push(`    ${g.id}["${escapeLabel(head + statusSuffix(g.tasks))}"]:::${worstClass(g.tasks)}`)
    }
    for (const t of leftovers) {
      for (const p of t.parent_ids ?? []) {
        const pk = this.taskKey.get(p) ?? groupOf.get(p)
        if (pk) this.edge(pk, '-->', groupOf.get(t.id), t.queue)
      }
    }
  }

  render() {
    const start = startLines(this.plan)
    this.renderContext({ fanout: null }, '    ')
    this.renderLeftovers()
    return ['flowchart TD', ...start.nodes, ...this.lines, ...start.edges, ...this.edgeLines, CLASS_DEFS].join('\n')
  }
}

/**
 * Mermaid text for one view of a run.
 *
 * @param plan    the result of `buildPlan`
 * @param tasks   task records as GET /task-status returns them
 * @param view    one of `VIEWS`
 * @param mapping the result of `mapTasks(plan, tasks)`, if the caller already has it
 */
export function renderView(plan, tasks, view, mapping = null) {
  if (view === VIEWS.PLAN) return renderPlan(plan)
  const { nodeOf } = mapping ?? mapTasks(plan, tasks)
  return new RunRenderer(plan, tasks, nodeOf, view === VIEWS.EXECUTION).render()
}
