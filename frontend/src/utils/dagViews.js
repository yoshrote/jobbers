/**
 * Views of a DAG run, built on the frontend from two things the API already returns:
 *
 *   - the plan: the DAG as submitted, the `dag_diagram` text a root task's
 *     GET /task-status carries (backend `dag_spec_to_mermaid`);
 *   - the run's tasks: GET /task-status for each id in GET /dags/{id}, which include
 *     `version`, `parent_ids` and `scope_id`.
 *
 * Three views:
 *
 *   PLAN       the DAG as submitted. Every router candidate and every error path.
 *   SUMMARY    how the run went, one node per plan node. A fan-out arm is drawn once and
 *              each node carries the aggregate status of its instances. Router candidates
 *              that were not taken, and error/degraded paths that never fired, are hidden.
 *   EXECUTION  as SUMMARY, but each fan-out arm instance is drawn as its own subgraph.
 *
 * In SUMMARY and EXECUTION an unconditional node that has not run yet is still drawn,
 * uncoloured; only conditional nodes (router candidates, error and degraded paths) wait
 * for a task before they appear.
 *
 * Only the generator's own output is parsed, never hand-written diagrams: one line per node,
 * one `src ARROW[|queue|] dst` line per edge. A node's queue is the label on the edges into
 * it; a root on a non-default queue is labelled from a `start((start))` marker, which is not
 * a task. `test_generator_line_format_contract` in tests/utils/test_mermaid_dag.py pins that
 * format on the backend side.
 *
 * Arm instance ids are minted at runtime (each instance is a fresh copy of the arm
 * template), so they do not appear in the plan. A task is matched to its plan node by
 * walking down from a matched parent and picking the successor with the same
 * (name, version, queue) -- the selector a router's RouteTo uses. Two successors of one node
 * that agree on all three cannot be told apart; the first wins and the task is reported as
 * ambiguous.
 */

export const VIEWS = Object.freeze({ PLAN: 'plan', SUMMARY: 'summary', EXECUTION: 'execution' })

// The task that stands in for a failed router node (see jobbers/system_tasks.py).
export const RERUN_ROUTER_TASK = 'jobbers__rerun_router'

const TASK_LINE = /^\s+(\w+)\["(.*)"\](?::::\w+)?\s*$/
const ROUTER_LINE = /^\s+(\w+)\{"(.*)"\}(?::::\w+)?\s*$/
const START_LINE = /^\s+(\w+)\(\(\w*\)\)\s*$/
const EDGE_LINE = /^\s+(\w+) (==>|-->|--o|-\.->)(?:\|(\w+)\|)? (\w+)\s*$/
const STATUS_SUFFIX = /\{[^}]*\}\s*$/
const LABEL_HEAD = /^([A-Za-z_]\w*)(?:@(\d+))?/

// The start marker the views draw for a root that does not run on the default queue,
// matching the generator's.
const START_ID = 'start'

// `|queue|` for an edge into a node on `queue`; nothing for the default queue.
const queueLabel = (queue) => (queue && queue !== 'default' ? `|${queue}|` : '')

// Edge kinds a node's visibility propagates along. The rest -- router_choice, error,
// degraded -- are conditional: their target appears only once a task exists for it.
const UNCONDITIONAL = new Set(['chain', 'router'])

// ── Status colouring ─────────────────────────────────────────────────────────

const STATUS_CLASS = {
  failed:      'status_error',
  dropped:     'status_error',
  stalled:     'status_error',
  completed:   'status_done',
  scheduled:   'status_scheduled',
  submitted:   'status_scheduled',
  unsubmitted: 'status_scheduled',
  cancelled:   'status_cancelled',
}

// Worst first: the class a node with several instances takes.
const CLASS_SEVERITY = [
  'status_error', 'status_active', 'status_scheduled', 'status_cancelled', 'status_degraded', 'status_done',
]

// Status order inside an aggregate label: the ones worth noticing first.
const STATUS_ORDER = [
  'failed', 'dropped', 'stalled', 'cancelled', 'started', 'submitted', 'scheduled', 'unsubmitted', 'completed',
]

export const CLASS_DEFS = [
  '    classDef status_error     fill:#f8d7da,stroke:#dc3545,color:#000',
  '    classDef status_done      fill:#d4edda,stroke:#28a745,color:#000',
  '    classDef status_scheduled fill:#fff3cd,stroke:#ffc107,color:#000',
  '    classDef status_cancelled fill:#e2e3e5,stroke:#6c757d,color:#000',
  '    classDef status_active    fill:#cce5ff,stroke:#0d6efd,color:#000',
  '    classDef status_degraded  fill:#fef3c7,stroke:#d97706,color:#000',
  '    classDef router           fill:#E6D7FF,stroke:#7A4FBF,color:#000',
].join('\n')

// A placeholder carries the router node's own id, so its status colours the rhombus -- but a
// COMPLETED one means the '-.->' degraded path was taken, not that the routing succeeded,
// so it must not go green.
export function nodeClass(task) {
  if (task.name === RERUN_ROUTER_TASK && task.status === 'completed') return 'status_degraded'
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

// ── Parsing the plan ─────────────────────────────────────────────────────────

function edgeKind(edge, nodes) {
  const srcRouter = nodes.get(edge.src)?.kind === 'router'
  const dstRouter = nodes.get(edge.dst)?.kind === 'router'
  switch (edge.arrow) {
    case '==>': return 'fan_out'
    case '--o':  return 'collect'
    case '-.->': return srcRouter ? 'degraded' : 'error'
    default:     return srcRouter ? 'router_choice' : dstRouter ? 'router' : 'chain'
  }
}

/**
 * Parse one or more plan diagrams (a run with several roots has one each) into a graph.
 *
 * Returns `{nodes, edges, out, roots, topLevel, fanouts, armOf}`:
 *   - `nodes`: Map id -> {id, kind: 'task'|'router', label, name, version, queue}
 *   - `edges`: [{src, dst, arrow, kind}], kind one of chain | router | router_choice |
 *     error | degraded | fan_out | collect
 *   - `fanouts`: Map dispatcher id -> {dispatcher, router, entries, collector, members}.
 *     `router` is a per-item rhombus (`D ==> R`), which sits beside the dispatcher, not in
 *     the arm; `entries` are the arm roots (or the rhombus's candidates); `members` are the
 *     arm's own nodes, including a nested fan-out's dispatcher, rhombus and collector but
 *     not that nested fan-out's arm.
 *   - `armOf`: Map node id -> dispatcher id of the innermost arm it belongs to. A node
 *     absent from it is at the top level of the run, as listed in `topLevel`.
 */
export function parsePlanDiagram(...texts) {
  const nodes = new Map()
  const edges = []
  const seenEdges = new Set()
  const starts = new Set()
  const queueOf = new Map() // node id -> the queue its incoming edges are labelled with

  for (const text of texts) {
    if (!text) continue
    for (const line of text.split('\n')) {
      let m
      if ((m = EDGE_LINE.exec(line))) {
        const [, src, arrow, queue, dst] = m
        if (queue) queueOf.set(dst, queue)
        const key = `${src} ${arrow} ${dst}`
        if (!seenEdges.has(key)) {
          seenEdges.add(key)
          edges.push({ src, arrow, dst })
        }
      } else if ((m = START_LINE.exec(line))) {
        starts.add(m[1])
      } else if ((m = TASK_LINE.exec(line)) || (m = ROUTER_LINE.exec(line))) {
        if (nodes.has(m[1])) continue
        const kind = TASK_LINE.test(line) ? 'task' : 'router'
        const label = m[2].replace(STATUS_SUFFIX, '').trim()
        const head = LABEL_HEAD.exec(label)
        nodes.set(m[1], {
          id: m[1],
          kind,
          label,
          name: head?.[1] ?? label,
          version: head?.[2] != null ? Number(head[2]) : 0,
        })
      }
    }
  }
  for (const node of nodes.values()) {
    node.queue = node.kind === 'task' ? (queueOf.get(node.id) ?? 'default') : null
  }
  // A start marker's edges only carry a root's queue; they are not part of the graph.
  const graphEdges = edges.filter((e) => !starts.has(e.src))
  edges.length = 0
  edges.push(...graphEdges)

  const out = new Map([...nodes.keys()].map((id) => [id, []]))
  const incoming = new Set()
  for (const edge of edges) {
    edge.kind = edgeKind(edge, nodes)
    out.get(edge.src)?.push(edge)
    incoming.add(edge.dst)
  }
  const roots = [...nodes.keys()].filter((id) => !incoming.has(id))

  const fanouts = new Map()
  const armOf = new Map()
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

  const routerDispatcher = new Map()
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

  return { nodes, edges, out, roots, topLevel, fanouts, armOf }
}

// ── Matching tasks to plan nodes ─────────────────────────────────────────────

// The plan nodes a child of a task at node `n` can be an instance of.
function successorNodes(plan, n, task) {
  const placeholder = task.name === RERUN_ROUTER_TASK
  const next = []
  for (const e of plan.out.get(n) ?? []) {
    const intoRouter = plan.nodes.get(e.dst)?.kind === 'router'
    if (intoRouter && (e.kind === 'router' || e.kind === 'fan_out')) {
      if (placeholder) {
        next.push(e.dst)
        continue
      }
      for (const re of plan.out.get(e.dst) ?? []) {
        if (re.kind === 'router_choice' || re.kind === 'degraded') next.push(re.dst)
      }
    } else {
      next.push(e.dst)
    }
  }
  // A fan-out over zero items submits its collector straight off the dispatcher.
  const fo = plan.fanouts.get(n)
  if (fo?.collector) next.push(fo.collector)

  const unique = [...new Set(next)]
  if (placeholder) {
    const routerName = task.parameters?.router_spec?.router
    return unique.filter((id) => {
      const node = plan.nodes.get(id)
      return node?.kind === 'router' && (routerName == null || node.name === routerName)
    })
  }
  return unique.filter((id) => {
    const node = plan.nodes.get(id)
    return (
      node?.kind === 'task' &&
      node.name === task.name &&
      node.queue === (task.queue ?? 'default') &&
      (task.version == null || node.version === task.version)
    )
  })
}

/**
 * Match each task to the plan node it is an instance of.
 *
 * A task whose id is a plan node id is that node (the top level of a run, a fan-out's
 * collector, and a router placeholder, which takes its router node's id). Everything else
 * is reached from a matched parent. Returns `{nodeOf: Map taskId -> nodeId, ambiguous:
 * Set taskId}`. A task left out of `nodeOf` matches nothing in the plan -- an arm of a
 * fan-out a task function returned at runtime, say.
 */
export function mapTasks(plan, tasks) {
  const nodeOf = new Map()
  const ambiguous = new Set()
  const childrenOf = new Map()
  for (const t of tasks) {
    for (const p of t.parent_ids ?? []) {
      if (!childrenOf.has(p)) childrenOf.set(p, [])
      childrenOf.get(p).push(t)
    }
  }

  const queue = []
  for (const t of tasks) {
    if (plan.nodes.has(t.id)) {
      nodeOf.set(t.id, t.id)
      queue.push(t)
    }
  }
  while (queue.length) {
    const parent = queue.shift()
    for (const child of childrenOf.get(parent.id) ?? []) {
      if (nodeOf.has(child.id)) continue
      const candidates = successorNodes(plan, nodeOf.get(parent.id), child)
      if (!candidates.length) continue
      if (candidates.length > 1) ambiguous.add(child.id)
      nodeOf.set(child.id, candidates[0])
      queue.push(child)
    }
  }
  return { nodeOf, ambiguous }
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

const labelHead = (node) => (node.version ? `${node.name}@${node.version}` : node.name)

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

  // Draw a context's nodes, edges and fan-outs. Returns false if it drew nothing.
  renderContext(ctx, indent) {
    const shown = this.visible(ctx)
    if (!shown.size) return false
    const members = this.order.filter((n) => shown.has(n))
    for (const n of members) this.declare(ctx, n, indent)

    for (const n of members) {
      for (const e of this.plan.out.get(n) ?? []) {
        if (!shown.has(e.dst)) continue
        const src = this.keyOf(ctx, n)
        const dst = this.keyOf(ctx, e.dst)
        const queue = this.plan.nodes.get(e.dst)?.queue
        if (e.kind === 'error' || e.kind === 'degraded') this.edge(src, '-.->', dst, queue)
        else if (e.kind === 'fan_out') this.edge(src, '==>', dst) // dispatcher ==> its rhombus
        else if (e.kind !== 'collect') this.edge(src, '-->', dst, queue)
      }
    }
    for (const n of members) if (this.plan.fanouts.has(n)) this.renderFanout(ctx, n, indent)
    return true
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
      if (this.renderContext(subCtx, indent + '    ')) {
        this.lines.push(`${indent}end`)
        drawn.push(id)
        link()
      } else {
        this.lines.length = start
      }
    }
    const linkEntries = (subCtx, arrow) => () => {
      for (const entry of fo.entries) {
        if (!this.visible(subCtx).has(entry)) continue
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
 * @param plan    the result of `parsePlanDiagram`
 * @param tasks   task records as GET /task-status returns them
 * @param view    one of `VIEWS`
 * @param mapping the result of `mapTasks(plan, tasks)`, if the caller already has it
 */
export function renderView(plan, tasks, view, mapping = null) {
  if (view === VIEWS.PLAN) return renderPlan(plan)
  const { nodeOf } = mapping ?? mapTasks(plan, tasks)
  return new RunRenderer(plan, tasks, nodeOf, view === VIEWS.EXECUTION).render()
}
