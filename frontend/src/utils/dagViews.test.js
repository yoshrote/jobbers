import mermaid from 'mermaid'
import { describe, expect, it } from 'vitest'
import { RERUN_ROUTER_TASK, VIEWS, buildPlan, mapTasks, renderView } from './dagViews'

// Fixtures are specs shaped like the backend's `dag_callbacks` JSON (DAGTaskSpec and the
// callback models in jobbers/models/dag.py, dumped with mode="json").

// ── spec builders ────────────────────────────────────────────────────────────

// Plan ids sort before runtime ids, and both sort in creation order, like ULIDs.
let seq = 0
const planId = () => `01PLAN${String(++seq).padStart(20, '0')}`
let runSeq = 0
const runId = () => `09RUN${String(++runSeq).padStart(21, '0')}`

function spec(name, { queue = 'default', version = 0, parameters = {}, callbacks = [] } = {}) {
  return { id: planId(), name, queue, version, parameters, dag_callbacks: callbacks }
}
const simple = (task, error = null) => ({ type: 'simple', task, error_callback: error })
const onError = (handler) => ({ type: 'error', error_callback: handler })
const routerSpec = (name, candidates) => ({ id: planId(), router: name, version: 0, parameters: {}, candidates })
const routed = (name, candidates, { degraded = null, error = null } = {}) => ({
  type: 'router', router: routerSpec(name, candidates), error_callback: error, degraded_callback: degraded,
})
const fanout = ({ arm = null, perItem = null, collector, error = null }) => ({
  type: 'dynamic_fanout',
  arm_root: arm,
  arm_router: perItem ? routerSpec(perItem.name, perItem.candidates) : null,
  collector,
  fan_in_ttl: 86400,
  error_callback: error,
})

// What `DAGTaskSpec.fresh_copy` does to an arm template when a fan-out dispatches: the same
// tree with new ids. Callback order is reversed, because the runtime rebuilds an instance's
// callbacks through DAGNode and need not keep the template's order.
function freshCopy(s, ids = new Map()) {
  const remap = (id) => {
    if (!ids.has(id)) ids.set(id, runId())
    return ids.get(id)
  }
  const copySpec = (x) => (x ? freshCopy(x, ids) : null)
  const copyRouter = (r) => (r ? { ...r, id: remap(r.id), candidates: r.candidates.map(copySpec) } : null)
  const callbacks = (s.dag_callbacks ?? []).map((cb) => {
    switch (cb.type) {
      case 'simple':
      case 'fan_in':
        return { ...cb, task: copySpec(cb.task), error_callback: copySpec(cb.error_callback) }
      case 'error':
        return { ...cb, error_callback: copySpec(cb.error_callback) }
      case 'router':
        return {
          ...cb,
          router: copyRouter(cb.router),
          error_callback: copySpec(cb.error_callback),
          degraded_callback: copySpec(cb.degraded_callback),
        }
      default:
        return {
          ...cb,
          arm_root: copySpec(cb.arm_root),
          arm_router: copyRouter(cb.arm_router),
          collector: copySpec(cb.collector),
          error_callback: copySpec(cb.error_callback),
        }
    }
  })
  return { ...s, id: remap(s.id), dag_callbacks: callbacks.reverse() }
}

// A task record as GET /task-status returns it, for spec `s`.
function task(s, status, { parents = [], scope = null } = {}) {
  return {
    id: s.id,
    name: s.name,
    version: s.version ?? 0,
    queue: s.queue ?? 'default',
    parameters: s.parameters ?? {},
    status,
    parent_ids: parents,
    scope_id: scope,
    dag_callbacks: s.dag_callbacks ?? [],
  }
}

// An arm instance the way `_dispatch_fanout` makes one: a fresh copy of the arm template,
// its root parented on the dispatcher, under a new scope. `walk(copy, scope, root)` returns
// the rest of the instance's tasks.
function instanceOf(dispatcherTask, template, rootStatus, walk = () => []) {
  const scope = runId()
  const copy = freshCopy(template)
  const root = task(copy, rootStatus, { parents: [dispatcherTask.id], scope })
  return { scope, copy, root, tasks: [root, ...walk(copy, scope, root)] }
}

// The first callback of `s` with `type`, from either a template or a reversed copy.
const cbOf = (s, type) => s.dag_callbacks.find((cb) => cb.type === type)

// A router placeholder: a task under the router node's own id.
const placeholderFor = (router, status, opts) => task({ ...router, name: RERUN_ROUTER_TASK }, status, opts)

// ── diagram assertions ───────────────────────────────────────────────────────

function nodeLine(diagram, id) {
  return diagram.split('\n').find((l) => l.trim().startsWith(`${id}[`) || l.trim().startsWith(`${id}{`))
}
const hasEdge = (diagram, src, arrow, dst) => diagram.split('\n').some((l) => l.trim() === `${src} ${arrow} ${dst}`)
const subgraphs = (diagram) => diagram.split('\n').filter((l) => l.trim().startsWith('subgraph '))

// Lines between `subgraph id` and its matching `end`.
function subgraphBody(diagram, id) {
  const lines = diagram.split('\n')
  const start = lines.findIndex((l) => l.trim().startsWith(`subgraph ${id} `))
  let depth = 0
  const body = []
  for (const l of lines.slice(start)) {
    if (l.trim().startsWith('subgraph ')) depth += 1
    else if (l.trim() === 'end') depth -= 1
    if (depth === 0) break
    body.push(l)
  }
  return body.join('\n')
}

async function expectValidMermaid(diagram) {
  await expect(mermaid.parse(diagram)).resolves.toBeTruthy()
}

// ── fixtures ─────────────────────────────────────────────────────────────────

// fetch --> pick{small | -->|heavy| large};  pick -.-> fallback;  fetch -.->|ops| on_fail;
// small --> report
function routerDag() {
  const report = spec('report')
  const small = spec('small', { callbacks: [simple(report)] })
  const large = spec('large', { queue: 'heavy' })
  const fallback = spec('fallback')
  const onFail = spec('on_fail', { queue: 'ops' })
  const cb = routed('pick', [small, large], { degraded: fallback, error: onFail })
  const fetch = spec('fetch', { callbacks: [cb] })
  return { fetch, pick: cb.router, small, large, fallback, onFail, report }
}

// split ==> process --> step2 --o collect --> notify
function fanoutDag() {
  const notify = spec('notify')
  const collect = spec('collect', { callbacks: [simple(notify)] })
  const step2 = spec('step2')
  const process = spec('process', { callbacks: [simple(step2)] })
  const split = spec('split', { callbacks: [fanout({ arm: process, collector: collect })] })
  return { split, process, step2, collect, notify }
}

// split ==> by_region{ -->|us| process | -->|eu| process } --o collect
function perItemDag() {
  const us = spec('process', { queue: 'us' })
  const eu = spec('process', { queue: 'eu' })
  const collect = spec('collect')
  const cb = fanout({ perItem: { name: 'by_region', candidates: [us, eu] }, collector: collect })
  const split = spec('split', { callbacks: [cb] })
  return { split, byRegion: cb.arm_router, us, eu, collect }
}

// split_batches ==> process_batch ==> process_record --o aggregate_batch --o aggregate_all
function nestedDag() {
  const aggAll = spec('aggregate_all')
  const aggBatch = spec('aggregate_batch')
  const record = spec('process_record')
  const batch = spec('process_batch', { callbacks: [fanout({ arm: record, collector: aggBatch })] })
  const splitBatches = spec('split_batches', { callbacks: [fanout({ arm: batch, collector: aggAll })] })
  return { splitBatches, batch, record, aggBatch, aggAll }
}

// ── building the plan ────────────────────────────────────────────────────────

describe('buildPlan', () => {
  it('reads nodes, router shapes, queues and every edge kind', () => {
    const d = routerDag()
    const plan = buildPlan(d.fetch)
    expect(plan.nodes.size).toBe(7)
    expect(plan.nodes.get(d.pick.id).kind).toBe('router')
    expect(plan.nodes.get(d.large.id)).toMatchObject({ name: 'large', queue: 'heavy', version: 0 })
    const kinds = Object.fromEntries(plan.edges.map((e) => [`${e.src}>${e.dst}`, e.kind]))
    expect(kinds[`${d.fetch.id}>${d.pick.id}`]).toBe('router')
    expect(kinds[`${d.pick.id}>${d.small.id}`]).toBe('router_choice')
    expect(kinds[`${d.fetch.id}>${d.onFail.id}`]).toBe('error')
    expect(kinds[`${d.pick.id}>${d.fallback.id}`]).toBe('degraded')
    expect(kinds[`${d.small.id}>${d.report.id}`]).toBe('chain')
    expect(plan.roots).toEqual([d.fetch.id])
  })

  it('labels name@version(params)', () => {
    const s = spec('fetch', { version: 2, parameters: { limit: 5, tag: 'a b', ids: [1, 2] } })
    expect(buildPlan(s).nodes.get(s.id).label).toBe('fetch@2(limit=5, tag="a b", ids=[1,2])')
  })

  it('splits a fan-out into its arm and the top level, leaves joining the collector', () => {
    const d = fanoutDag()
    const plan = buildPlan(d.split)
    const fo = plan.fanouts.get(d.split.id)
    expect(fo.entries).toEqual([d.process.id])
    expect(fo.collector).toBe(d.collect.id)
    expect(fo.members).toEqual(new Set([d.process.id, d.step2.id]))
    expect(plan.topLevel).toEqual(new Set([d.split.id, d.collect.id, d.notify.id]))
    expect(plan.edges.find((e) => e.src === d.step2.id)).toMatchObject({ dst: d.collect.id, kind: 'collect' })
  })

  it('keeps a per-item rhombus beside its dispatcher, with its candidates as entries', () => {
    const d = perItemDag()
    const fo = buildPlan(d.split).fanouts.get(d.split.id)
    expect(fo.router).toBe(d.byRegion.id)
    expect(fo.entries).toEqual([d.us.id, d.eu.id])
  })

  it('nests a fan-out inside an arm, its collector in the outer arm', () => {
    const d = nestedDag()
    const plan = buildPlan(d.splitBatches)
    expect(plan.fanouts.get(d.splitBatches.id).members).toEqual(new Set([d.batch.id, d.aggBatch.id]))
    expect(plan.fanouts.get(d.batch.id).members).toEqual(new Set([d.record.id]))
    expect(plan.armOf.get(d.record.id)).toBe(d.batch.id)
    expect(plan.armOf.get(d.aggBatch.id)).toBe(d.splitBatches.id)
  })

  it('merges several roots into one graph', () => {
    const a = routerDag()
    const b = fanoutDag()
    const plan = buildPlan(a.fetch, b.split)
    expect(plan.nodes.size).toBe(12)
    expect(plan.roots).toEqual([a.fetch.id, b.split.id])
  })
})

// ── plan view ────────────────────────────────────────────────────────────────

describe('plan view', () => {
  it('draws every branch and error path, with queues on edges and no statuses', async () => {
    const d = routerDag()
    const diagram = renderView(buildPlan(d.fetch), [task(d.fetch, 'completed')], VIEWS.PLAN)
    for (const s of [d.fetch, d.small, d.large, d.fallback, d.onFail, d.report]) expect(nodeLine(diagram, s.id)).toBeTruthy()
    expect(hasEdge(diagram, d.pick.id, '-->|heavy|', d.large.id)).toBe(true)
    expect(hasEdge(diagram, d.fetch.id, '-.->|ops|', d.onFail.id)).toBe(true)
    expect(hasEdge(diagram, d.pick.id, '-.->', d.fallback.id)).toBe(true)
    expect(diagram).not.toMatch(/:::status_/)
    expect(nodeLine(diagram, d.pick.id)).toMatch(/:::router$/)
    await expectValidMermaid(diagram)
  })

  it('labels a root off the default queue from a start marker, in every view', async () => {
    const store = spec('store')
    const fetch = spec('fetch', { queue: 'heavy', callbacks: [simple(store)] })
    const plan = buildPlan(fetch)
    for (const view of Object.values(VIEWS)) {
      const diagram = renderView(plan, [task(fetch, 'completed')], view)
      expect(diagram).toContain('    start((start))')
      expect(hasEdge(diagram, 'start', '-->|heavy|', fetch.id)).toBe(true)
      expect(hasEdge(diagram, fetch.id, '-->', store.id)).toBe(true)
      await expectValidMermaid(diagram)
    }
  })
})

// ── routers, error paths, pending nodes ──────────────────────────────────────

describe('routers and error paths', () => {
  const d = routerDag()
  const plan = buildPlan(d.fetch)

  it('shows only the taken candidate, and the unconditional tail uncoloured', async () => {
    const tasks = [task(d.fetch, 'completed'), task(d.small, 'started', { parents: [d.fetch.id] })]
    for (const view of [VIEWS.SUMMARY, VIEWS.EXECUTION]) {
      const diagram = renderView(plan, tasks, view)
      expect(nodeLine(diagram, d.small.id)).toMatch(/\{STARTED\}"\]:::status_active$/)
      expect(nodeLine(diagram, d.large.id)).toBeUndefined()
      expect(nodeLine(diagram, d.fallback.id)).toBeUndefined()
      expect(nodeLine(diagram, d.onFail.id)).toBeUndefined()
      expect(nodeLine(diagram, d.report.id)).toBe(`    ${d.report.id}["report"]`)
      expect(hasEdge(diagram, d.small.id, '-->', d.report.id)).toBe(true)
      expect(nodeLine(diagram, d.pick.id)).toMatch(/:::router$/)
      await expectValidMermaid(diagram)
    }
  })

  it('shows an error path only once it fires', () => {
    const tasks = [task(d.fetch, 'failed'), task(d.onFail, 'completed', { parents: [d.fetch.id] })]
    const diagram = renderView(plan, tasks, VIEWS.SUMMARY)
    expect(nodeLine(diagram, d.onFail.id)).toMatch(/:::status_done$/)
    expect(hasEdge(diagram, d.fetch.id, '-.->|ops|', d.onFail.id)).toBe(true)
    expect(nodeLine(diagram, d.small.id)).toBeUndefined()
  })

  it('colours a halted router from its placeholder', () => {
    const placeholder = placeholderFor(d.pick, 'failed', { parents: [d.fetch.id] })
    const diagram = renderView(plan, [task(d.fetch, 'completed'), placeholder], VIEWS.SUMMARY)
    expect(nodeLine(diagram, d.pick.id)).toBe(`    ${d.pick.id}{"pick{FAILED}"}:::status_error`)
    expect(nodeLine(diagram, d.small.id)).toBeUndefined()
  })

  it('shows a taken degraded path, and the rhombus as degraded rather than green', () => {
    const tasks = [
      task(d.fetch, 'completed'),
      placeholderFor(d.pick, 'completed', { parents: [d.fetch.id] }),
      task(d.fallback, 'completed', { parents: [d.fetch.id] }),
    ]
    const diagram = renderView(plan, tasks, VIEWS.EXECUTION)
    expect(nodeLine(diagram, d.pick.id)).toMatch(/:::status_degraded$/)
    expect(hasEdge(diagram, d.pick.id, '-.->', d.fallback.id)).toBe(true)
  })
})

// ── fan-outs ─────────────────────────────────────────────────────────────────

describe('fan-out', () => {
  const d = fanoutDag()
  const plan = buildPlan(d.split)
  const splitTask = task(d.split, 'completed')
  const withStep = (status) => (copy, scope, root) => [task(cbOf(copy, 'simple').task, status, { parents: [root.id], scope })]
  const instances = [
    instanceOf(splitTask, d.process, 'completed', withStep('completed')),
    instanceOf(splitTask, d.process, 'completed', withStep('failed')),
    instanceOf(splitTask, d.process, 'completed', withStep('completed')),
  ]
  const tasks = [splitTask, ...instances.flatMap((i) => i.tasks)]

  it('maps every instance task back to its template node', () => {
    const { nodeOf } = mapTasks(plan, tasks)
    for (const inst of instances) {
      expect(nodeOf.get(inst.tasks[0].id)).toBe(d.process.id)
      expect(nodeOf.get(inst.tasks[1].id)).toBe(d.step2.id)
    }
  })

  it('summary draws the arm once with aggregate statuses', async () => {
    const diagram = renderView(plan, tasks, VIEWS.SUMMARY)
    expect(subgraphs(diagram)).toEqual([`    subgraph fo_${d.split.id} ["3 items"]`])
    expect(nodeLine(diagram, d.process.id)).toMatch(/\{COMPLETED ×3\}"\]:::status_done$/)
    expect(nodeLine(diagram, d.step2.id)).toMatch(/\{FAILED ×1 · COMPLETED ×2\}"\]:::status_error$/)
    expect(hasEdge(diagram, d.split.id, '==>', d.process.id)).toBe(true)
    expect(hasEdge(diagram, `fo_${d.split.id}`, '--o', d.collect.id)).toBe(true)
    // The collector and what follows it have not run: drawn, uncoloured.
    expect(nodeLine(diagram, d.collect.id)).toBe(`    ${d.collect.id}["collect"]`)
    expect(nodeLine(diagram, d.notify.id)).toBe(`    ${d.notify.id}["notify"]`)
    await expectValidMermaid(diagram)
  })

  it('execution draws one subgraph per instance, in item order', async () => {
    const diagram = renderView(plan, tasks, VIEWS.EXECUTION)
    expect(subgraphs(diagram)).toEqual(instances.map((inst, i) => `    subgraph in_${inst.scope} ["item ${i + 1}"]`))
    for (const inst of instances) {
      const [root, step] = inst.tasks
      const body = subgraphBody(diagram, `in_${inst.scope}`)
      expect(body).toContain(`${root.id}["process{COMPLETED}"]`)
      expect(body).toContain(`${step.id}["step2{${step.status.toUpperCase()}}"]`)
      expect(hasEdge(diagram, d.split.id, '-->', root.id)).toBe(true)
      expect(hasEdge(diagram, root.id, '-->', step.id)).toBe(true)
      expect(hasEdge(diagram, `in_${inst.scope}`, '--o', d.collect.id)).toBe(true)
    }
    expect(nodeLine(diagram, d.process.id)).toBeUndefined()
    await expectValidMermaid(diagram)
  })

  it('draws the arm template uncoloured while the dispatcher is still running', async () => {
    const running = [task(d.split, 'started')]
    for (const view of [VIEWS.SUMMARY, VIEWS.EXECUTION]) {
      const diagram = renderView(plan, running, view)
      expect(subgraphs(diagram)).toEqual([`    subgraph in_${d.split.id}_p ["pending"]`])
      expect(diagram).toMatch(/\["process"\]\n/)
      expect(diagram).not.toMatch(/process\{/)
      await expectValidMermaid(diagram)
    }
  })

  it('joins the dispatcher straight to the collector when there were no items', () => {
    const empty = [task(d.split, 'completed'), task(d.collect, 'completed', { parents: [d.split.id] })]
    const diagram = renderView(plan, empty, VIEWS.SUMMARY)
    expect(subgraphs(diagram)).toEqual([])
    expect(hasEdge(diagram, d.split.id, '--o', d.collect.id)).toBe(true)
  })

  it('places arm roots exactly when the collector shares their name', () => {
    // Name matching once made the collector a candidate for every same-named arm root, and
    // flagged each as ambiguous. Placement is by id now.
    const collector = spec('process')
    const arm = spec('process')
    const dispatcher = spec('dispatch', { callbacks: [fanout({ arm, collector })] })
    const p = buildPlan(dispatcher)
    const dt = task(dispatcher, 'completed')
    const insts = [0, 1, 2].map(() => instanceOf(dt, arm, 'completed'))
    const done = task(collector, 'completed', { parents: insts.map((i) => i.root.id) })
    const { nodeOf } = mapTasks(p, [dt, ...insts.flatMap((i) => i.tasks), done])
    for (const inst of insts) expect(nodeOf.get(inst.root.id)).toBe(arm.id)
    expect(nodeOf.get(done.id)).toBe(collector.id)
  })
})

describe('per-item router fan-out', () => {
  const d = perItemDag()
  const plan = buildPlan(d.split)
  const splitTask = task(d.split, 'completed')

  it('shows only the candidates some item was routed to', async () => {
    const us = instanceOf(splitTask, d.us, 'completed')
    const us2 = instanceOf(splitTask, d.us, 'completed')
    const tasks = [splitTask, ...us.tasks, ...us2.tasks]
    expect(mapTasks(plan, tasks).nodeOf.get(us.root.id)).toBe(d.us.id)

    const summary = renderView(plan, tasks, VIEWS.SUMMARY)
    expect(nodeLine(summary, d.us.id)).toMatch(/process\{COMPLETED ×2\}/)
    expect(nodeLine(summary, d.eu.id)).toBeUndefined()
    expect(hasEdge(summary, d.split.id, '==>', d.byRegion.id)).toBe(true)
    expect(hasEdge(summary, d.byRegion.id, '-->|us|', d.us.id)).toBe(true)
    await expectValidMermaid(summary)

    const execution = renderView(plan, tasks, VIEWS.EXECUTION)
    expect(subgraphs(execution)).toHaveLength(2)
    expect(hasEdge(execution, d.byRegion.id, '-->|us|', us.root.id)).toBe(true)
    expect(hasEdge(execution, d.byRegion.id, '-->|us|', us2.root.id)).toBe(true)
    await expectValidMermaid(execution)
  })

  it('colours the rhombus from a per-item placeholder, with no arms', () => {
    const placeholder = placeholderFor(d.byRegion, 'failed', { parents: [d.split.id] })
    const diagram = renderView(plan, [splitTask, placeholder], VIEWS.EXECUTION)
    expect(nodeLine(diagram, d.byRegion.id)).toMatch(/:::status_error$/)
    expect(subgraphs(diagram)).toEqual([])
    expect(hasEdge(diagram, d.byRegion.id, '--o', d.collect.id)).toBe(true)
  })
})

describe('router inside an arm', () => {
  // split ==> inspect --> triage{fix | skip} --o collect
  const fix = spec('fix')
  const skip = spec('skip')
  const triageCb = routed('triage', [fix, skip])
  const inspect = spec('inspect', { callbacks: [triageCb] })
  const collect = spec('collect')
  const split = spec('split', { callbacks: [fanout({ arm: inspect, collector: collect })] })
  const plan = buildPlan(split)

  it('places each instance’s choice and placeholder in that instance', () => {
    const splitTask = task(split, 'completed')
    // The choice keeps its candidate's id in the instance copy, as submit_router_choice does.
    const fixed = instanceOf(splitTask, inspect, 'completed', (copy, scope, root) => {
      const choice = cbOf(copy, 'router').router.candidates.find((c) => c.name === 'fix')
      return [task(choice, 'completed', { parents: [root.id], scope })]
    })
    // The placeholder takes the instance's router id, as build_router_placeholder does.
    const halted = instanceOf(splitTask, inspect, 'completed', (copy, scope, root) => [
      placeholderFor(cbOf(copy, 'router').router, 'failed', { parents: [root.id], scope }),
    ])
    const placeholder = halted.tasks[1]
    const tasks = [splitTask, ...fixed.tasks, ...halted.tasks]

    const { nodeOf } = mapTasks(plan, tasks)
    expect(nodeOf.get(placeholder.id)).toBe(triageCb.router.id)
    expect(nodeOf.get(fixed.tasks[1].id)).toBe(fix.id)

    const execution = renderView(plan, tasks, VIEWS.EXECUTION)
    const haltedBody = subgraphBody(execution, `in_${halted.scope}`)
    expect(haltedBody).toContain(`${placeholder.id}{"triage{FAILED}"}:::status_error`)
    expect(haltedBody).not.toContain('fix')
    const fixedBody = subgraphBody(execution, `in_${fixed.scope}`)
    expect(fixedBody).toMatch(/\{"triage"\}:::router/)
    expect(fixedBody).toContain(`${fixed.tasks[1].id}["fix{COMPLETED}"]`)

    const summary = renderView(plan, tasks, VIEWS.SUMMARY)
    expect(nodeLine(summary, triageCb.router.id)).toMatch(/:::status_error$/)
    expect(nodeLine(summary, fix.id)).toBeTruthy()
    expect(nodeLine(summary, skip.id)).toBeUndefined()
  })

  it('pairs an instance’s error handler with the template’s, whatever the callback order', () => {
    // inspect --> fix, with inspect -.->|ops| alert riding on that edge, plus a second,
    // leaf-style handler: the copy holds them in the opposite order.
    const fix2 = spec('fix')
    const alert = spec('alert', { queue: 'ops' })
    const other = spec('page_oncall')
    const arm = spec('inspect', { callbacks: [simple(fix2, alert), onError(other)] })
    const sp = spec('split', { callbacks: [fanout({ arm, collector: spec('collect') })] })
    const p = buildPlan(sp)
    const st = task(sp, 'completed')
    const inst = instanceOf(st, arm, 'failed', (copy, scope, root) => [
      task(cbOf(copy, 'simple').error_callback, 'completed', { parents: [root.id], scope }),
      task(cbOf(copy, 'error').error_callback, 'completed', { parents: [root.id], scope }),
    ])
    const { nodeOf } = mapTasks(p, [st, ...inst.tasks])
    expect(nodeOf.get(inst.tasks[1].id)).toBe(alert.id)
    expect(nodeOf.get(inst.tasks[2].id)).toBe(other.id)
  })
})

describe('nested fan-out', () => {
  const d = nestedDag()
  const plan = buildPlan(d.splitBatches)
  const top = task(d.splitBatches, 'completed')

  // Two outer instances, each fanning out over two records and collecting them in an
  // aggregate_batch whose id is minted per outer instance (its parents are the terminals).
  function outer() {
    const batch = instanceOf(top, d.batch, 'completed')
    const innerCb = cbOf(batch.copy, 'dynamic_fanout')
    const records = [0, 1].map(() => instanceOf(batch.root, innerCb.arm_root, 'completed'))
    const agg = task(innerCb.collector, 'completed', { parents: records.map((r) => r.root.id), scope: batch.scope })
    return { batch, records, agg, tasks: [...batch.tasks, ...records.flatMap((r) => r.tasks), agg] }
  }
  const outers = [outer(), outer()]
  const tasks = [top, ...outers.flatMap((o) => o.tasks)]

  it('maps across both levels of re-minted ids', () => {
    const { nodeOf } = mapTasks(plan, tasks)
    for (const o of outers) {
      expect(nodeOf.get(o.batch.root.id)).toBe(d.batch.id)
      expect(nodeOf.get(o.agg.id)).toBe(d.aggBatch.id)
      for (const r of o.records) expect(nodeOf.get(r.root.id)).toBe(d.record.id)
    }
  })

  it('summary aggregates the inner arm across every outer instance', async () => {
    const diagram = renderView(plan, tasks, VIEWS.SUMMARY)
    expect(nodeLine(diagram, d.record.id)).toMatch(/\{COMPLETED ×4\}/)
    expect(nodeLine(diagram, d.aggBatch.id)).toMatch(/\{COMPLETED ×2\}/)
    expect(subgraphBody(diagram, `fo_${d.splitBatches.id}`)).toContain(`subgraph fo_${d.batch.id} ["4 items"]`)
    await expectValidMermaid(diagram)
  })

  it('execution nests inner instances inside the outer instance that started them', async () => {
    const diagram = renderView(plan, tasks, VIEWS.EXECUTION)
    for (const o of outers) {
      const body = subgraphBody(diagram, `in_${o.batch.scope}`)
      for (const r of o.records) expect(body).toContain(`subgraph in_${r.scope} `)
      expect(body).toContain(`${o.agg.id}["aggregate_batch{COMPLETED}"]`)
      for (const r of o.records) expect(hasEdge(diagram, `in_${r.scope}`, '--o', o.agg.id)).toBe(true)
      expect(hasEdge(diagram, `in_${o.batch.scope}`, '--o', d.aggAll.id)).toBe(true)
    }
    expect(subgraphs(diagram)).toHaveLength(6)
    await expectValidMermaid(diagram)
  })

  it('places an inner collector whose parent is not an arm leaf', () => {
    // Name matching once found a collector only through a `--o` edge. Here the arm is
    // x --> route{c} --> c --o inner_collect; route declines, so the arm's terminal -- the
    // collector's only parent -- is x, which has no `--o` edge. Placement is by id now.
    const c = spec('c')
    const x = spec('x', { callbacks: [routed('route', [c])] })
    const innerCollector = spec('inner_collect')
    const dispatcher = spec('dispatch', { callbacks: [fanout({ arm: x, collector: innerCollector })] })
    const root = spec('root', { callbacks: [fanout({ arm: dispatcher, collector: spec('outer_collect') })] })
    const p = buildPlan(root)

    const rootTask = task(root, 'completed')
    const outerInst = instanceOf(rootTask, dispatcher, 'completed')
    const inner = cbOf(outerInst.copy, 'dynamic_fanout')
    const xInst = instanceOf(outerInst.root, inner.arm_root, 'completed')
    const collectorTask = task(inner.collector, 'completed', { parents: [xInst.root.id], scope: outerInst.scope })
    const all = [rootTask, ...outerInst.tasks, ...xInst.tasks, collectorTask]

    expect(mapTasks(p, all).nodeOf.get(collectorTask.id)).toBe(innerCollector.id)
    const diagram = renderView(p, all, VIEWS.SUMMARY)
    expect(nodeLine(diagram, innerCollector.id)).toMatch(/inner_collect\{COMPLETED\}/)
    expect(diagram).not.toMatch(/lo_\d/)
  })
})

describe('tasks the plan does not describe', () => {
  // A task function returned a DynamicFanOut: its arms and collector are in no spec.
  const gen = spec('generate')
  const plan = buildPlan(gen)
  const genTask = task(gen, 'completed')
  const works = [0, 1, 2, 3, 4].map(() => task({ id: runId(), name: 'work' }, 'completed', { parents: [gen.id], scope: runId() }))
  const gather = task({ id: runId(), name: 'gather' }, 'started', { parents: works.map((w) => w.id) })
  const tasks = [genTask, ...works, gather]

  it('summary groups same-named siblings into one node', async () => {
    const diagram = renderView(plan, tasks, VIEWS.SUMMARY)
    expect(diagram).toMatch(/lo_0\["work\{COMPLETED ×5\}"\]:::status_done/)
    expect(diagram).toMatch(/lo_1\["gather\{STARTED\}"\]:::status_active/)
    expect(hasEdge(diagram, gen.id, '-->', 'lo_0')).toBe(true)
    expect(hasEdge(diagram, 'lo_0', '-->', 'lo_1')).toBe(true)
    await expectValidMermaid(diagram)
  })

  it('execution draws each task', () => {
    const diagram = renderView(plan, tasks, VIEWS.EXECUTION)
    for (const w of works) {
      expect(hasEdge(diagram, gen.id, '-->', w.id)).toBe(true)
      expect(hasEdge(diagram, w.id, '-->', gather.id)).toBe(true)
    }
  })
})
