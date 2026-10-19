import mermaid from 'mermaid'
import { describe, expect, it } from 'vitest'
import { RERUN_ROUTER_TASK, VIEWS, mapTasks, parsePlanDiagram, renderView } from './dagViews'

// Plan diagrams below are verbatim `dag_spec_to_mermaid` output (classDef block trimmed),
// so these tests exercise the parser against what the backend actually emits.

const CLASSDEFS = `
    classDef completed fill:#90EE90,stroke:#2D862D,color:#000
    classDef router    fill:#E6D7FF,stroke:#7A4FBF,color:#000`

// A["fetch"] --> R{"pick"} --> B["small"] | -->|heavy| C["large"];  R -.-> D["fallback"];
// A -.-> E["on_fail"];  B --> F["report"]
const ROUTER_PLAN = `flowchart TD

    01M57W1NVQFFGDNMPPWSZDD46H["fetch"]
    01M57W1NVSFX7MXJ349T5TEYSF{"pick"}:::router
    01M57W1NVQFFGDNMPPWSZDD46N["on_fail"]
    01M57W1NVQFFGDNMPPWSZDD46M["fallback"]
    01M57W1NVQFFGDNMPPWSZDD46J["small"]
    01M57W1NVQFFGDNMPPWSZDD46P["report"]
    01M57W1NVQFFGDNMPPWSZDD46K["large"]

    01M57W1NVQFFGDNMPPWSZDD46H --> 01M57W1NVSFX7MXJ349T5TEYSF
    01M57W1NVSFX7MXJ349T5TEYSF --> 01M57W1NVQFFGDNMPPWSZDD46J
    01M57W1NVSFX7MXJ349T5TEYSF -->|heavy| 01M57W1NVQFFGDNMPPWSZDD46K
    01M57W1NVQFFGDNMPPWSZDD46H -.-> 01M57W1NVQFFGDNMPPWSZDD46N
    01M57W1NVSFX7MXJ349T5TEYSF -.-> 01M57W1NVQFFGDNMPPWSZDD46M
    01M57W1NVQFFGDNMPPWSZDD46J --> 01M57W1NVQFFGDNMPPWSZDD46P
${CLASSDEFS}`
const R = {
  fetch: '01M57W1NVQFFGDNMPPWSZDD46H',
  pick: '01M57W1NVSFX7MXJ349T5TEYSF',
  onFail: '01M57W1NVQFFGDNMPPWSZDD46N',
  fallback: '01M57W1NVQFFGDNMPPWSZDD46M',
  small: '01M57W1NVQFFGDNMPPWSZDD46J',
  report: '01M57W1NVQFFGDNMPPWSZDD46P',
  large: '01M57W1NVQFFGDNMPPWSZDD46K',
}

// A["split"] ==> B["process"] --> S["step2"] --o C["collect"] --> Z["notify"]
const FANOUT_PLAN = `flowchart TD

    01M57W1NVSFX7MXJ349T5TEYSG["split"]
    01M57W1NVSFX7MXJ349T5TEYSH["process"]
    01M57W1NVSFX7MXJ349T5TEYSJ["step2"]
    01M57W1NVSFX7MXJ349T5TEYSK["collect"]
    01M57W1NVSFX7MXJ349T5TEYSM["notify"]

    01M57W1NVSFX7MXJ349T5TEYSG ==> 01M57W1NVSFX7MXJ349T5TEYSH
    01M57W1NVSFX7MXJ349T5TEYSH --> 01M57W1NVSFX7MXJ349T5TEYSJ
    01M57W1NVSFX7MXJ349T5TEYSJ --o 01M57W1NVSFX7MXJ349T5TEYSK
    01M57W1NVSFX7MXJ349T5TEYSK --> 01M57W1NVSFX7MXJ349T5TEYSM
${CLASSDEFS}`
const F = {
  split: '01M57W1NVSFX7MXJ349T5TEYSG',
  process: '01M57W1NVSFX7MXJ349T5TEYSH',
  step2: '01M57W1NVSFX7MXJ349T5TEYSJ',
  collect: '01M57W1NVSFX7MXJ349T5TEYSK',
  notify: '01M57W1NVSFX7MXJ349T5TEYSM',
}

// A["split"] ==> R{"by_region"} -->|us| US["process"] | -->|eu| EU["process"]; both --o C["collect"]
const PER_ITEM_PLAN = `flowchart TD

    01M57W1NVTBV3587NFXRZKF2XE["split"]
    01M57W1NVTBV3587NFXRZKF2XJ{"by_region"}:::router
    01M57W1NVTBV3587NFXRZKF2XF["process"]
    01M57W1NVTBV3587NFXRZKF2XG["process"]
    01M57W1NVTBV3587NFXRZKF2XH["collect"]

    01M57W1NVTBV3587NFXRZKF2XE ==> 01M57W1NVTBV3587NFXRZKF2XJ
    01M57W1NVTBV3587NFXRZKF2XJ -->|us| 01M57W1NVTBV3587NFXRZKF2XF
    01M57W1NVTBV3587NFXRZKF2XJ -->|eu| 01M57W1NVTBV3587NFXRZKF2XG
    01M57W1NVTBV3587NFXRZKF2XF --o 01M57W1NVTBV3587NFXRZKF2XH
    01M57W1NVTBV3587NFXRZKF2XG --o 01M57W1NVTBV3587NFXRZKF2XH
${CLASSDEFS}`
const P = {
  split: '01M57W1NVTBV3587NFXRZKF2XE',
  byRegion: '01M57W1NVTBV3587NFXRZKF2XJ',
  us: '01M57W1NVTBV3587NFXRZKF2XF',
  eu: '01M57W1NVTBV3587NFXRZKF2XG',
  collect: '01M57W1NVTBV3587NFXRZKF2XH',
}

// A["split_batches"] ==> B["process_batch"] ==> R["process_record"] --o D["aggregate_batch"] --o C["aggregate_all"]
const NESTED_PLAN = `flowchart TD

    01M57W1NVTBV3587NFXRZKF2XK["split_batches"]
    01M57W1NVTBV3587NFXRZKF2XM["process_batch"]
    01M57W1NVTBV3587NFXRZKF2XN["process_record"]
    01M57W1NVTBV3587NFXRZKF2XP["aggregate_batch"]
    01M57W1NVTBV3587NFXRZKF2XQ["aggregate_all"]

    01M57W1NVTBV3587NFXRZKF2XK ==> 01M57W1NVTBV3587NFXRZKF2XM
    01M57W1NVTBV3587NFXRZKF2XM ==> 01M57W1NVTBV3587NFXRZKF2XN
    01M57W1NVTBV3587NFXRZKF2XN --o 01M57W1NVTBV3587NFXRZKF2XP
    01M57W1NVTBV3587NFXRZKF2XP --o 01M57W1NVTBV3587NFXRZKF2XQ
${CLASSDEFS}`
const N = {
  splitBatches: '01M57W1NVTBV3587NFXRZKF2XK',
  batch: '01M57W1NVTBV3587NFXRZKF2XM',
  record: '01M57W1NVTBV3587NFXRZKF2XN',
  aggBatch: '01M57W1NVTBV3587NFXRZKF2XP',
  aggAll: '01M57W1NVTBV3587NFXRZKF2XQ',
}

// A["split"] ==> B["inspect"] --> R{"triage"} --> X["fix"] | Y["skip"]; both --o C["collect"]
const ARM_ROUTER_PLAN = `flowchart TD

    01M57W1NVTBV3587NFXRZKF2XR["split"]
    01M57W1NVTBV3587NFXRZKF2XS["inspect"]
    01M57W1NVTBV3587NFXRZKF2XX{"triage"}:::router
    01M57W1NVTBV3587NFXRZKF2XT["fix"]
    01M57W1NVTBV3587NFXRZKF2XV["skip"]
    01M57W1NVTBV3587NFXRZKF2XW["collect"]

    01M57W1NVTBV3587NFXRZKF2XR ==> 01M57W1NVTBV3587NFXRZKF2XS
    01M57W1NVTBV3587NFXRZKF2XS --> 01M57W1NVTBV3587NFXRZKF2XX
    01M57W1NVTBV3587NFXRZKF2XX --> 01M57W1NVTBV3587NFXRZKF2XT
    01M57W1NVTBV3587NFXRZKF2XX --> 01M57W1NVTBV3587NFXRZKF2XV
    01M57W1NVTBV3587NFXRZKF2XT --o 01M57W1NVTBV3587NFXRZKF2XW
    01M57W1NVTBV3587NFXRZKF2XV --o 01M57W1NVTBV3587NFXRZKF2XW
${CLASSDEFS}`
const AR = {
  split: '01M57W1NVTBV3587NFXRZKF2XR',
  inspect: '01M57W1NVTBV3587NFXRZKF2XS',
  triage: '01M57W1NVTBV3587NFXRZKF2XX',
  fix: '01M57W1NVTBV3587NFXRZKF2XT',
  skip: '01M57W1NVTBV3587NFXRZKF2XV',
  collect: '01M57W1NVTBV3587NFXRZKF2XW',
}

// ── helpers ──────────────────────────────────────────────────────────────────

// Runtime-minted ids sort after the plan's and in creation order, like ULIDs.
let seq = 0
const freshId = () => `09RUN${String(++seq).padStart(21, '0')}`

function task(id, name, status, { parents = [], scope = null, queue = 'default', version = 0, parameters = {} } = {}) {
  return { id, name, status, queue, version, parameters, parent_ids: parents, scope_id: scope }
}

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

// An arm instance the way `_dispatch_fanout` makes one: fresh ids for every node in the
// arm, a fresh scope, the arm root parented on the dispatcher, the rest on their predecessor.
function armInstance(dispatcherId, chain, statuses) {
  const scope = freshId()
  const out = []
  let parent = dispatcherId
  chain.forEach(([name, opts = {}], i) => {
    const t = task(freshId(), name, statuses[i], { ...opts, parents: [parent], scope })
    out.push(t)
    parent = t.id
  })
  return { scope, tasks: out }
}

async function expectValidMermaid(diagram) {
  await expect(mermaid.parse(diagram)).resolves.toBeTruthy()
}

// ── parsing ──────────────────────────────────────────────────────────────────

describe('parsePlanDiagram', () => {
  it('reads nodes, router shapes and every edge kind', () => {
    const plan = parsePlanDiagram(ROUTER_PLAN)
    expect(plan.nodes.size).toBe(7)
    expect(plan.nodes.get(R.pick).kind).toBe('router')
    expect(plan.nodes.get(R.large)).toMatchObject({ name: 'large', queue: 'heavy', version: 0 })
    const kinds = Object.fromEntries(plan.edges.map((e) => [`${e.src}>${e.dst}`, e.kind]))
    expect(kinds[`${R.fetch}>${R.pick}`]).toBe('router')
    expect(kinds[`${R.pick}>${R.small}`]).toBe('router_choice')
    expect(kinds[`${R.fetch}>${R.onFail}`]).toBe('error')
    expect(kinds[`${R.pick}>${R.fallback}`]).toBe('degraded')
    expect(kinds[`${R.small}>${R.report}`]).toBe('chain')
    expect(plan.roots).toEqual([R.fetch])
  })

  it('parses name@version(params), strips a status suffix, and takes the queue from a start marker', () => {
    const plan = parsePlanDiagram(
      'flowchart TD\n    start((start))\n    X1["fetch@2(limit=5, tag=\\"a b\\"){COMPLETED}"]:::completed\n    start -->|heavy| X1'
    )
    expect(plan.nodes.get('X1')).toMatchObject({ name: 'fetch', version: 2, queue: 'heavy' })
    expect(plan.nodes.get('X1').label).toBe('fetch@2(limit=5, tag=\\"a b\\")')
    expect(plan.nodes.has('start')).toBe(false)
    expect(plan.roots).toEqual(['X1'])
    expect(plan.edges).toEqual([])
  })

  it('reads a node queue off the edges into it', () => {
    const plan = parsePlanDiagram(ROUTER_PLAN)
    expect(plan.nodes.get(R.large).queue).toBe('heavy')
    expect(plan.nodes.get(R.small).queue).toBe('default')
    expect(plan.nodes.get(R.pick).queue).toBeNull()
  })

  it('splits a fan-out into its arm and the top level', () => {
    const plan = parsePlanDiagram(FANOUT_PLAN)
    const fo = plan.fanouts.get(F.split)
    expect(fo.entries).toEqual([F.process])
    expect(fo.collector).toBe(F.collect)
    expect([...fo.members].sort()).toEqual([F.process, F.step2].sort())
    expect([...plan.topLevel].sort()).toEqual([F.split, F.collect, F.notify].sort())
  })

  it('keeps a per-item rhombus beside its dispatcher, with its candidates as entries', () => {
    const plan = parsePlanDiagram(PER_ITEM_PLAN)
    const fo = plan.fanouts.get(P.split)
    expect(fo.router).toBe(P.byRegion)
    expect(fo.entries.sort()).toEqual([P.us, P.eu].sort())
    expect(plan.topLevel.has(P.byRegion)).toBe(true)
  })

  it('nests a fan-out inside an arm, its collector in the outer arm', () => {
    const plan = parsePlanDiagram(NESTED_PLAN)
    expect(plan.fanouts.get(N.splitBatches).members).toEqual(new Set([N.batch, N.aggBatch]))
    expect(plan.fanouts.get(N.batch).members).toEqual(new Set([N.record]))
    expect(plan.armOf.get(N.record)).toBe(N.batch)
    expect(plan.armOf.get(N.aggBatch)).toBe(N.splitBatches)
  })

  it('merges several roots into one graph', () => {
    const plan = parsePlanDiagram(ROUTER_PLAN, FANOUT_PLAN)
    expect(plan.nodes.size).toBe(12)
    expect(plan.roots.sort()).toEqual([R.fetch, F.split].sort())
  })
})

// ── plan view ────────────────────────────────────────────────────────────────

describe('plan view', () => {
  it('draws every branch and error path, with no statuses', async () => {
    const plan = parsePlanDiagram(ROUTER_PLAN)
    const done = [task(R.fetch, 'fetch', 'completed')]
    const diagram = renderView(plan, done, VIEWS.PLAN)
    for (const id of Object.values(R)) expect(nodeLine(diagram, id)).toBeTruthy()
    expect(hasEdge(diagram, R.pick, '-->|heavy|', R.large)).toBe(true)
    expect(hasEdge(diagram, R.fetch, '-.->', R.onFail)).toBe(true)
    expect(hasEdge(diagram, R.pick, '-.->', R.fallback)).toBe(true)
    expect(diagram).not.toMatch(/:::status_/)
    expect(nodeLine(diagram, R.pick)).toMatch(/:::router$/)
    await expectValidMermaid(diagram)
  })
})

describe('root queue', () => {
  const plan = parsePlanDiagram('flowchart TD\n    start((start))\n    0A["fetch"]\n    0B["store"]\n    start -->|heavy| 0A\n    0A --> 0B')

  it('draws the start marker in every view', async () => {
    const tasks = [task('0A', 'fetch', 'completed', { queue: 'heavy' })]
    for (const view of Object.values(VIEWS)) {
      const diagram = renderView(plan, tasks, view)
      expect(diagram).toContain('    start((start))')
      expect(hasEdge(diagram, 'start', '-->|heavy|', '0A')).toBe(true)
      expect(hasEdge(diagram, '0A', '-->', '0B')).toBe(true)
      await expectValidMermaid(diagram)
    }
  })
})

// ── routers, error paths, pending nodes ──────────────────────────────────────

describe('routers and error paths', () => {
  const plan = parsePlanDiagram(ROUTER_PLAN)

  it('shows only the taken candidate, and the unconditional tail uncoloured', async () => {
    const tasks = [task(R.fetch, 'fetch', 'completed'), task(R.small, 'small', 'started', { parents: [R.fetch] })]
    for (const view of [VIEWS.SUMMARY, VIEWS.EXECUTION]) {
      const diagram = renderView(plan, tasks, view)
      expect(nodeLine(diagram, R.small)).toMatch(/\{STARTED\}"\]:::status_active$/)
      expect(nodeLine(diagram, R.large)).toBeUndefined()
      expect(nodeLine(diagram, R.fallback)).toBeUndefined()
      expect(nodeLine(diagram, R.onFail)).toBeUndefined()
      expect(nodeLine(diagram, R.report)).toBe(`    ${R.report}["report"]`)
      expect(hasEdge(diagram, R.small, '-->', R.report)).toBe(true)
      expect(nodeLine(diagram, R.pick)).toMatch(/:::router$/)
      await expectValidMermaid(diagram)
    }
  })

  it('shows an error path only once it fires', () => {
    const tasks = [
      task(R.fetch, 'fetch', 'failed'),
      task(R.onFail, 'on_fail', 'completed', { parents: [R.fetch] }),
    ]
    const diagram = renderView(plan, tasks, VIEWS.SUMMARY)
    expect(nodeLine(diagram, R.onFail)).toMatch(/:::status_done$/)
    expect(hasEdge(diagram, R.fetch, '-.->', R.onFail)).toBe(true)
    expect(nodeLine(diagram, R.small)).toBeUndefined()
  })

  it('colours a halted router from its placeholder', () => {
    const tasks = [
      task(R.fetch, 'fetch', 'completed'),
      task(R.pick, RERUN_ROUTER_TASK, 'failed', { parents: [R.fetch], parameters: { router_spec: { router: 'pick' } } }),
    ]
    const diagram = renderView(plan, tasks, VIEWS.SUMMARY)
    expect(nodeLine(diagram, R.pick)).toBe(`    ${R.pick}{"pick{FAILED}"}:::status_error`)
    expect(nodeLine(diagram, R.small)).toBeUndefined()
  })

  it('shows a taken degraded path, and the rhombus as degraded rather than green', () => {
    const tasks = [
      task(R.fetch, 'fetch', 'completed'),
      task(R.pick, RERUN_ROUTER_TASK, 'completed', { parents: [R.fetch], parameters: { router_spec: { router: 'pick' } } }),
      task(R.fallback, 'fallback', 'completed', { parents: [R.fetch] }),
    ]
    const diagram = renderView(plan, tasks, VIEWS.EXECUTION)
    expect(nodeLine(diagram, R.pick)).toMatch(/:::status_degraded$/)
    expect(hasEdge(diagram, R.pick, '-.->', R.fallback)).toBe(true)
  })
})

// ── fan-outs ─────────────────────────────────────────────────────────────────

describe('fan-out', () => {
  const plan = parsePlanDiagram(FANOUT_PLAN)
  const instances = [
    armInstance(F.split, [['process'], ['step2']], ['completed', 'completed']),
    armInstance(F.split, [['process'], ['step2']], ['completed', 'failed']),
    armInstance(F.split, [['process'], ['step2']], ['completed', 'completed']),
  ]
  const tasks = [task(F.split, 'split', 'completed'), ...instances.flatMap((i) => i.tasks)]

  it('maps every instance task back to its template node', () => {
    const { nodeOf, ambiguous } = mapTasks(plan, tasks)
    for (const inst of instances) {
      expect(nodeOf.get(inst.tasks[0].id)).toBe(F.process)
      expect(nodeOf.get(inst.tasks[1].id)).toBe(F.step2)
    }
    expect(ambiguous.size).toBe(0)
  })

  it('summary draws the arm once with aggregate statuses', async () => {
    const diagram = renderView(plan, tasks, VIEWS.SUMMARY)
    expect(subgraphs(diagram)).toEqual([`    subgraph fo_${F.split} ["3 items"]`])
    expect(nodeLine(diagram, F.process)).toMatch(/\{COMPLETED ×3\}"\]:::status_done$/)
    expect(nodeLine(diagram, F.step2)).toMatch(/\{FAILED ×1 · COMPLETED ×2\}"\]:::status_error$/)
    expect(hasEdge(diagram, F.split, '==>', F.process)).toBe(true)
    expect(hasEdge(diagram, `fo_${F.split}`, '--o', F.collect)).toBe(true)
    // The collector and what follows it have not run: drawn, uncoloured.
    expect(nodeLine(diagram, F.collect)).toBe(`    ${F.collect}["collect"]`)
    expect(nodeLine(diagram, F.notify)).toBe(`    ${F.notify}["notify"]`)
    await expectValidMermaid(diagram)
  })

  it('execution draws one subgraph per instance, in item order', async () => {
    const diagram = renderView(plan, tasks, VIEWS.EXECUTION)
    expect(subgraphs(diagram)).toEqual(
      instances.map((inst, i) => `    subgraph in_${inst.scope} ["item ${i + 1}"]`)
    )
    for (const inst of instances) {
      const [root, step] = inst.tasks
      const body = subgraphBody(diagram, `in_${inst.scope}`)
      expect(body).toContain(`${root.id}["process{COMPLETED}"]`)
      expect(body).toContain(`${step.id}["step2{${step.status.toUpperCase()}}"]`)
      expect(hasEdge(diagram, F.split, '-->', root.id)).toBe(true)
      expect(hasEdge(diagram, root.id, '-->', step.id)).toBe(true)
      expect(hasEdge(diagram, `in_${inst.scope}`, '--o', F.collect)).toBe(true)
    }
    expect(nodeLine(diagram, F.process)).toBeUndefined()
    await expectValidMermaid(diagram)
  })

  it('draws the arm template uncoloured while the dispatcher is still running', async () => {
    const running = [task(F.split, 'split', 'started')]
    for (const view of [VIEWS.SUMMARY, VIEWS.EXECUTION]) {
      const diagram = renderView(plan, running, view)
      expect(subgraphs(diagram)).toEqual([`    subgraph in_${F.split}_p ["pending"]`])
      expect(diagram).toMatch(/\["process"\]\n/)
      expect(diagram).not.toMatch(/process\{/)
      await expectValidMermaid(diagram)
    }
  })

  it('joins the dispatcher straight to the collector when there were no items', () => {
    const empty = [task(F.split, 'split', 'completed'), task(F.collect, 'collect', 'completed', { parents: [F.split] })]
    const diagram = renderView(plan, empty, VIEWS.SUMMARY)
    expect(subgraphs(diagram)).toEqual([])
    expect(hasEdge(diagram, F.split, '--o', F.collect)).toBe(true)
  })
})

describe('per-item router fan-out', () => {
  const plan = parsePlanDiagram(PER_ITEM_PLAN)
  const us = armInstance(P.split, [['process', { queue: 'us' }]], ['completed'])
  const us2 = armInstance(P.split, [['process', { queue: 'us' }]], ['completed'])

  it('shows only the candidates some item was routed to', async () => {
    const tasks = [task(P.split, 'split', 'completed'), ...us.tasks, ...us2.tasks]
    const summary = renderView(plan, tasks, VIEWS.SUMMARY)
    expect(nodeLine(summary, P.us)).toMatch(/process\{COMPLETED ×2\}/)
    expect(nodeLine(summary, P.eu)).toBeUndefined()
    expect(hasEdge(summary, P.split, '==>', P.byRegion)).toBe(true)
    expect(hasEdge(summary, P.byRegion, '-->|us|', P.us)).toBe(true)
    await expectValidMermaid(summary)

    const execution = renderView(plan, tasks, VIEWS.EXECUTION)
    expect(subgraphs(execution)).toHaveLength(2)
    expect(hasEdge(execution, P.byRegion, '-->|us|', us.tasks[0].id)).toBe(true)
    expect(hasEdge(execution, P.byRegion, '-->|us|', us2.tasks[0].id)).toBe(true)
    await expectValidMermaid(execution)
  })

  it('colours the rhombus from a per-item placeholder, with no arms', () => {
    const tasks = [
      task(P.split, 'split', 'completed'),
      task(P.byRegion, RERUN_ROUTER_TASK, 'failed', { parents: [P.split], parameters: { router_spec: { router: 'by_region' } } }),
    ]
    const diagram = renderView(plan, tasks, VIEWS.EXECUTION)
    expect(nodeLine(diagram, P.byRegion)).toMatch(/:::status_error$/)
    expect(subgraphs(diagram)).toEqual([])
    expect(hasEdge(diagram, P.byRegion, '--o', P.collect)).toBe(true)
  })
})

describe('router inside an arm', () => {
  const plan = parsePlanDiagram(ARM_ROUTER_PLAN)

  it('places each instance’s choice and placeholder in that instance', () => {
    const fixed = armInstance(AR.split, [['inspect'], ['fix']], ['completed', 'completed'])
    const halted = armInstance(AR.split, [['inspect']], ['completed'])
    const placeholder = task(freshId(), RERUN_ROUTER_TASK, 'failed', {
      parents: [halted.tasks[0].id],
      scope: halted.scope,
      parameters: { router_spec: { router: 'triage' } },
    })
    const tasks = [task(AR.split, 'split', 'completed'), ...fixed.tasks, ...halted.tasks, placeholder]

    const { nodeOf } = mapTasks(plan, tasks)
    expect(nodeOf.get(placeholder.id)).toBe(AR.triage)
    expect(nodeOf.get(fixed.tasks[1].id)).toBe(AR.fix)

    const execution = renderView(plan, tasks, VIEWS.EXECUTION)
    const haltedBody = subgraphBody(execution, `in_${halted.scope}`)
    expect(haltedBody).toContain(`${placeholder.id}{"triage{FAILED}"}:::status_error`)
    expect(haltedBody).not.toContain('fix')
    const fixedBody = subgraphBody(execution, `in_${fixed.scope}`)
    expect(fixedBody).toMatch(/\{"triage"\}:::router/)
    expect(fixedBody).toContain(`${fixed.tasks[1].id}["fix{COMPLETED}"]`)

    const summary = renderView(plan, tasks, VIEWS.SUMMARY)
    expect(nodeLine(summary, AR.triage)).toMatch(/:::status_error$/)
    expect(nodeLine(summary, AR.fix)).toBeTruthy()
    expect(nodeLine(summary, AR.skip)).toBeUndefined()
  })
})

describe('nested fan-out', () => {
  const plan = parsePlanDiagram(NESTED_PLAN)

  // Two outer instances, each fanning out over two records and collecting them in an
  // aggregate_batch re-minted per outer instance (its parents are the inner terminals).
  function outer() {
    const batch = armInstance(N.splitBatches, [['process_batch']], ['completed'])
    const [batchTask] = batch.tasks
    const records = [0, 1].map(() => armInstance(batchTask.id, [['process_record']], ['completed']))
    const agg = task(freshId(), 'aggregate_batch', 'completed', {
      parents: records.map((r) => r.tasks[0].id),
      scope: batch.scope,
    })
    return { batch, records, agg, tasks: [...batch.tasks, ...records.flatMap((r) => r.tasks), agg] }
  }
  const outers = [outer(), outer()]
  const tasks = [task(N.splitBatches, 'split_batches', 'completed'), ...outers.flatMap((o) => o.tasks)]

  it('maps across both levels of re-minted ids', () => {
    const { nodeOf } = mapTasks(plan, tasks)
    for (const o of outers) {
      expect(nodeOf.get(o.batch.tasks[0].id)).toBe(N.batch)
      expect(nodeOf.get(o.agg.id)).toBe(N.aggBatch)
      for (const r of o.records) expect(nodeOf.get(r.tasks[0].id)).toBe(N.record)
    }
  })

  it('summary aggregates the inner arm across every outer instance', async () => {
    const diagram = renderView(plan, tasks, VIEWS.SUMMARY)
    expect(nodeLine(diagram, N.record)).toMatch(/\{COMPLETED ×4\}/)
    expect(nodeLine(diagram, N.aggBatch)).toMatch(/\{COMPLETED ×2\}/)
    expect(subgraphBody(diagram, `fo_${N.splitBatches}`)).toContain(`subgraph fo_${N.batch} ["4 items"]`)
    await expectValidMermaid(diagram)
  })

  it('execution nests inner instances inside the outer instance that started them', async () => {
    const diagram = renderView(plan, tasks, VIEWS.EXECUTION)
    for (const o of outers) {
      const body = subgraphBody(diagram, `in_${o.batch.scope}`)
      for (const r of o.records) expect(body).toContain(`subgraph in_${r.scope} `)
      expect(body).toContain(`${o.agg.id}["aggregate_batch{COMPLETED}"]`)
      for (const r of o.records) expect(hasEdge(diagram, `in_${r.scope}`, '--o', o.agg.id)).toBe(true)
      expect(hasEdge(diagram, `in_${o.batch.scope}`, '--o', N.aggAll)).toBe(true)
    }
    expect(subgraphs(diagram)).toHaveLength(6)
    await expectValidMermaid(diagram)
  })
})

describe('tasks the plan does not describe', () => {
  // A task function returned a DynamicFanOut: its arms and collector are in no spec.
  const plan = parsePlanDiagram('flowchart TD\n    01M57W1NVTBV3587NFXRZKF2Y0["generate"]')
  const gen = task('01M57W1NVTBV3587NFXRZKF2Y0', 'generate', 'completed')
  const works = [0, 1, 2, 3, 4].map(() =>
    task(freshId(), 'work', 'completed', { parents: [gen.id], scope: freshId() })
  )
  const gather = task(freshId(), 'gather', 'started', { parents: works.map((w) => w.id) })
  const tasks = [gen, ...works, gather]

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

describe('ambiguous successors', () => {
  // An arm root with two successors that agree on name, version and queue.
  const plan = parsePlanDiagram(`flowchart TD
    0A["split"]
    0B["inspect"]
    0C["dup"]
    0D["dup(x=1)"]
    0E["collect"]
    0A ==> 0B
    0B --> 0C
    0B --> 0D
    0C --o 0E
    0D --o 0E`)

  it('takes the first match and reports the task', () => {
    const inst = armInstance('0A', [['inspect'], ['dup']], ['completed', 'completed'])
    const { nodeOf, ambiguous } = mapTasks(plan, [task('0A', 'split', 'completed'), ...inst.tasks])
    expect(nodeOf.get(inst.tasks[1].id)).toBe('0C')
    expect([...ambiguous]).toEqual([inst.tasks[1].id])
  })
})
