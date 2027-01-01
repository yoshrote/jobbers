import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter, Route, Routes, useLocation } from 'react-router-dom'
import { vi } from 'vitest'
import * as client from '../../src/api/client'
import AppDetail from '../../src/pages/AppDetail'

vi.mock('../../src/api/client')
vi.mock('mermaid', () => ({
  default: {
    initialize: vi.fn(),
    render: vi.fn(() => Promise.resolve({ svg: '<svg data-testid="diagram"></svg>' })),
  },
}))

const DIAGRAM = "flowchart TD\n    start((start)) -->|email| N[email.send@1]\n"

const SUGGESTED = {
  name: 'email', max_concurrent: 5, rate_numerator: null, rate_denominator: null, rate_period: null,
  paused: false, priority: 0,
}

function detail(overrides = {}) {
  return {
    name: 'email',
    version: '1.0.0',
    ref: 'jobbers.contrib.email:app',
    description: 'Send email over SMTP.',
    tasks: [{ name: 'email.send', version: 1 }],
    routers: [],
    schema_version_expected: 0,
    schema_version_applied: 0,
    migration_status: 'up_to_date',
    has_settings: true,
    settings_editable: false,
    requires_jobbers: '>=0.0.1',
    requires_apps: {},
    migrations: [],
    unknown_migrations: [],
    migration_errors: [],
    migrate_command: 'jobbers_migrate --app email',
    settings_schema: {},
    settings: {
      smtp_host: { value: 'smtp.example.com', source: 'env', env_var: 'JOBBERS_APP_EMAIL__SMTP_HOST',
                   is_set: true, deploy_only: false, restart_required: false, secret: false },
      password: { value: '**********', source: 'env', env_var: 'JOBBERS_APP_EMAIL__PASSWORD',
                  is_set: true, deploy_only: true, restart_required: false, secret: true },
      username: { value: null, source: 'default', env_var: 'JOBBERS_APP_EMAIL__USERNAME',
                  is_set: false, deploy_only: false, restart_required: false, secret: false },
    },
    sample_dags: [{
      name: 'notify', description: 'Send one email.', diagram: DIAGRAM,
      queues: [{ name: 'email', purpose: 'Sending mail.', suggested_config: SUGGESTED }],
    }],
    ...overrides,
  }
}

function StateStandIn() {
  const { state } = useLocation()
  return <pre data-testid="submit-state">{JSON.stringify(state)}</pre>
}

function renderDetail() {
  return render(
    <MemoryRouter initialEntries={['/apps/email']}>
      <Routes>
        <Route path="/apps/:name" element={<AppDetail />} />
        <Route path="/submit-dag" element={<StateStandIn />} />
        <Route path="/queues" element={<StateStandIn />} />
      </Routes>
    </MemoryRouter>
  )
}

describe('AppDetail', () => {
  beforeEach(() => { client.getAllQueues.mockResolvedValue({ queues: ['default', 'night'] }) })
  afterEach(() => vi.clearAllMocks())

  it('shows tasks, settings with secrets redacted, and where each came from', async () => {
    client.getApp.mockResolvedValue(detail())
    renderDetail()
    await waitFor(() => expect(screen.getByText('email.send@1')).toBeInTheDocument())
    expect(client.getApp).toHaveBeenCalledWith('email')
    expect(screen.getByText('"smtp.example.com"')).toBeInTheDocument()
    expect(screen.getByTitle('Redacted')).toBeInTheDocument()
    expect(screen.queryByText(/\*\*\*\*/)).toBeNull()
    expect(screen.getByText('not set')).toBeInTheDocument()
    expect(screen.getByText('JOBBERS_APP_EMAIL__PASSWORD')).toBeInTheDocument()
    expect(screen.getByText('secret')).toBeInTheDocument()
    expect(screen.getByText(/not editable here/)).toBeInTheDocument()
  })

  it('draws each sample DAG and opens it in Submit DAG', async () => {
    client.getApp.mockResolvedValue(detail())
    renderDetail()
    await waitFor(() => expect(screen.getByTestId('diagram')).toBeInTheDocument())
    expect(screen.getByText('Send one email.')).toBeInTheDocument()

    await userEvent.click(screen.getByRole('button', { name: 'Show source' }))
    expect(screen.getByText(/-->\|email\| N/)).toBeInTheDocument()

    await userEvent.click(screen.getByRole('link', { name: 'Open in Submit DAG' }))
    expect(JSON.parse(screen.getByTestId('submit-state').textContent)).toEqual({ diagram: DIAGRAM, name: 'notify' })
  })

  it('opens a sample DAG with the queue chosen for it', async () => {
    const filled = DIAGRAM.replace('|email|', '|night|')
    client.getApp.mockResolvedValue(detail())
    client.fillSampleDag.mockResolvedValue({ diagram: filled })
    renderDetail()
    await waitFor(() => expect(screen.getByRole('option', { name: 'night' })).toBeInTheDocument())
    expect(screen.getByText('Sending mail.')).toBeInTheDocument()
    expect(screen.getByText('5 at once')).toBeInTheDocument()

    await userEvent.selectOptions(screen.getByLabelText('Queue to use for email'), 'night')
    expect(client.fillSampleDag).toHaveBeenCalledWith('email', 'notify', { email: 'night' })
    expect(screen.queryByText(/No such queue yet/)).toBeNull()
    await userEvent.click(await screen.findByRole('link', { name: 'Open in Submit DAG' }))
    expect(JSON.parse(screen.getByTestId('submit-state').textContent)).toEqual({ diagram: filled, name: 'notify' })
  })

  it('will not open a sample DAG the chosen queues do not work with', async () => {
    client.getApp.mockResolvedValue(detail())
    client.fillSampleDag.mockRejectedValue(new Error('two candidates'))
    renderDetail()
    await waitFor(() => expect(screen.getByRole('option', { name: 'night' })).toBeInTheDocument())
    await userEvent.selectOptions(screen.getByLabelText('Queue to use for email'), 'night')
    expect(await screen.findByText('two candidates')).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: 'Open in Submit DAG' })).toBeNull()
  })

  it('offers to create a missing queue with the suggested config', async () => {
    client.getApp.mockResolvedValue(detail())
    renderDetail()
    await userEvent.click(await screen.findByRole('link', { name: 'Create it' }))
    expect(JSON.parse(screen.getByTestId('submit-state').textContent)).toEqual({ newQueue: SUGGESTED })
  })

  it('does not call queues missing when their list cannot be loaded', async () => {
    client.getAllQueues.mockRejectedValue(new Error('down'))
    client.getApp.mockResolvedValue(detail())
    renderDetail()
    await waitFor(() => expect(screen.getByLabelText('Queue to use for email')).toBeInTheDocument())
    expect(screen.queryByText(/No such queue yet/)).toBeNull()
  })

  it('gives the migrate command when migrations are pending', async () => {
    client.getApp.mockResolvedValue(detail({
      migration_status: 'pending',
      schema_version_expected: 2,
      schema_version_applied: 1,
      migrations: [
        { id: 1, name: 'create outbox', target: 'sql', state: 'applied', applied_at: '2026-12-01T00:00:00Z', checksum_mismatch: true },
        { id: 2, name: 'add index', target: 'sql', state: 'pending', applied_at: null, checksum_mismatch: false },
      ],
    }))
    renderDetail()
    await waitFor(() => expect(screen.getByText('1 pending')).toBeInTheDocument())
    expect(screen.getByText('jobbers_migrate --app email')).toBeInTheDocument()
    expect(screen.getByText(/changed since applied/)).toBeInTheDocument()
  })

  it('lists ledger errors when the ledger cannot be read', async () => {
    client.getApp.mockResolvedValue(detail({
      migration_status: 'unknown', schema_version_applied: null, migration_errors: ['sql: connection refused'],
    }))
    renderDetail()
    await waitFor(() => expect(screen.getByText('sql: connection refused')).toBeInTheDocument())
    expect(screen.getByText('Unknown')).toBeInTheDocument()
  })

  it('says so when the app has no settings or sample DAGs', async () => {
    client.getApp.mockResolvedValue(detail({ settings: null, has_settings: false, sample_dags: [] }))
    renderDetail()
    await waitFor(() => expect(screen.getByText('This app has no settings.')).toBeInTheDocument())
    expect(screen.getByText('No sample DAGs.')).toBeInTheDocument()
  })
})
