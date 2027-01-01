import { render, screen, waitFor } from '@testing-library/react'
import { MemoryRouter } from 'react-router-dom'
import { vi } from 'vitest'
import * as client from '../../src/api/client'
import Apps from '../../src/pages/Apps'

vi.mock('../../src/api/client')

function app(overrides = {}) {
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
    ...overrides,
  }
}

function renderApps() {
  return render(<MemoryRouter><Apps /></MemoryRouter>)
}

describe('Apps', () => {
  afterEach(() => vi.clearAllMocks())

  it('says how to load apps when none are loaded', async () => {
    client.getApps.mockResolvedValue([])
    renderApps()
    await waitFor(() => expect(screen.getByText(/No applications loaded/)).toBeInTheDocument())
  })

  it('lists each app with a link, its counts and its migration status', async () => {
    client.getApps.mockResolvedValue([
      app(),
      app({ name: 'csv', has_settings: false, routers: [{ name: 'csv.pick', version: 1 }],
            schema_version_expected: 3, schema_version_applied: 1, migration_status: 'pending' }),
    ])
    renderApps()
    await waitFor(() => expect(screen.getByRole('link', { name: 'email' })).toHaveAttribute('href', '/apps/email'))
    expect(screen.getByText('Up to date')).toBeInTheDocument()
    expect(screen.getByText('2 pending')).toBeInTheDocument()
    expect(screen.getByText('Read-only')).toBeInTheDocument()
    expect(screen.getByText('None')).toBeInTheDocument()
    expect(screen.getByRole('alert')).toHaveTextContent('csv')
  })

  it('shows no banner when every app is up to date', async () => {
    client.getApps.mockResolvedValue([app()])
    renderApps()
    await waitFor(() => expect(screen.getByText('Up to date')).toBeInTheDocument())
    expect(screen.queryByRole('alert')).toBeNull()
  })

  it('shows the error when the request fails', async () => {
    client.getApps.mockRejectedValue(new Error('connection refused'))
    renderApps()
    await waitFor(() => expect(screen.getByText('connection refused')).toBeInTheDocument())
  })
})
