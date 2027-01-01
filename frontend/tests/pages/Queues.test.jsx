import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter, useLocation } from 'react-router-dom'
import { vi } from 'vitest'
import * as client from '../../src/api/client'
import Queues from '../../src/pages/Queues'

vi.mock('../../src/api/client')

function StateProbe() {
  return <pre data-testid="state">{JSON.stringify(useLocation().state)}</pre>
}

function renderQueues(state) {
  return render(<MemoryRouter initialEntries={[{ pathname: '/queues', state }]}><Queues /><StateProbe /></MemoryRouter>)
}

describe('Queues', () => {
  beforeEach(() => {
    client.getRoles.mockResolvedValue({ roles: [] })
    client.getAllQueues.mockResolvedValue({ queues: ['mail'] })
    client.getQueueConfig.mockResolvedValue({
      queue: { name: 'mail', max_concurrent: 3, rate_numerator: null, rate_denominator: null, rate_period: null, paused: true, priority: 2 },
    })
    client.createQueue.mockResolvedValue({})
    client.updateQueue.mockResolvedValue({})
  })
  afterEach(() => vi.clearAllMocks())

  it('creates a queue from the config an app page suggested', async () => {
    renderQueues({
      newQueue: { name: 'sms_bulk', max_concurrent: 2, rate_numerator: 5, rate_denominator: 1, rate_period: 'minute', paused: false, priority: 0 },
    })
    await waitFor(() => expect(screen.getByText('mail')).toBeInTheDocument())
    expect(client.createQueue).not.toHaveBeenCalled()
    await userEvent.click(screen.getByRole('button', { name: 'Create' }))
    expect(client.createQueue).toHaveBeenCalledWith({
      name: 'sms_bulk', max_concurrent: 2, rate_numerator: 5, rate_denominator: 1, rate_period: 'minute', paused: false, priority: 0,
    })
    // Or a reload would open the form for the same queue again.
    await waitFor(() => expect(screen.getByTestId('state')).toHaveTextContent('null'))
  })

  it('opens with no form otherwise, and saves an edit without losing the other fields', async () => {
    renderQueues()
    await waitFor(() => expect(screen.getByText('mail')).toBeInTheDocument())
    expect(screen.queryByRole('button', { name: 'Create' })).toBeNull()
    await userEvent.click(screen.getByRole('button', { name: 'Edit' }))
    await userEvent.click(screen.getByRole('button', { name: 'Save' }))
    expect(client.updateQueue).toHaveBeenCalledWith('mail', {
      name: 'mail', max_concurrent: 3, rate_numerator: null, rate_denominator: null, rate_period: null, paused: true, priority: 2,
    })
  })
})
