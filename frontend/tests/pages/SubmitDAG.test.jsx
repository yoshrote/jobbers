import { render, screen } from '@testing-library/react'
import { MemoryRouter } from 'react-router-dom'
import { vi } from 'vitest'
import SubmitDAG from '../../src/pages/SubmitDAG'

vi.mock('../../src/api/client')
vi.mock('mermaid', () => ({
  default: {
    initialize: vi.fn(),
    parse: vi.fn(() => Promise.resolve(true)),
    render: vi.fn(() => Promise.resolve({ svg: '<svg></svg>' })),
  },
}))

describe('SubmitDAG', () => {
  it('opens with the diagram and name an app page passed it', () => {
    const diagram = "flowchart TD\n    start((start)) -->|email| N[email.send@1]\n"
    render(
      <MemoryRouter initialEntries={[{ pathname: '/submit-dag', state: { diagram, name: 'notify' } }]}>
        <SubmitDAG />
      </MemoryRouter>
    )
    expect(screen.getByDisplayValue('notify')).toBeInTheDocument()
    expect(screen.getByDisplayValue(/-->\|email\| N/)).toBeInTheDocument()
  })

  it('opens with its placeholder otherwise', () => {
    render(<MemoryRouter><SubmitDAG /></MemoryRouter>)
    expect(screen.getByDisplayValue(/echo_task\(value=hello\)/)).toBeInTheDocument()
  })
})
