import { render, screen } from '@testing-library/react'
import MigrationStatusBadge from '../../src/components/MigrationStatusBadge'

describe('MigrationStatusBadge', () => {
  it.each([
    ['up_to_date', 2, 2, 'Up to date'],
    ['pending', 3, 1, '2 pending'],
    ['ahead', 1, 3, 'Ahead of code'],
    ['unknown', 2, null, 'Unknown'],
  ])('%s shows "%s"', (status, expected, applied, label) => {
    render(<MigrationStatusBadge status={status} expected={expected} applied={applied} />)
    const badge = screen.getByText(label)
    expect(badge).toHaveClass(`migration-${status}`)
  })
})
