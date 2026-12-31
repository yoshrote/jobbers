/**
 * Renders a coloured pill for an app's migration status (AppMigrationStatusKind):
 * green up_to_date, amber pending (with how many), red ahead, grey unknown.
 */
const LABELS = {
  up_to_date: () => 'Up to date',
  pending: (n) => (n > 0 ? `${n} pending` : 'Pending'),
  ahead: () => 'Ahead of code',
  unknown: () => 'Unknown',
}

export default function MigrationStatusBadge({ status, expected, applied }) {
  const label = LABELS[status] ?? (() => status ?? 'unknown')
  const pending = status === 'pending' && applied != null ? expected - applied : 0
  return (
    <span
      className={`status-badge migration-${status ?? 'unknown'}`}
      title={status === 'unknown' ? 'The migration ledger could not be read' : undefined}
    >
      {label(pending)}
    </span>
  )
}
