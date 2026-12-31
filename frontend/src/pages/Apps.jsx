import { useEffect, useState } from 'react'
import { Link } from 'react-router-dom'
import { getApps } from '../api/client'
import MigrationStatusBadge from '../components/MigrationStatusBadge'

function settingsLabel(app) {
  if (!app.has_settings) return 'None'
  return app.settings_editable ? 'Editable' : 'Read-only'
}

function NameList({ items }) {
  if (items.length === 0) return <span>0</span>
  return (
    <details>
      <summary>{items.length}</summary>
      <ul className="monospace">
        {items.map((t) => <li key={`${t.name}@${t.version}`}>{t.name}@{t.version}</li>)}
      </ul>
    </details>
  )
}

export default function Apps() {
  const [apps, setApps]       = useState(null)
  const [error, setError]     = useState(null)

  useEffect(() => {
    getApps().then(setApps).catch((e) => setError(e.message))
  }, [])

  if (error) return <p className="error-msg">{error}</p>
  if (apps === null) return <p className="loading-msg">Loading…</p>

  const attention = apps.filter((a) => a.migration_status !== 'up_to_date')

  return (
    <div>
      <h1>Applications</h1>
      {attention.length > 0 && (
        <div className="warning-banner" role="alert">
          Migrations need attention for {attention.map((a) => a.name).join(', ')}. Pending migrations
          are applied with <code>jobbers_migrate</code>; see each app for the command.
        </div>
      )}
      {apps.length === 0 ? (
        <p className="empty-msg">
          No applications loaded. Start the Manager with <code>--app NAME</code> or set{' '}
          <code>JOBBERS_APPS</code>.
        </p>
      ) : (
        <div className="card">
          <table>
            <thead>
              <tr>
                <th>Name</th>
                <th>Version</th>
                <th>Tasks</th>
                <th>Routers</th>
                <th>Migrations</th>
                <th>Settings</th>
              </tr>
            </thead>
            <tbody>
              {apps.map((a) => (
                <tr key={a.name}>
                  <td>
                    <Link to={`/apps/${encodeURIComponent(a.name)}`}>{a.name}</Link>
                    {a.description && <div className="loading-msg">{a.description}</div>}
                  </td>
                  <td>{a.version}</td>
                  <td><NameList items={a.tasks} /></td>
                  <td><NameList items={a.routers} /></td>
                  <td>
                    <MigrationStatusBadge
                      status={a.migration_status}
                      expected={a.schema_version_expected}
                      applied={a.schema_version_applied}
                    />
                  </td>
                  <td>{settingsLabel(a)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  )
}
