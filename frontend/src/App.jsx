import { BrowserRouter, NavLink, Route, Routes } from 'react-router-dom'
import ActiveTasks from './pages/ActiveTasks'
import AppDetail from './pages/AppDetail'
import Apps from './pages/Apps'
import CronDags from './pages/CronDags'
import DagDetail from './pages/DagDetail'
import DagList from './pages/DagList'
import Dashboard from './pages/Dashboard'
import DeadLetterQueue from './pages/DeadLetterQueue'
import Queues from './pages/Queues'
import ScheduledTasks from './pages/ScheduledTasks'
import SubmitDAG from './pages/SubmitDAG'
import SubmitTask from './pages/SubmitTask'
import TaskDetail from './pages/TaskDetail'
import TaskList from './pages/TaskList'

const NAV_LINKS = [
  { to: '/', label: 'Dashboard' },
  { to: '/active', label: 'Active Tasks' },
  { to: '/tasks', label: 'Queued Tasks' },
  { to: '/scheduled', label: 'Scheduled Tasks' },
  { to: '/dlq', label: 'Dead Letter Queue' },
  { to: '/queues', label: 'Queue Configuration' },
  { to: '/dags', label: 'DAG Runs' },
  { to: '/cron-dags', label: 'Cron DAGs' },
  { to: '/submit', label: 'Submit Task' },
  { to: '/submit-dag', label: 'Submit DAG' },
  { to: '/apps', label: 'Apps' },
]

export default function App() {
  return (
    <BrowserRouter>
      <nav className="navbar">
        <span className="navbar-brand">Jobbers</span>
        <ul className="navbar-links">
          {NAV_LINKS.map(({ to, label }) => (
            <li key={to}>
              <NavLink
                to={to}
                end={to === '/'}
                className={({ isActive }) => isActive ? 'active' : undefined}
              >
                {label}
              </NavLink>
            </li>
          ))}
        </ul>
      </nav>

      <main className="main-content">
        <Routes>
          <Route path="/" element={<Dashboard />} />
          <Route path="/active" element={<ActiveTasks />} />
          <Route path="/tasks" element={<TaskList />} />
          <Route path="/tasks/:taskId" element={<TaskDetail />} />
          <Route path="/scheduled" element={<ScheduledTasks />} />
          <Route path="/dlq" element={<DeadLetterQueue />} />
          <Route path="/queues" element={<Queues />} />
          <Route path="/dags" element={<DagList />} />
          <Route path="/dags/:dagRunId" element={<DagDetail />} />
          <Route path="/cron-dags" element={<CronDags />} />
          <Route path="/submit" element={<SubmitTask />} />
          <Route path="/submit-dag" element={<SubmitDAG />} />
          <Route path="/apps" element={<Apps />} />
          <Route path="/apps/:name" element={<AppDetail />} />
        </Routes>
      </main>
    </BrowserRouter>
  )
}
