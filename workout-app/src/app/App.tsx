/**
 * App root: providers (direction, motion, icons), hash router, lazy routes,
 * first-run onboarding guard, toaster.
 *
 * Every route in routes.ts maps to a lazily loaded page under src/features/**.
 * #/dev/ui is the component gallery used for screenshot review.
 */
import { Component, lazy, Suspense, useEffect, type ReactNode } from 'react'
import { DirectionProvider } from '@base-ui/react/direction-provider'
import { useLiveQuery } from 'dexie-react-hooks'
import { Redirect, Route, Router, Switch, useLocation } from 'wouter'
import { useHashLocation } from 'wouter/use-hash-location'
import { db } from '@/core/db'
import { isRTL, useLocale, useStrings } from '@/i18n'
import { EmptyState } from '@/ui/EmptyState'
import { IconContext } from '@/ui/icons'
import { MotionProvider } from '@/ui/motion'
import { Toaster } from '@/ui/Toaster'
import { AutoImport } from '@/features/imports/components/AutoImport'
import { AppShell } from './AppShell'
import { shouldSkipOnboarding } from './onboardingGate'
import { shellStrings } from './strings'

const TrainPage = lazy(() => import('@/features/home/TrainPage'))
const WorkoutPage = lazy(() => import('@/features/workout/WorkoutPage'))
const SummaryPage = lazy(() => import('@/features/workout/SummaryPage'))
const FocusPage = lazy(() => import('@/features/focus/FocusPage'))
const HistoryPage = lazy(() => import('@/features/history/HistoryPage'))
const SessionDetailPage = lazy(() => import('@/features/history/SessionDetailPage'))
const ActivityFormPage = lazy(() => import('@/features/activities/ActivityFormPage'))
const LiveActivityPage = lazy(() => import('@/features/activities/LiveActivityPage'))
const ActivityDetailPage = lazy(() => import('@/features/activities/ActivityDetailPage'))
const ActivityProgressPage = lazy(() => import('@/features/activities/ActivityProgressPage'))
const ProgressPage = lazy(() => import('@/features/progress/ProgressPage'))
const LibraryPage = lazy(() => import('@/features/exercises/LibraryPage'))
const ExercisePage = lazy(() => import('@/features/exercises/ExercisePage'))
const StretchItemPage = lazy(() => import('@/features/exercises/StretchItemPage'))
const ProgramsPage = lazy(() => import('@/features/programs/ProgramsPage'))
const ProgramEditorPage = lazy(() => import('@/features/programs/ProgramEditorPage'))
const WorkoutEditorPage = lazy(() => import('@/features/programs/WorkoutEditorPage'))
const SettingsPage = lazy(() => import('@/features/settings/SettingsPage'))
const ImportsPage = lazy(() => import('@/features/imports/ImportsPage'))
const StretchingPage = lazy(() => import('@/features/stretching/StretchingPage'))
const StretchCatalogPage = lazy(() => import('@/features/exercises/StretchCatalogPage'))
const RoutinePage = lazy(() => import('@/features/stretching/RoutinePage'))
const ToolsPage = lazy(() => import('@/features/tools/ToolsPage'))
const SchedulePage = lazy(() => import('@/features/schedule/SchedulePage'))
const OnboardingPage = lazy(() => import('@/features/onboarding/OnboardingPage'))
const UiGallery = lazy(() => import('@/dev/UiGallery'))

const iconDefaults = { size: 24, weight: 'regular', mirrored: false } as const

export default function App() {
  const locale = useLocale()
  return (
    <DirectionProvider direction={isRTL(locale) ? 'rtl' : 'ltr'}>
      <MotionProvider>
        <IconContext.Provider value={iconDefaults}>
          <Router hook={useHashLocation}>
            <OnboardingGuard />
            {/* v3 (phase 2a): the Health Connect import on open and resume, when it is on. */}
            <AutoImport />
            <AppShell>
              <RouteBoundary>
                <Suspense fallback={null}>
                  <Routes />
                </Suspense>
              </RouteBoundary>
            </AppShell>
          </Router>
          <Toaster />
        </IconContext.Provider>
      </MotionProvider>
    </DirectionProvider>
  )
}

function Routes() {
  return (
    <Switch>
      <Route path="/" component={TrainPage} />
      <Route path="/workout" component={WorkoutPage} />
      <Route path="/workout/summary/:sessionId" component={SummaryPage} />
      <Route path="/focus/:view?" component={FocusPage} />
      <Route path="/history" component={HistoryPage} />
      <Route path="/history/activity/:id" component={ActivityDetailPage} />
      <Route path="/history/:sessionId" component={SessionDetailPage} />
      <Route path="/progress" component={ProgressPage} />
      <Route path="/progress/activity/:family" component={ActivityProgressPage} />
      <Route path="/activity/live" component={LiveActivityPage} />
      <Route path="/activity/live/end" component={LiveActivityPage} />
      <Route path="/activity/new/:type/:sessionId?" component={ActivityFormPage} />
      <Route path="/activity/:mode/:id" component={ActivityFormPage} />
      <Route path="/exercises" component={LibraryPage} />
      <Route path="/exercises/stretch/:id" component={StretchItemPage} />
      <Route path="/exercises/:id/:tab?" component={ExercisePage} />
      <Route path="/programs" component={ProgramsPage} />
      <Route path="/programs/:pid" component={ProgramEditorPage} />
      <Route path="/programs/:pid/:wid" component={WorkoutEditorPage} />
      <Route path="/settings" component={SettingsPage} />
      <Route path="/settings/imports" component={ImportsPage} />
      <Route path="/settings/:group" component={SettingsPage} />
      <Route path="/stretching" component={StretchingPage} />
      <Route path="/stretching/all" component={StretchCatalogPage} />
      <Route path="/stretching/:id/:mode?" component={RoutinePage} />
      <Route path="/tools/:tool?" component={ToolsPage} />
      <Route path="/schedule" component={SchedulePage} />
      <Route path="/onboarding" component={OnboardingPage} />
      <Route path="/dev/ui" component={UiGallery} />
      <Route>
        <Redirect to="/" replace />
      </Route>
    </Switch>
  )
}

/** First run: until settings.onboarded is true, every route except /onboarding and /dev/* redirects there. */
function OnboardingGuard() {
  const [location, navigate] = useLocation()
  const settings = useLiveQuery(async () => (await db.settings.get('app')) ?? null, [])
  useEffect(() => {
    if (settings === undefined) return
    if (settings?.onboarded) return
    if (shouldSkipOnboarding(location)) return
    // The live query can lag a write that just finished (onboarding's last step saves `onboarded`
    // and navigates at once): read the row again before sending the lifter back.
    let alive = true
    void db.settings.get('app').then((s) => {
      if (alive && !s?.onboarded) navigate('/onboarding', { replace: true })
    })
    return () => {
      alive = false
    }
  }, [settings, location, navigate])
  return null
}

/** Catches route render / chunk-load errors; resets when the location changes. */
function RouteBoundary({ children }: { children: ReactNode }) {
  const [location] = useLocation()
  return <RouteErrorBoundary resetKey={location}>{children}</RouteErrorBoundary>
}

class RouteErrorBoundary extends Component<{ children: ReactNode; resetKey: string }, { error: boolean }> {
  state = { error: false }
  static getDerivedStateFromError() {
    return { error: true }
  }
  componentDidCatch(error: unknown) {
    console.error(error)
  }
  componentDidUpdate(prev: { resetKey: string }) {
    if (prev.resetKey !== this.props.resetKey && this.state.error) this.setState({ error: false })
  }
  render() {
    return this.state.error ? <RouteError /> : this.props.children
  }
}

function RouteError() {
  const s = useStrings(shellStrings)
  return (
    <div className="pt-safe">
      <EmptyState fill title={s.loadErrorTitle} description={s.loadErrorBody} action={{ label: s.reloadApp, onClick: () => location.reload() }} />
    </div>
  )
}
