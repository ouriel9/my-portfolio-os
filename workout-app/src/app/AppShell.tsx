/**
 * AppShell — page frame: document scroll, safe areas, the fixed bottom chrome
 * (ActiveWorkoutBar above the TabBar), scroll restoration and Android back.
 *
 * Pages render inside <main>; they start with <PageHeader> (which owns the top
 * safe area) and need no bottom padding: <main> already clears the bottom chrome
 * via `pb-shell` (the chrome height is measured into --shell-bottom).
 * The tab bar is hidden on /workout*, /focus*, /onboarding, /dev/* and (v3) /activity/*, but
 * shown on the workout summary (/workout/summary/:id), which has no "Done": back or a tab leaves it.
 *
 * Android: while a workout is open OUTSIDE focus mode (the full log, any tab), <FocusNativeSync>
 * keeps the native session (ongoing notification, music buttons, watch) in step with it and
 * applies the presses made there. On /focus* focus mode runs that controller itself, so this one
 * is not mounted (two would drive one state).
 * <TennisWatchSync> (tennis on the watch) brings the watch's match summaries into the log.
 * <WatchMetricsSync> (v3, Garmin 2b) drains the watch's heart rate and recording status on every
 * route: the watch's save arrives after the workout screen closed. <LiveActivityCardSync> (v3) keeps
 * the live activity's notification card in step with Dexie and applies its Pause / Resume presses.
 */
import { lazy, Suspense, useEffect, useLayoutEffect, useRef, type ReactNode } from 'react'
import { Link, useLocation } from 'wouter'
import { useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { select } from '@/native/haptics'
import { getLiveActivity } from '@/native/liveActivity'
import { getTennisWatch } from '@/native/tennisWatch'
import { getWatchMetrics } from '@/native/watchMetrics'
import { getWorkoutSession } from '@/native/workoutSession'
import { cn } from '@/ui/cn'
import { BarbellIcon, BookOpenTextIcon, ChartLineUpIcon, ClockCounterClockwiseIcon, type Icon } from '@/ui/icons'
import { m, spring } from '@/ui/motion'
import { ActiveWorkoutBar } from './ActiveWorkoutBar'
import { initAndroidBack } from './backButton'
import { goBack, isPopNavigation, trackNavigation } from './navigation'
import { routes } from './routes'
import { shellStrings } from './strings'

// v3: the activity log form and the live stopwatch (/activity/*) have their own bottom action.
// The workout summary keeps the tabs: it has nothing to confirm, a tab (or back) leaves it.
const HIDE_CHROME = /^\/(workout(?!\/summary\/)|focus|onboarding|dev|activity)(\/|$)/
const isSummary = (path: string) => path.startsWith('/workout/summary/')
const inWorkout = (path: string) => /^\/(workout|focus)(\/|$)/.test(path) && !isSummary(path)

/**
 * The page a live workout was last opened from (by a push, not a back onto it). The summary's Train
 * tab steps back to it when it is Train, so no second Train entry is left behind; opened from
 * anywhere else (an exercise page, History through the workout bar) Train replaces the summary, so
 * the tab always lands on Train.
 */
let workoutFrom: string | null = null

/** Native only, loaded on first use (the focus controller, not the 3D code). */
const FocusNativeSync = lazy(() => import('@/features/focus/FocusNativeSync').then((m) => ({ default: m.FocusNativeSync })))
const WatchMetricsSync = lazy(() => import('@/features/focus/WatchMetricsSync').then((m) => ({ default: m.WatchMetricsSync })))
const LiveActivityCardSync = lazy(() => import('@/features/activities/LiveActivityCardSync').then((m) => ({ default: m.LiveActivityCardSync })))
const TennisWatchSync = lazy(() => import('@/features/activities/TennisWatchSync').then((m) => ({ default: m.TennisWatchSync })))

export const isFocusRoute = (path: string) => path === routes.focus || path.startsWith(`${routes.focus}/`)

/**
 * Tap-through guard: a tap that navigated (e.g. the summary's "Done", a row that opens a screen)
 * must not also land on the tab bar that appears under the finger. For this long after a route
 * change, a click on the tab bar whose press started before that change is ignored.
 */
const TAP_THROUGH_MS = 350
let navigatedAt = Number.NEGATIVE_INFINITY

export function AppShell({ children }: { children: ReactNode }) {
  const [location] = useLocation()
  const showChrome = !HIDE_CHROME.test(location)
  const bottomRef = useRef<HTMLDivElement>(null)
  const nativeSync = getWorkoutSession().available && !isFocusRoute(location)
  const watchSync = getWatchMetrics().available
  const activityCard = getLiveActivity().available
  const tennisWatch = getTennisWatch().available

  useEffect(() => {
    trackNavigation()
    return initAndroidBack()
  }, [])

  // Measure the fixed bottom chrome so pages, sheets and toasts can clear it.
  useLayoutEffect(() => {
    const root = document.documentElement
    const el = bottomRef.current
    if (!el) {
      root.style.setProperty('--shell-bottom', '0px')
      return
    }
    const apply = () => root.style.setProperty('--shell-bottom', `${el.offsetHeight}px`)
    apply()
    const ro = new ResizeObserver(apply)
    ro.observe(el)
    return () => ro.disconnect()
  }, [showChrome])

  useScrollRestoration(location)
  const prevLocation = useRef(location)
  useLayoutEffect(() => {
    navigatedAt = performance.now()
    const from = prevLocation.current
    prevLocation.current = location
    if (inWorkout(location) && !inWorkout(from) && !isPopNavigation()) workoutFrom = from
  }, [location])

  return (
    <div className="flex min-h-dvh flex-col bg-bg">
      <main id="main" className="flex flex-1 flex-col pb-shell">
        {children}
      </main>
      {showChrome && (
        <div ref={bottomRef} className="fixed inset-x-0 bottom-0 z-sticky">
          <ActiveWorkoutBar />
          <TabBar location={location} />
        </div>
      )}
      {nativeSync && (
        <Suspense fallback={null}>
          <FocusNativeSync />
        </Suspense>
      )}
      {watchSync && (
        <Suspense fallback={null}>
          <WatchMetricsSync />
        </Suspense>
      )}
      {activityCard && (
        <Suspense fallback={null}>
          <LiveActivityCardSync />
        </Suspense>
      )}
      {tennisWatch && (
        <Suspense fallback={null}>
          <TennisWatchSync />
        </Suspense>
      )}
    </div>
  )
}

/* ───────────────────────── Tab bar ───────────────────────── */

interface Tab {
  path: '/' | '/history' | '/progress' | '/exercises'
  key: 'train' | 'history' | 'progress' | 'exercises'
  icon: Icon
}

const TABS: Tab[] = [
  { path: '/', key: 'train', icon: BarbellIcon },
  { path: '/history', key: 'history', icon: ClockCounterClockwiseIcon },
  { path: '/progress', key: 'progress', icon: ChartLineUpIcon },
  { path: '/exercises', key: 'exercises', icon: BookOpenTextIcon },
]

/**
 * The Library tab's own screens besides /exercises (3.2, requests §0): the program, stretching and
 * the tools have their one home there. The weekly plan and Settings stay under Today.
 */
const LIBRARY_PATHS = ['/programs', '/stretching', '/tools']

/** Which tab owns a path. */
export function tabForPath(path: string): Tab['path'] {
  for (const t of TABS) if (t.path !== '/' && (path === t.path || path.startsWith(t.path + '/'))) return t.path
  if (LIBRARY_PATHS.some((p) => path === p || path.startsWith(p + '/'))) return '/exercises'
  return '/'
}

const isRootTab = (path: string) => TABS.some((t) => t.path === path)

export function TabBar({ location }: { location: string }) {
  const t = useStrings(common)
  const s = useStrings(shellStrings)
  const active = tabForPath(location)
  const pressedAt = useRef<number | null>(null)

  return (
    <nav
      aria-label={s.tabs}
      className="border-t border-line bg-bg pb-safe"
      onPointerDownCapture={() => {
        pressedAt.current = performance.now()
      }}
      onClickCapture={(e) => {
        const startedBefore = pressedAt.current == null || pressedAt.current < navigatedAt
        pressedAt.current = null
        // Keyboard / assistive activation (detail 0) is always deliberate.
        if (e.detail === 0 || !startedBefore || performance.now() - navigatedAt >= TAP_THROUGH_MS) return
        e.preventDefault()
        e.stopPropagation()
      }}
    >
      <ul className="mx-auto grid max-w-xl grid-cols-4">
        {/* Large text: labels grow only up to 16 px (icons carry the tab), then ellipsize inside their own
            column; the full word stays the link's accessible name. */}
        {TABS.map((tab) => {
          const isActive = tab.path === active
          const Icon = tab.icon
          return (
            <li key={tab.path} className="min-w-0">
              <Link
                href={tab.path}
                // Switching between root tabs replaces history (Android back goes to Train, not through tabs).
                // The workout summary is left behind too: it replaced /workout and is never returned to.
                replace={isRootTab(location) || isSummary(location)}
                aria-current={isActive ? 'page' : undefined}
                onClick={(e) => {
                  if (location === tab.path) {
                    e.preventDefault()
                    window.scrollTo({ top: 0, behavior: matchMedia('(prefers-reduced-motion: reduce)').matches ? 'auto' : 'smooth' })
                  } else if (tab.path === '/' && isSummary(location) && workoutFrom === '/') {
                    // Train from the summary = back to the Train entry the workout was started from
                    // (from another page, the link replaces the summary with Train instead).
                    e.preventDefault()
                    select()
                    goBack('/')
                  } else select()
                }}
                className={cn(
                  'relative flex min-h-14 min-w-0 select-none flex-col items-center justify-center gap-0.5 px-1 py-1 outline-offset-[-4px]',
                  'text-[length:min(var(--text-caption),16px)] leading-[1.25] font-medium transition-colors duration-fast',
                  isActive ? 'text-ink' : 'text-ink-3 active:text-ink-2',
                )}
              >
                {isActive && (
                  <m.span
                    layoutId="tab-indicator"
                    transition={spring.moderate}
                    aria-hidden
                    className="absolute -top-px h-0.5 w-8 rounded-full bg-ink"
                  />
                )}
                <Icon size={24} weight={isActive ? 'fill' : 'regular'} aria-hidden className="shrink-0" />
                <span className="block max-w-full truncate">{t.nav[tab.key]}</span>
              </Link>
            </li>
          )
        })}
      </ul>
    </nav>
  )
}

/* ───────────────────────── Scroll restoration ───────────────────────── */

const positions = new Map<string, number>()

/** New screens start at the top; back/forward restores the previous scroll position. */
function useScrollRestoration(location: string) {
  const current = useRef(location)
  useEffect(() => {
    if ('scrollRestoration' in history) history.scrollRestoration = 'manual'
    let raf = 0
    const onScroll = () => {
      if (raf) return
      raf = requestAnimationFrame(() => {
        raf = 0
        positions.set(current.current, window.scrollY)
      })
    }
    addEventListener('scroll', onScroll, { passive: true })
    return () => {
      cancelAnimationFrame(raf)
      removeEventListener('scroll', onScroll)
    }
  }, [])
  useLayoutEffect(() => {
    if (current.current === location) return
    current.current = location
    const target = isPopNavigation() ? (positions.get(location) ?? 0) : 0
    window.scrollTo(0, target)
    if (target > 0) {
      // Lazy routes render a frame later; retry briefly until the page is tall enough.
      let tries = 0
      const retry = () => {
        if (Math.abs(window.scrollY - target) < 2 || tries++ > 20) return
        window.scrollTo(0, target)
        requestAnimationFrame(retry)
      }
      requestAnimationFrame(retry)
    }
  }, [location])
}
