export type ExerciseTab = 'technique' | 'progress' | 'history' | 'records'
export type ToolId = 'plates' | 'e1rm' | 'warmup'

/** Route table (hash-based so the same build works on GitHub Pages, Capacitor and file://). */
export const routes = {
  train: '/',
  workout: '/workout',
  /** v2 focus mode (the default live-workout screen) and its details view. */
  focus: '/focus',
  focusDetails: '/focus/details',
  summary: (sessionId: string) => `/workout/summary/${sessionId}`,
  history: '/history',
  session: (sessionId: string) => `/history/${sessionId}`,
  progress: '/progress',
  exercises: '/exercises',
  /** Exercise detail. Tabs are path segments (hash routing + query strings don't mix well). */
  exercise: (id: string, tab?: ExerciseTab) => `/exercises/${encodeURIComponent(id)}${tab ? `/${tab}` : ''}`,
  programs: '/programs',
  program: (pid: string) => `/programs/${pid}`,
  programWorkout: (pid: string, wid: string) => `/programs/${pid}/${wid}`,
  settings: '/settings',
  tools: (tool?: ToolId) => `/tools${tool ? `/${tool}` : ''}`,
  onboarding: '/onboarding',
} as const

/**
 * Where "Start workout" / "Resume" lands: focus mode or the classic list (Settings.defaultStartMode).
 * React code uses `useLiveWorkoutRoute()` (app/liveRoute.ts).
 */
export const liveWorkoutRoute = (mode: 'focus' | 'classic' | undefined) => (mode === 'classic' ? routes.workout : routes.focus)

/** Top-level tabs shown in the tab bar. */
export const TAB_PATHS = ['/', '/history', '/progress', '/exercises'] as const
