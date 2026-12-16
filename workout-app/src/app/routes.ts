/** A section of the exercise page that a link opens (the page's former tabs; 'technique' opens it closed). */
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
  /* v3 activities (V3-SPEC §10.1 rows 3, 5, 12, 14). */
  /** The log form of a type; `sessionId` links it to that lifting session ("Add cardio"). */
  activityNew: (type: string, sessionId?: string) => `/activity/new/${encodeURIComponent(type)}${sessionId ? `/${sessionId}` : ''}`,
  activityEdit: (id: string) => `/activity/edit/${id}`,
  /** The log form that ends the live phone-timer activity (prefilled). */
  activityEnd: (id: string) => `/activity/end/${id}`,
  /** The live phone-timer activity's screen. */
  activityLive: '/activity/live',
  /** The card's End button and "Still going?" End (a path, not `?end=1`: wouter keeps a hash query in the path). */
  activityLiveEnd: '/activity/live/end',
  activity: (id: string) => `/history/activity/${id}`,
  activityProgress: (family: string) => `/progress/activity/${family}`,
  exercises: '/exercises',
  /** Exercise page. A section segment opens that section and scrolls to it (hash routing + query strings don't mix well). */
  exercise: (id: string, tab?: ExerciseTab) => `/exercises/${encodeURIComponent(id)}${tab ? `/${tab}` : ''}`,
  /** v3 (row 45): a stretch item's page, opened from the stretch catalog, a search or a routine. */
  stretchItem: (id: string) => `/exercises/stretch/${encodeURIComponent(id)}`,
  programs: '/programs',
  program: (pid: string) => `/programs/${pid}`,
  programWorkout: (pid: string, wid: string) => `/programs/${pid}/${wid}`,
  settings: '/settings',
  /** 3.2.0 (D59): one settings group's page (SettingsPage's SETTINGS_GROUPS). */
  settingsGroup: (group: string) => `/settings/${group}`,
  /** v3 (phase 2a): Import from Garmin (Health Connect, FIT / ZIP files). */
  imports: '/settings/imports',
  /** v3 (d): the Stretching screen and a routine's preview / editor. */
  stretching: '/stretching',
  /** 3.2: every stretch item (the catalog), under the Stretching screen. */
  stretchCatalog: '/stretching/all',
  stretchRoutine: (id: string, edit?: boolean) => `/stretching/${encodeURIComponent(id)}${edit ? '/edit' : ''}`,
  /** 3.2 (requests §6): the weekly plan, the one home for what is planned when. */
  schedule: '/schedule',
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
