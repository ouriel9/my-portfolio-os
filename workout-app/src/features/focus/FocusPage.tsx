// V2-STUB owner: FOCUS
/**
 * Focus mode — the default live-workout screen (spec §5, docs/V2-CONTRACTS.md §5).
 * Routes: #/focus (main) and #/focus/details (details screen: rich cues, setup card + memos,
 * sets table, last sessions, notes, swap). No active session → back to Train.
 *
 * The state machine is ./machine.ts (pure); the native mirror contract is
 * src/native/workoutSession.ts (+ ./sessionPlan.ts converters).
 * Placeholder until FOCUS lands the real screen.
 */
import { Redirect, useLocation, useParams } from 'wouter'
import { useActiveSession } from '@/app/hooks'
import { routes } from '@/app/routes'
import { defineStrings, useStrings } from '@/i18n'
import { Button } from '@/ui/Button'

const strings = defineStrings({
  en: { title: (name: string) => `Workout ${name}`, fullLog: 'Full log' },
  he: { title: (name: string) => `אימון ${name}`, fullLog: 'יומן מלא' },
})

export default function FocusPage() {
  const params = useParams<{ view?: string }>()
  const [, navigate] = useLocation()
  const session = useActiveSession()
  const t = useStrings(strings)
  if (session === undefined) return null
  if (session === null) return <Redirect to={routes.train} replace />
  return (
    <div className="flex min-h-dvh flex-col gap-6 px-4 pt-safe" data-v2-stub="FocusPage" data-view={params.view ?? 'main'}>
      <h1 className="pt-6 text-title text-ink">{t.title(session.title)}</h1>
      <Button size="lg" block onClick={() => navigate(routes.workout)}>
        {t.fullLog}
      </Button>
    </div>
  )
}
