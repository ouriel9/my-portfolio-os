/**
 * Full-screen state shown instead of the app when the database cannot be opened at start
 * (main.tsx → core/db.openDatabase): private browsing, blocked site data, no IndexedDB, a
 * stuck or failed open. Says what failed and how to fix it, and offers one action: try again.
 * Rendered outside <App/> (no router, no shell), so it only uses tokens and plain components.
 */
import type { DbOpenFailure } from '@/core/db'
import { useStrings } from '@/i18n'
import { Button } from '@/ui/Button'
import { ArrowClockwiseIcon, WarningCircleIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { shellStrings } from './strings'

export function StorageUnavailable({ reason }: { reason: DbOpenFailure }) {
  const s = useStrings(shellStrings).storage
  const copy =
    reason === 'blocked'
      ? { title: s.blockedTitle, body: s.blockedBody, steps: s.blockedSteps }
      : reason === 'timeout'
        ? { title: s.timeoutTitle, body: s.timeoutBody, steps: s.timeoutSteps }
        : { title: s.failedTitle, body: s.failedBody, steps: s.failedSteps }

  return (
    <main className="mx-auto flex min-h-dvh w-full max-w-xl flex-col bg-bg px-4 pt-safe text-ink">
      <div className="flex flex-1 flex-col justify-center py-12" role="alert" aria-live="assertive">
        <WarningCircleIcon aria-hidden size={48} className="text-ink-3" />
        <h1 className="mt-4 text-screen-title font-condensed [overflow-wrap:anywhere]">{copy.title}</h1>
        <p className="mt-2 text-body text-ink-2">{copy.body}</p>
        <h2 className="mt-8 text-label text-ink-2">{s.howTo}</h2>
        <ol className="mt-2 flex flex-col gap-3">
          {copy.steps.map((step, i) => (
            <li key={step} className="flex items-baseline gap-3 text-body text-ink">
              <span aria-hidden className="w-4 shrink-0 text-label text-ink-3">
                <Num value={i + 1} />
              </span>
              <span className="min-w-0">{step}</span>
            </li>
          ))}
        </ol>
      </div>
      <div className="pb-[calc(1rem+var(--safe-bottom))] pt-3">
        <Button size="lg" block icon={<ArrowClockwiseIcon />} onClick={() => location.reload()}>
          {s.retry}
        </Button>
      </div>
    </main>
  )
}
