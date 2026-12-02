/**
 * The PR moment: one compact, non-blocking line under the top bar
 * ("שיא חדש: 82.5 ק״ג × 6 · לחיצת חזה"), revealed on the slow spring once,
 * announced politely, gone after 4 s or on tap. No confetti.
 */
import { useEffect } from 'react'
import { useStrings } from '@/i18n'
import { PRMark } from '@/ui/PRMark'
import { AnimatePresence, exit, m, spring } from '@/ui/motion'
import { workoutStrings } from '../strings'

export interface PRNotice {
  id: number
  value: React.ReactNode
  text: string
  exercise: string
}

export function PRBanner({ notice, onDismiss }: { notice: PRNotice | null; onDismiss: () => void }) {
  const t = useStrings(workoutStrings)
  useEffect(() => {
    if (!notice) return
    const id = setTimeout(onDismiss, 4000)
    return () => clearTimeout(id)
  }, [notice, onDismiss])

  return (
    <>
      <div className="sr-only-live" aria-live="polite">
        {notice ? `${t.prBannerLabel}: ${notice.text}, ${notice.exercise}` : ''}
      </div>
      <div className="pointer-events-none fixed inset-x-0 top-[calc(var(--safe-top)+3.5rem)] z-toast flex justify-center px-2">
        <AnimatePresence initial={false}>
          {notice && (
            <m.button
              key={notice.id}
              type="button"
              onClick={onDismiss}
              aria-hidden
              tabIndex={-1}
              initial={{ y: -12, opacity: 0, scale: 0.98 }}
              animate={{ y: 0, opacity: 1, scale: 1 }}
              exit={{ y: -8, opacity: 0, transition: exit.slow }}
              transition={spring.slow}
              className="pointer-events-auto flex min-h-12 w-full max-w-md items-center gap-2 rounded-md border border-line bg-raised px-4 py-2 text-start text-ink"
            >
              <span className="min-w-0 flex-1 truncate text-body">
                <span className="font-bold text-pr">{t.prNew}</span>
                <span>: </span>
                <PRMark hideLabel animate>
                  <span className="font-bold">{notice.value}</span>
                </PRMark>
                <span className="text-ink-2"> · {notice.exercise}</span>
              </span>
            </m.button>
          )}
        </AnimatePresence>
      </div>
    </>
  )
}
