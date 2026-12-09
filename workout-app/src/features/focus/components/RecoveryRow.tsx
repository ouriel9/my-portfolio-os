/**
 * Phase 2b, REST only (V3-WORKOUT-UX §3.1): "התאוששות ♥ 142 ← 118 · עד עכשיו 212 קק״ל" (B10: the
 * Hebrew arrow points the way the text reads) and a 3-minute heart-rate sparkline. Draws nothing
 * without data. `kcal`: under 400 px the live kcal moves here from the top bar.
 */
import { useLocale, useStrings } from '@/i18n'
import { HeartIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import { tpl } from '@/features/workout/tpl'
import { focusStrings } from '../strings'
import type { FocusLive } from './GarminChips'

export function RecoveryRow({ live, withKcal, showSpark }: { live: FocusLive | null | undefined; withKcal: boolean; showSpark: boolean }) {
  const t = useStrings(focusStrings)
  const he = useLocale() === 'he'
  const r = live?.recovery
  const kcal = withKcal && live?.kcal != null ? Math.round(live.kcal) : null
  if (!r && kcal == null) return null
  const spark = showSpark ? (live?.spark ?? []) : []
  return (
    <div data-recovery="" className="flex w-full shrink-0 flex-col items-center gap-0.5">
      <p className="flex flex-wrap items-center justify-center gap-x-1.5 text-[16px] leading-tight text-ink-2">
        {r && (
          <>
            <span>{t.recovery}</span>
            <HeartIcon aria-hidden size={14} weight="fill" />
            {/* Reading order "142 ← 118": in Hebrew the first value sits on the right and the arrow points along the text. */}
            <bdi dir={he ? 'rtl' : 'ltr'} className="whitespace-nowrap">
              <Num value={r.from} /> {he ? '←' : '→'} <Num value={r.to} />
            </bdi>
          </>
        )}
        {r && kcal != null && <span aria-hidden>·</span>}
        {kcal != null && <span>{tpl(t.kcalSoFar, { kcal: <Num value={kcal} /> })}</span>}
      </p>
      {spark.length > 1 && <Sparkline values={spark} />}
    </div>
  )
}

/** 24 px tall, time left to right (never mirrored). */
function Sparkline({ values }: { values: readonly number[] }) {
  const min = Math.min(...values)
  const max = Math.max(...values)
  const span = Math.max(1, max - min)
  const pts = values.map((v, i) => `${((i / (values.length - 1)) * 100).toFixed(2)},${(22 - ((v - min) / span) * 20).toFixed(2)}`).join(' ')
  return (
    <svg aria-hidden viewBox="0 0 100 24" preserveAspectRatio="none" className="h-6 w-full max-w-[280px] text-ink-2" data-sparkline="">
      <polyline points={pts} fill="none" stroke="currentColor" strokeWidth="1.5" vectorEffect="non-scaling-stroke" />
    </svg>
  )
}
