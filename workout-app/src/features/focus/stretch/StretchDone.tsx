/**
 * The stretch done view (V3-SPEC §10.4 row 38): every hold is logged or skipped.
 *
 *   ✓ ניידות: הושלם                          28 px; with skips a neutral icon and "הסתיים"
 *   19 דק׳ · 12 פריטים · 1 דולג · ≈ 40 קק״ל   18 px
 *   (2b) heart rate with the watch
 *   השבוע                                      per target of this session, per side, against 5:00:
 *     כתף אחורית   צד דומיננטי: 4:30 מתוך 5:00  ▮▮▮▮▮▮▮▮▯
 *   הרגיש תפוס היום   [כתף אחורית] [ירך אחורית]
 *   [שמירה וסיום]                               green, 72 px
 *
 * The weekly numbers are this week's finished sessions plus this one. The target is soft: nothing
 * is red, nothing is "missed".
 */
import { useMemo, useState, type ReactNode } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { useLatestBodyweight } from '@/app/hooks'
import { useSettings } from '@/app/settings'
import { db } from '@/core/db'
import type { Session, WorkoutSet } from '@/core/types'
import { STRETCH_TARGETS, WEEKLY_TARGET_SEC, type StretchTargetId } from '@/data/stretches'
import { Kcal } from '@/features/progress/components/Kcal'
import { MetaLine } from '@/features/progress/components/MetaLine'
import { MinutesText } from '@/features/workout/components/LoadText'
import { tpl, tplText } from '@/features/workout/tpl'
import { dominantSide } from '@/features/stretching/lib/expand'
import { stretchEnergy } from '@/features/stretching/lib/energy'
import { markFeltTight } from '@/features/stretching/lib/progression'
import { weeklyTotals, type WeeklyTotals } from '@/features/stretching/lib/weekly'
import { useStretchWeek } from '@/features/stretching/hooks'
import { useL, useStrings } from '@/i18n'
import { Chip } from '@/ui/Chip'
import { cn } from '@/ui/cn'
import { formatClock } from '@/ui/Duration'
import { CheckCircleIcon, PersonSimpleTaiChiIcon } from '@/ui/icons'
import { Num } from '@/ui/Num'
import type { FocusPlan, FocusState } from '../machine'
import type { Side } from './model'
import { stretchRunStrings } from './strings'

type T = (typeof stretchRunStrings)['en']

export function StretchDone({
  session,
  plan,
  state,
  sets,
  now,
  garmin,
  onSave,
  onBack,
}: {
  session: Session
  plan: FocusPlan
  state: FocusState
  sets: WorkoutSet[]
  now: number
  garmin?: ReactNode
  onSave: () => void
  onBack: () => void
}) {
  const t = useStrings(stretchRunStrings)
  const L = useL()
  const { dominantHand } = useSettings()
  const bw = useLatestBodyweight() ?? null
  const dominant = dominantSide(dominantHand)
  const week = useStretchWeek(now)
  const role = useLiveQuery(async () => (session.routineId ? ((await db.routines.get(session.routineId))?.role ?? null) : null), [session.routineId])

  /* ── items done / skipped ── */
  let itemsDone = 0
  let itemsSkipped = 0
  for (const ex of plan.exercises) {
    if (ex.sets.some((x) => state.status[x.setId] === 'done')) itemsDone++
    else itemsSkipped++
  }
  const durationSec = Math.max(0, (now - session.startedAt) / 1000)
  const energy = stretchEnergy({
    durationSec,
    bodyweightKg: session.bodyweightKg ?? bw,
    role: role ?? undefined,
  })

  /* ── this session's seconds per target, and the week with it ── */
  const mine = useMemo(() => weeklyTotals([{ ...session, endedAt: session.endedAt ?? now }], sets, { from: 0, to: Infinity }, dominant), [session, sets, now, dominant])
  const touched = STRETCH_TARGETS.filter((x) => mine[x.id].left + mine[x.id].right > 0)
  const total = (id: StretchTargetId, k: keyof WeeklyTotals[StretchTargetId]) => (week?.totals[id]?.[k] ?? 0) + mine[id][k]

  /* ── felt tight ── */
  const [tight, setTight] = useState<ReadonlySet<StretchTargetId>>(new Set())
  const toggle = (id: StretchTargetId) =>
    setTight((s) => {
      const n = new Set(s)
      if (n.has(id)) n.delete(id)
      else n.add(id)
      return n
    })
  const [saving, setSaving] = useState(false)
  const save = async () => {
    if (saving) return
    setSaving(true)
    try {
      if (tight.size) await markFeltTight([...tight])
    } finally {
      onSave()
      setSaving(false)
    }
  }

  const name = session.title || ''
  const clean = itemsSkipped === 0
  return (
    <div className="flex min-h-0 flex-1 flex-col">
      <section
        data-done=""
        data-stretch-done=""
        data-skips={itemsSkipped || undefined}
        aria-labelledby="stretch-done-title"
        className="flex min-h-0 flex-1 flex-col gap-4 overflow-y-auto px-4 pt-3 pb-4"
      >
        <div className="flex items-center gap-2">
          {clean ? <CheckCircleIcon aria-hidden size={32} weight="fill" className="shrink-0 text-success" /> : <PersonSimpleTaiChiIcon aria-hidden size={32} className="shrink-0 text-ink-2" />}
          <h1 id="stretch-done-title" className="text-[28px] leading-tight font-bold text-ink">
            {clean ? t.doneTitle : t.doneTitlePlain}
          </h1>
        </div>

        <MetaLine className="text-[18px] leading-snug text-ink">
          {name ? <bdi className="font-semibold">{name}</bdi> : ''}
          <span aria-label={t.doneMinutes}>
            <MinutesText seconds={durationSec} />
          </span>
          <span>{itemsDone === 1 ? t.doneItemsOne : tpl(t.doneItems, { n: <Num value={itemsDone} /> })}</span>
          {itemsSkipped > 0 ? <span className="text-ink-2">{itemsSkipped === 1 ? t.doneSkippedOne : tpl(t.doneSkipped, { n: <Num value={itemsSkipped} /> })}</span> : ''}
          {energy ? <Kcal value={energy.kcal} className="text-ink-2" /> : ''}
        </MetaLine>

        {garmin}

        {touched.length > 0 && (
          <div data-done-week="" className="flex flex-col gap-3 rounded-xl border border-line bg-raised p-4 light:bg-surface">
            <h2 className="text-[18px] leading-tight font-semibold text-ink">{t.doneWeek}</h2>
            {touched.map((tg) => {
              const rows: {
                key: string
                label: string
                sec: number
                mark?: boolean
              }[] = tg.dominance
                ? [
                    {
                      key: 'dominant',
                      label: `${t.side[dominant]} (${t.doneDominant})`,
                      sec: total(tg.id, 'dominant'),
                      mark: true,
                    },
                    {
                      key: 'other',
                      label: t.side[other(dominant)],
                      sec: total(tg.id, 'other'),
                    },
                  ]
                : [dominant, other(dominant)].map((sd) => ({
                    key: sd,
                    label: t.side[sd],
                    sec: total(tg.id, sd),
                  }))
              return (
                <div key={tg.id} data-week-target={tg.id} className="flex flex-col gap-1">
                  <p className="text-[16px] leading-tight font-semibold text-ink">{L.text(tg.name)}</p>
                  {rows.map((r) => (
                    <WeekRow key={r.key} label={r.label} sec={r.sec} mark={r.mark} t={t} />
                  ))}
                </div>
              )
            })}
            <p className="text-[15px] leading-snug text-ink-2">{t.doneWeekFoot}</p>
          </div>
        )}

        {touched.length > 0 && (
          <div data-felt-tight="" className="flex flex-col gap-2">
            <h2 className="text-[18px] leading-tight font-semibold text-ink">{t.feltTight}</h2>
            <div className="flex flex-wrap gap-2">
              {touched.map((tg) => (
                <Chip
                  key={tg.id}
                  selected={tight.has(tg.id)}
                  onToggle={() => toggle(tg.id)}
                  role="checkbox"
                  aria-label={tplText(t.feltTightA11y, {
                    target: L.text(tg.name),
                  })}
                >
                  {L.text(tg.name)}
                </Chip>
              ))}
            </div>
            <p className="text-[15px] leading-snug text-ink-2">{t.feltTightSub}</p>
          </div>
        )}

        {itemsSkipped > 0 && (
          <div className="flex flex-col items-center gap-1">
            <p className="text-center text-[16px] text-ink-2">{t.doneSkippedNote}</p>
            <button
              type="button"
              onClick={onBack}
              data-done-back=""
              className="press inline-flex min-h-12 items-center justify-center rounded-md px-4 text-[18px] font-semibold text-ink underline decoration-ink-3 underline-offset-4 active:bg-press"
            >
              {t.doneBack}
            </button>
          </div>
        )}
      </section>
      {/* Save stays in reach whatever the week card's length. */}
      <div className="shrink-0 px-4 pt-2 pb-2">
        <button
          type="button"
          data-done-save=""
          onClick={() => void save()}
          aria-busy={saving || undefined}
          className="press flex h-[72px] w-full items-center justify-center rounded-xl border border-go-edge bg-go text-[24px] font-bold text-go-ink active:opacity-85"
        >
          {t.doneSave}
        </button>
      </div>
    </div>
  )
}

const other = (s: Side): Side => (s === 'left' ? 'right' : 'left')

function WeekRow({ label, sec, mark, t }: { label: string; sec: number; mark?: boolean; t: T }) {
  const share = Math.max(0, Math.min(1, sec / WEEKLY_TARGET_SEC))
  return (
    <div className="flex min-h-6 items-center gap-3" data-week-row="">
      <p className={cn('min-w-0 flex-1 text-[16px] leading-tight', mark ? 'font-semibold text-ink' : 'text-ink-2')}>
        {tpl(t.weekSide, {
          side: label,
          sec: <Num value={formatClock(Math.round(sec))} />,
          goal: <Num value={formatClock(WEEKLY_TARGET_SEC)} />,
        })}
      </p>
      <div aria-hidden className="relative h-2 w-16 shrink-0 overflow-hidden rounded-full bg-ink/15">
        <div className="absolute inset-y-0 start-0 rounded-full bg-ink-2" style={{ width: `${Math.round(share * 1000) / 10}%` }} />
      </div>
    </div>
  )
}
