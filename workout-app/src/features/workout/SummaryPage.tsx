/**
 * Workout summary (/workout/summary/:sessionId). Calm: date, duration, volume,
 * sets; the PR list (the one authored moment: marks drawn in on the slow
 * spring); each exercise's best set with a delta vs last time (sign + arrow +
 * colour); "Update program targets"; optional bodyweight; Done → Train.
 */
import { useEffect, useMemo, useState } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { useParams } from 'wouter'
import { navigate } from 'wouter/use-hash-location'
import { useLatestBodyweight, useProgram, useSession, useSessionSets } from '@/app/hooks'
import { dayKey } from '@/core/dates'
import { workingLoad } from '@/core/progression'
import { getExerciseSets, logBodyweight, updateSession } from '@/core/repo'
import type { PRKind } from '@/core/stats'
import { isWorkingSet, traitsOf } from '@/core/stats'
import type { Session, WorkoutSet } from '@/core/types'
import { formatWeight, fromDisplay, parseDecimal } from '@/core/units'
import { useExerciseLookup } from '@/data/library'
import { fmtDate, useL, useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { success, tap } from '@/native/haptics'
import { Button } from '@/ui/Button'
import { cn } from '@/ui/cn'
import { DayTag } from '@/ui/DayTag'
import { Duration } from '@/ui/Duration'
import { EmptyState } from '@/ui/EmptyState'
import { ArrowDownIcon, ArrowUpIcon, EqualsIcon, InfoIcon, ScalesIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { NumberPad, NumberPadDisplay } from '@/ui/NumberPad'
import { Num } from '@/ui/Num'
import { PageHeader } from '@/ui/PageHeader'
import { PRMark } from '@/ui/PRMark'
import { Section } from '@/ui/Section'
import { Sheet } from '@/ui/Sheet'
import { Skeleton, SkeletonGroup, SkeletonRow } from '@/ui/Skeleton'
import { Weight } from '@/ui/Weight'
import { useUnitLabel, useUnits } from '@/ui/units'
import { EnergySheet, EnergyValue, useSessionEnergy } from './components/Energy'
import { LoadText, VolumeText } from './components/LoadText'
import { setProgramTargets } from './data'
import { useWorkoutIndex } from './hooks'
import { bestSet, compareBest, liveTotals, sessionPRs, type Delta } from './logic'
import { workoutStrings } from './strings'
import { tpl } from './tpl'

export default function SummaryPage() {
  const { sessionId } = useParams<{ sessionId: string }>()
  const session = useSession(sessionId)
  const sets = useSessionSets(sessionId)
  const t = useStrings(workoutStrings)

  if (session === undefined || sets === undefined) return <SummarySkeleton />
  if (session === null) {
    return (
      <>
        <PageHeader title={t.summaryCompleted} compact back={() => navigate('/', { replace: true })} />
        <EmptyState fill title={t.notFoundTitle} description={t.notFoundBody} action={{ label: t.goTrain, onClick: () => navigate('/', { replace: true }) }} />
      </>
    )
  }
  return <Summary session={session} sets={sets} />
}

const PR_ORDER: PRKind[] = ['weight', 'e1rm', 'assist', 'reps', 'volume']

function Summary({ session, sets }: { session: Session; sets: WorkoutSet[] }) {
  const t = useStrings(workoutStrings)
  const L = useL()
  const locale = useLocale()
  const lookup = useExerciseLookup()
  const index = useWorkoutIndex(session)
  const latestBw = useLatestBodyweight() ?? null
  const [bwOpen, setBwOpen] = useState(false)
  const [energyOpen, setEnergyOpen] = useState(false)

  const done = useMemo(() => sets.filter((s) => s.done), [sets])
  const energy = useSessionEnergy(session, done)
  const totals = liveTotals(done, (id) => traitsOf(lookup(id)), session.bodyweightKg ?? latestBw)
  const duration = ((session.endedAt ?? Date.now()) - session.startedAt) / 1000

  // History before this workout, per exercise: PR baseline + "last time".
  const exIds = useMemo(() => [...new Set(done.map((s) => s.exerciseId))], [done])
  const history = useLiveQuery(async () => {
    const out = new Map<string, { prior: WorkoutSet[]; last: WorkoutSet[] }>()
    for (const id of exIds) {
      const prior = (await getExerciseSets(id)).filter((s) => s.sessionId !== session.id && s.completedAt < session.startedAt)
      let lastId: string | null = null
      let lastAt = 0
      for (const s of prior) if (s.completedAt > lastAt) [lastAt, lastId] = [s.completedAt, s.sessionId]
      out.set(id, { prior, last: prior.filter((s) => s.sessionId === lastId) })
    }
    return out
  }, [exIds.join('|'), session.id, session.startedAt])

  const rows = useMemo(() => {
    return session.exercises
      .map((se) => {
        const ex = lookup(se.exerciseId)
        const own = done.filter((s) => s.sessionExerciseId === se.id)
        if (!own.length) return null
        const traits = traitsOf(ex)
        const h = history?.get(se.exerciseId)
        const best = bestSet(own, traits, ex.logType)
        const delta = h ? compareBest(best, bestSet(h.last, traits, ex.logType), ex.logType) : null
        const prs = h ? sessionPRs(own, h.prior, traits) : new Map<string, PRKind[]>()
        // The headline PR set: most important kind first, then the heaviest.
        let prSet: WorkoutSet | null = null
        let prKinds: PRKind[] = []
        for (const s of own) {
          const k = prs.get(s.id)
          if (!k) continue
          const rank = Math.min(...k.map((x) => PR_ORDER.indexOf(x)))
          const cur = prSet ? Math.min(...prKinds.map((x) => PR_ORDER.indexOf(x))) : Infinity
          if (!prSet || rank < cur || (rank === cur && (s.weightKg ?? 0) > (prSet.weightKg ?? 0))) {
            prSet = s
            prKinds = k
          }
        }
        const allKinds = [...new Set([...prs.values()].flat())].sort((a, b) => PR_ORDER.indexOf(a) - PR_ORDER.indexOf(b))
        const working = own.filter(isWorkingSet).length
        return { se, ex, name: L.text(ex.name), own, working, best, delta, prSet, prKinds: allKinds }
      })
      .filter((r): r is NonNullable<typeof r> => !!r)
  }, [session.exercises, done, history, lookup, L])

  const prRows = rows.filter((r) => r.prSet)
  const dateText = fmtDate(session.startedAt, locale, { weekday: 'long', day: 'numeric', month: 'long' })
  const timeText = fmtDate(session.startedAt, locale, { hour: '2-digit', minute: '2-digit' })

  return (
    <>
      <PageHeader
        title={t.workoutTitle(session.title)}
        leading={<DayTag index={index} label={session.title} size="lg" />}
        subtitle={
          <>
            {dateText} · <Num value={timeText} />
          </>
        }
        back={() => navigate('/', { replace: true })}
      />

      <ListGroup insetDividers={false}>
        <ListRow label={t.duration} trailing={<Duration seconds={duration} format="minutes" className="text-body text-ink" />} />
        <ListRow label={t.sets} trailing={<Num value={totals.done} className="text-body text-ink" />} />
        <ListRow label={t.volume} trailing={<VolumeText kg={totals.volumeKg} className="text-body text-ink" />} />
        {energy && (
          <ListRow
            label={t.calories}
            onClick={() => setEnergyOpen(true)}
            trailing={
              <span className="inline-flex items-center gap-2">
                <EnergyValue kcal={energy.kcal} className="text-body text-ink" />
                <InfoIcon aria-hidden size={20} className="text-ink-3" />
              </span>
            }
          />
        )}
      </ListGroup>

      {prRows.length > 0 && (
        <Section title={t.summaryPrs} gutter={false}>
          <div aria-live="polite">
            <ListGroup>
              {prRows.map((r) => (
                <ListRow
                  key={r.se.id}
                  label={r.name}
                  description={r.prKinds.map((k) => t.prKinds[k]).join(' · ')}
                  trailing={
                    <PRMark animate>
                      <LoadText
                        kg={r.prSet!.weightKg}
                        reps={r.prSet!.reps}
                        durationSec={r.prSet!.durationSec}
                        logType={r.ex.logType}
                        className="text-body font-semibold text-ink"
                      />
                    </PRMark>
                  }
                />
              ))}
            </ListGroup>
          </div>
        </Section>
      )}

      <Section title={t.summaryExercises} gutter={false}>
        {history === undefined ? (
          <SkeletonGroup>
            {rows.map((r) => (
              <SkeletonRow key={r.se.id} leading={false} />
            ))}
          </SkeletonGroup>
        ) : (
          <ListGroup>
            {rows.map((r) => (
              <ListRow
                key={r.se.id}
                label={r.name}
                description={
                  <span className="inline-flex flex-wrap items-center gap-x-2">
                    <span>{tpl(t.setsCount(r.working), { n: <Num value={r.working} /> })}</span>
                    <span aria-hidden>·</span>
                    {r.best && (
                      <LoadText
                        kg={r.best.weightKg}
                        reps={r.best.reps}
                        durationSec={r.best.durationSec}
                        logType={r.ex.logType}
                        className="text-ink"
                      />
                    )}
                  </span>
                }
                trailing={r.delta && <DeltaTag delta={r.delta} />}
              />
            ))}
          </ListGroup>
        )}
      </Section>

      <Section gutter={false}>
        <TargetsToggle session={session} done={done} />
        <div className="h-6" />
        <ListGroup>
          <ListRow
            icon={<ScalesIcon />}
            label={t.bodyweight}
            onClick={() => setBwOpen(true)}
            chevron
            detail={session.bodyweightKg != null ? <Weight kg={session.bodyweightKg} /> : t.bodyweightAdd}
          />
        </ListGroup>
      </Section>

      <div aria-hidden className="h-24" />
      <div className="fixed inset-x-0 bottom-0 z-sticky border-t border-line bg-bg px-4 pb-[calc(0.75rem+var(--safe-bottom))] pt-3">
        <div className="mx-auto max-w-xl">
          <Button
            size="lg"
            block
            onClick={() => {
              tap()
              navigate('/', { replace: true })
            }}
          >
            {t.summaryDone}
          </Button>
        </div>
      </div>

      <EnergySheet
        open={energyOpen}
        onOpenChange={setEnergyOpen}
        energy={energy}
        onLogBodyweight={() => setBwOpen(true)}
      />
      <BodyweightSheet
        open={bwOpen}
        onOpenChange={setBwOpen}
        initialKg={session.bodyweightKg ?? null}
        ghostKg={latestBw}
        onSave={async (kg) => {
          await logBodyweight(kg, dayKey(session.startedAt))
          await updateSession(session.id, { bodyweightKg: kg })
          success()
          setBwOpen(false)
        }}
      />
    </>
  )
}

/* ───────────────────────── Delta ───────────────────────── */

function DeltaTag({ delta }: { delta: Delta }) {
  const t = useStrings(workoutStrings)
  const c = useStrings(common)
  if (delta.kind === 'first') return <span className="text-caption text-ink-2">{t.summaryFirst}</span>
  if (delta.kind === 'same')
    return (
      <span className="inline-flex items-center gap-1 text-caption text-ink-2">
        <EqualsIcon size={16} aria-hidden />
        <span className="sr-only">{t.summarySame}</span>
      </span>
    )
  const up = delta.value > 0
  const Icon = up ? ArrowUpIcon : ArrowDownIcon
  return (
    <span className={cn('inline-flex items-center gap-1 text-label', up ? 'text-success' : 'text-ink-2')}>
      <Icon size={16} weight="bold" aria-hidden />
      <span className="sr-only">{up ? t.deltaUp : t.deltaDown}</span>
      {delta.kind === 'weight' ? (
        <Weight kg={delta.value} sign />
      ) : delta.kind === 'reps' ? (
        <Num value={delta.value} sign unit={t.repUnit(delta.value)} />
      ) : (
        <Num value={delta.value} sign unit={c.sec} />
      )}
    </span>
  )
}

/* ───────────────────────── Program targets ───────────────────────── */

const prevKey = (id: string) => `forma.workout.targetsPrev.${id}`

function TargetsToggle({ session, done }: { session: Session; done: WorkoutSet[] }) {
  const t = useStrings(workoutStrings)
  const program = useProgram(session.programId ?? null)
  const workout = program?.workouts.find((w) => w.id === session.workoutId)

  // Written exactly where the workout screen reads it: slot.targetKg (kg, the working load;
  // added load for bodyweight), keyed by the session exercise's slot, and only while the slot
  // still holds that exercise (a replaced exercise's sets never become the old slot's target).
  const targets = useMemo(() => {
    const out: Record<string, number> = {}
    if (!workout) return out
    for (const se of session.exercises) {
      const slot = se.slotId ? workout.exercises.find((x) => x.id === se.slotId) : undefined
      if (!slot || slot.exerciseId !== se.exerciseId) continue
      const w = workingLoad(done.filter((s) => s.sessionExerciseId === se.id))
      if (w != null) out[slot.id] = w
    }
    return out
  }, [workout, session.exercises, done])

  const ids = Object.keys(targets)
  const checked = !!workout && ids.length > 0 && ids.every((id) => workout.exercises.find((x) => x.id === id)?.targetKg === targets[id])
  const [busy, setBusy] = useState(false)

  if (program === undefined) return <Skeleton className="mx-4 h-14" />
  if (!program || !workout || !ids.length) {
    return (
      <ListGroup>
        <ListRow label={t.updateTargets} description={t.updateTargetsNone} disabled />
      </ListGroup>
    )
  }

  const toggle = async (on: boolean) => {
    if (busy) return
    setBusy(true)
    try {
      if (on) {
        const prev = await setProgramTargets(program.id, workout.id, targets)
        try {
          sessionStorage.setItem(prevKey(session.id), JSON.stringify(prev))
        } catch {
          /* private mode: undo falls back to clearing */
        }
      } else {
        let prev: Record<string, number | null> | null = null
        try {
          prev = JSON.parse(sessionStorage.getItem(prevKey(session.id)) || 'null')
        } catch {
          prev = null
        }
        await setProgramTargets(program.id, workout.id, prev ?? Object.fromEntries(ids.map((id) => [id, null])))
      }
    } finally {
      setBusy(false)
    }
  }

  return (
    <ListGroup>
      <ListRow
        label={t.updateTargets}
        description={tpl(t.updateTargetsHelp, { name: <bdi>{session.title}</bdi> })}
        switch={{ checked, onCheckedChange: (v) => void toggle(v) }}
      />
    </ListGroup>
  )
}

/* ───────────────────────── Bodyweight ───────────────────────── */

function BodyweightSheet({
  open,
  onOpenChange,
  initialKg,
  ghostKg,
  onSave,
}: {
  open: boolean
  onOpenChange: (o: boolean) => void
  initialKg: number | null
  ghostKg: number | null
  onSave: (kg: number) => Promise<void>
}) {
  const t = useStrings(workoutStrings)
  const units = useUnits()
  const unit = useUnitLabel()
  const [value, setValue] = useState('')
  useEffect(() => {
    if (open) setValue(initialKg != null ? formatWeight(initialKg, units) : '')
  }, [open, initialKg, units])
  const ghost = ghostKg != null ? formatWeight(ghostKg, units) : ''
  const parsed = parseDecimal(value || ghost)
  const save = () => {
    if (parsed == null || parsed <= 0) return
    void onSave(Number(fromDisplay(parsed, units).toFixed(2)))
  }
  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      title={t.bodyweightTitle}
      footer={
        <Button size="lg" block disabled={parsed == null || parsed <= 0} onClick={save}>
          {t.bodyweightSave}
        </Button>
      }
    >
      <NumberPadDisplay value={value} placeholder={ghost} unit={unit} label={t.bodyweight} active className="mb-3" />
      <NumberPad value={value} onValueChange={setValue} step={units === 'kg' ? 0.1 : 0.2} maxDecimals={1} editKey={open ? 'bw' : 'closed'} />
    </Sheet>
  )
}

/* ───────────────────────── Loading ───────────────────────── */

function SummarySkeleton() {
  return (
    <div className="pt-safe">
      <div className="h-12" />
      <SkeletonGroup className="flex flex-col gap-3 px-4">
        <div className="flex items-center gap-3">
          <Skeleton className="size-10" />
          <Skeleton className="h-7 w-32" />
        </div>
        <Skeleton className="h-4 w-48" />
        <div className="mt-4 flex flex-col gap-2">
          {[0, 1, 2].map((i) => (
            <Skeleton key={i} className="h-12" />
          ))}
        </div>
      </SkeletonGroup>
    </div>
  )
}
