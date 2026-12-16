/**
 * Today's planned items besides the one the screen leads with (3.2, requests §2 and §6), in plan
 * order, each with its own action: a routine starts, an activity logs (the watch records most; the
 * phone's stopwatch is "+" or the activity's own hero), a live one opens, a done one shows its check
 * and opens what closed it. The title line keeps "Edit today" (this date's own list; the weekly
 * plan stays as it is).
 * A lifting session in progress hides every Start (one live session at a time).
 */
import { useState } from 'react'
import { useLocation } from 'wouter'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import type { ActivityTypeId, Program, StretchRoutine } from '@/core/types'
import { useStrings } from '@/i18n'
import { tap } from '@/native/haptics'
import { Button, ListGroup, ListRow, Num } from '@/ui'
import { cn } from '@/ui/cn'
import { CheckIcon, PlayIcon } from '@/ui/icons'
import { Interp } from '@/features/programs/components/Interp'
import { setPendingLabel, setPendingRepeat } from '@/features/activities/pending'
import { DaySheet } from '@/features/schedule/components/DaySheet'
import { PlanItemIcon, usePlanItemName } from '@/features/schedule/components/PlanItemParts'
import type { DayItemState, PlanSource } from '@/features/schedule/plan'
import { planStrings } from '@/features/schedule/planStrings'
import { dominantSide } from '@/features/stretching/lib/expand'
import { routineMeta } from '@/features/stretching/lib/model'
import { stretchStrings } from '@/features/stretching/strings'
import { useStartStretch } from '@/features/stretching/useStartStretch'
import { titleAction } from './TrainParts'

export function TodayList({
  items,
  program,
  routines,
  plan,
  title,
  busy = false,
  className,
}: {
  items: readonly DayItemState[]
  program: Program | null
  routines: readonly StretchRoutine[]
  plan: PlanSource
  /** "Also today" under a hero; "Planned for today" on its own. */
  title: string
  /** A lifting session is in progress: nothing starts from here. */
  busy?: boolean
  className?: string
}) {
  const t = useStrings(planStrings)
  const [editOpen, setEditOpen] = useState(false)
  return (
    <>
      <ListGroup
        title={title}
        className={className}
        action={
          <button type="button" onClick={() => setEditOpen(true)} className={cn(titleAction, '-mb-3')}>
            {t.editToday}
          </button>
        }
      >
        {items.map((item) => (
          <TodayRow key={item.key} item={item} program={program} routines={routines} busy={busy} />
        ))}
      </ListGroup>
      <DaySheet open={editOpen} onOpenChange={setEditOpen} date={Date.now()} program={program} routines={routines} plan={plan} scope="date" />
    </>
  )
}

function TodayRow({
  item,
  program,
  routines,
  busy,
}: {
  item: DayItemState
  program: Program | null
  routines: readonly StretchRoutine[]
  busy: boolean
}) {
  const t = useStrings(planStrings)
  const st = useStrings(stretchStrings)
  const nameOf = usePlanItemName(program, routines)
  const name = nameOf(item)
  const settings = useSettings()
  const routine = item.kind === 'routine' ? routines.find((r) => r.id === item.routineId) : undefined
  const minutes = routine ? routineMeta(routine, dominantSide(settings.dominantHand), settings.stretchSleeper).min : null

  const status =
    item.status === 'done' ? t.done : item.status === 'live' ? t.live : minutes != null ? <Interp text={st.min} values={{ n: <Num value={minutes} /> }} /> : undefined
  const doneHref =
    item.status !== 'done' || !item.doneId ? undefined : item.kind === 'activity' ? routes.activity(item.doneId) : routes.session(item.doneId)

  return (
    <ListRow
      icon={<PlanItemIcon item={item} program={program} className={item.status === 'done' ? 'opacity-60' : undefined} />}
      label={<span className={item.status === 'done' ? 'text-ink-2' : undefined}>{name}</span>}
      description={status}
      href={doneHref}
      chevron={false}
      trailing={
        item.status === 'done' ? (
          <CheckIcon aria-hidden size={22} weight="bold" className="shrink-0 text-success" />
        ) : item.kind === 'routine' ? (
          item.status === 'open' && !busy && routine ? <StartRoutine routineId={routine.id} name={name} /> : null
        ) : item.kind === 'activity' ? (
          <ActivityActions item={item} name={name} />
        ) : null
      }
    />
  )
}

function StartRoutine({ routineId, name }: { routineId: string; name: string }) {
  const t = useStrings(planStrings)
  const { start, starting, sheet } = useStartStretch()
  return (
    <>
      <Button variant="secondary" icon={<PlayIcon weight="fill" />} loading={starting} onClick={() => start(routineId)} aria-label={t.startNamed(name)} className="-me-1 shrink-0">
        {t.start}
      </Button>
      {sheet}
    </>
  )
}

/** A planned activity: "Log" (the form, after the fact). Live: open it. */
function ActivityActions({ item, name }: { item: DayItemState; name: string }) {
  const t = useStrings(planStrings)
  const [, navigate] = useLocation()
  if (item.status === 'live') {
    return (
      <Button variant="secondary" onClick={() => navigate(routes.activityLive)} className="-me-1 shrink-0">
        {t.resume}
      </Button>
    )
  }
  const log = () => {
    tap()
    setPendingLabel(item.label ?? null)
    setPendingRepeat(null)
    navigate(routes.activityNew((item.type ?? 'other') as ActivityTypeId))
  }
  return (
    <Button variant="secondary" onClick={log} aria-label={t.logNamed(name)} className="-me-1 shrink-0">
      {t.log}
    </Button>
  )
}
