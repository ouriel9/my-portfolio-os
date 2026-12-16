/**
 * The day sheet (3.2, requests §6): what is planned on one day, in order, with add, move and
 * remove. One sheet for both kinds of change: "Every Monday" edits the weekly plan; "Only 21 Dec"
 * gives that date its own list (an addition, a swap or a skip) and leaves the weekly plan alone.
 * Changes save at once, like the rest of the app. A date's list that comes back to its weekday's
 * is dropped, so a date never stays "changed" for nothing.
 */
import { useState } from 'react'
import { dayKey, startOfDay } from '@/core/dates'
import type { Program, StretchRoutine, WeekdayIndex } from '@/core/types'
import { ACTIVITY_CATALOG, ACTIVITY_ORDER } from '@/data/activities'
import { fmtDate, useL, useStrings } from '@/i18n'
import { select } from '@/native/haptics'
import { Button, DayTag, IconButton, ListGroup, ListRow, SegmentedControl, Sheet } from '@/ui'
import { ArrowDownIcon, ArrowUpIcon, PersonSimpleTaiChiIcon, PlusIcon, XIcon } from '@/ui/icons'
import { plateLabel } from '@/features/programs/model'
import { programStrings } from '@/features/programs/strings'
import { activityIcon } from '@/features/activities/icons'
import { useRecentActivities } from '@/features/activities/hooks'
import { recentOtherLabels } from '@/features/activities/lib/recent'
import { routineName } from '@/features/stretching/lib/seed'
import { weekdayName } from '../format'
import { itemsOn, sameItems, skippedOn, toPlanItems, weeklyDay, weeklyWorkout, type DayItem, type PlanSource } from '../plan'
import { planItemId, saveDate, saveWeekdayWithLifting } from '../planData'
import { isWeekdays, weekdayOf } from '../schedule'
import { planStrings } from '../planStrings'
import { PlanItemIcon, usePlanItemName } from './PlanItemParts'

export type DayScope = 'weekly' | 'date'

export function DaySheet({
  open,
  onOpenChange,
  date,
  program,
  routines,
  plan,
  scope: initialScope = 'weekly',
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  /** Any time on the day. */
  date: number
  program: Program | null
  routines: readonly StretchRoutine[]
  plan: PlanSource
  /** Where the sheet opens: the weekly plan (the plan screen) or this date only (Today). */
  scope?: DayScope
}) {
  const t = useStrings(planStrings)
  const { locale } = useL()
  const weekday = weekdayOf(date) as WeekdayIndex
  const day = dayKey(date)
  // A date before today is history: only the weekly plan can change.
  const datable = startOfDay(date) >= startOfDay(Date.now())
  const [scope, setScope] = useState<DayScope>(datable ? initialScope : 'weekly')
  const [picking, setPicking] = useState(false)
  const nameOf = usePlanItemName(program, routines)
  const fixed = isWeekdays(program)

  const weekly = weeklyDay(program, weekday, plan)
  const dated = itemsOn(program, day, weekday, plan)
  const list = scope === 'weekly' ? weekly : dated
  const skipped = scope === 'date' ? skippedOn(program, day, weekday, plan) : []
  const changed = !!plan.dates?.[day]

  const save = (next: DayItem[]) => {
    select()
    if (scope === 'weekly') {
      const after = next.find((i) => i.kind === 'lifting')?.workoutId ?? null
      void saveWeekdayWithLifting(program?.id ?? null, weekday, toPlanItems(next, false), after, weeklyWorkout(program, weekday))
    } else {
      void saveDate(day, sameItems(next, weekly) ? null : toPlanItems(next, true))
    }
  }
  const move = (i: number, delta: -1 | 1) => {
    const to = i + delta
    if (to < 0 || to >= list.length) return
    const next = [...list]
    ;[next[i], next[to]] = [next[to], next[i]]
    save(next)
  }
  const add = (item: Omit<DayItem, 'key'>) => {
    setPicking(false)
    if (item.kind === 'lifting') {
      const at = list.findIndex((i) => i.kind === 'lifting')
      if (at >= 0) return save(list.map((x, i) => (i === at ? { ...x, workoutId: item.workoutId } : x)))
    }
    save([...list, { ...item, key: planItemId() }])
  }
  const restore = (item: DayItem) => {
    // Back at the place it has in the weekly plan (among what is still there).
    const order = weekly.map((i) => i.key)
    const at = list.findIndex((i) => order.indexOf(i.key) > order.indexOf(item.key))
    const next = [...list]
    next.splice(at < 0 ? next.length : at, 0, item)
    save(next)
  }

  const dateLabel = fmtDate(date, locale, { day: 'numeric', month: 'long' })
  const title = picking ? t.pickTitle : weekdayName(weekday, locale)

  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      onOpenChangeComplete={(o) => {
        if (!o) {
          setPicking(false)
          setScope(datable ? initialScope : 'weekly')
        }
      }}
      title={title}
      description={picking ? undefined : dateLabel}
    >
      {picking ? (
        <AddPicker program={fixed ? program : null} routines={routines} current={list} onPick={add} />
      ) : (
        <div className="flex flex-col gap-5 [&>[data-list-group]]:-mx-4" data-day-sheet={day}>
          {datable && (
            <SegmentedControl<DayScope>
              label={t.scopeLabel}
              value={scope}
              onValueChange={setScope}
              options={[
                { value: 'weekly', label: t.scopeWeekly(weekdayName(weekday, locale)) },
                { value: 'date', label: t.scopeDate(fmtDate(date, locale, { day: 'numeric', month: 'short' })) },
              ]}
            />
          )}
          {list.length === 0 && skipped.length === 0 ? (
            <p className="text-body text-ink-2">{fixed ? t.emptyDay : t.emptyDayRotation}</p>
          ) : (
            <ListGroup>
              {list.map((item, i) => (
                <ListRow
                  key={item.key}
                  icon={<PlanItemIcon item={item} program={program} />}
                  label={nameOf(item)}
                  description={scope === 'date' && item.oneOff ? t.changedMark : undefined}
                  trailing={
                    <span className="-me-2 flex shrink-0 items-center">
                      <IconButton size="sm" label={t.moveUp} icon={<ArrowUpIcon />} disabled={i === 0} onClick={() => move(i, -1)} />
                      <IconButton size="sm" label={t.moveDown} icon={<ArrowDownIcon />} disabled={i === list.length - 1} onClick={() => move(i, 1)} />
                      <IconButton size="sm" label={`${t.remove}: ${nameOf(item)}`} icon={<XIcon />} onClick={() => save(list.filter((x) => x.key !== item.key))} />
                    </span>
                  }
                />
              ))}
              {skipped.map((item) => (
                <ListRow
                  key={item.key}
                  icon={<PlanItemIcon item={item} program={program} className="opacity-50" />}
                  label={<span className="text-ink-3 line-through decoration-1">{nameOf(item)}</span>}
                  description={t.skipped}
                  trailing={
                    <Button variant="ghost" onClick={() => restore(item)} className="-me-2 shrink-0">
                      {t.restore}
                    </Button>
                  }
                />
              ))}
            </ListGroup>
          )}
          <div className="flex flex-col gap-2">
            <Button variant="secondary" block icon={<PlusIcon />} onClick={() => setPicking(true)}>
              {t.add}
            </Button>
            {scope === 'date' && changed && (
              <Button variant="ghost" block onClick={() => (select(), void saveDate(day, null))}>
                {t.resetDate}
              </Button>
            )}
          </div>
        </div>
      )}
    </Sheet>
  )
}

/** What can be added: the program's workouts (fixed days only), the activity types and the routines. */
function AddPicker({
  program,
  routines,
  current,
  onPick,
}: {
  program: Program | null
  routines: readonly StretchRoutine[]
  current: readonly DayItem[]
  onPick: (item: Omit<DayItem, 'key'>) => void
}) {
  const t = useStrings(planStrings)
  const p = useStrings(programStrings)
  const { locale } = useL()
  const recent = useRecentActivities()
  const labels = recentOtherLabels(recent ?? [], 3)
  const lifting = current.find((i) => i.kind === 'lifting')?.workoutId
  const shown = routines.filter((r) => !r.hidden)
  return (
    <div className="flex flex-col gap-6 [&>[data-list-group]]:-mx-4">
      {program && program.workouts.length > 0 && (
        <ListGroup title={t.pickLifting} footer={lifting ? t.pickLiftingNote : undefined}>
          {program.workouts.map((w, i) => (
            <ListRow
              key={w.id}
              icon={<DayTag index={i} label={plateLabel(w.name, i)} />}
              label={p.workout(w.name)}
              description={w.focus || undefined}
              selected={w.id === lifting}
              onClick={() => onPick({ kind: 'lifting', workoutId: w.id })}
            />
          ))}
        </ListGroup>
      )}
      <ListGroup title={t.pickActivity}>
        {ACTIVITY_ORDER.map((type) => {
          const Icon = activityIcon(type)
          return <ListRow key={type} icon={<Icon />} label={ACTIVITY_CATALOG[type].name[locale]} onClick={() => onPick({ kind: 'activity', type })} />
        })}
        {labels.map((label) => {
          const Icon = activityIcon('other')
          return <ListRow key={`o:${label}`} icon={<Icon />} label={<bdi>{label}</bdi>} onClick={() => onPick({ kind: 'activity', type: 'other', label })} />
        })}
      </ListGroup>
      {shown.length > 0 && (
        <ListGroup title={t.pickStretch}>
          {shown.map((r) => (
            <ListRow key={r.id} icon={<PersonSimpleTaiChiIcon />} label={routineName(r, locale)} onClick={() => onPick({ kind: 'routine', routineId: r.id })} />
          ))}
        </ListGroup>
      )}
    </div>
  )
}
