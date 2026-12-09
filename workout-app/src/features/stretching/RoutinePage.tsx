/**
 * /stretching/:id (and /stretching/:id/edit): one routine. Preview: its items in order with a
 * still and the dose of each (a tap opens the item), the weekday slots (its own, separate from
 * the lifting plan, never "missed"), the safety line and "Start". Edit: rename, hold, sides, PNF
 * cycles, reorder, add and remove items; a bundled routine is hidden, never deleted.
 */
import { useMemo, useRef, useState } from 'react'
import { useLiveQuery } from 'dexie-react-hooks'
import { useLocation, useParams } from 'wouter'
import { useActiveProgram } from '@/app/hooks'
import { useLiveWorkoutRoute } from '@/app/liveRoute'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import { db } from '@/core/db'
import { getStretchItem, STRETCH_ITEMS, stretchMeta } from '@/data/stretches'
import { useL, useLocale, useStrings } from '@/i18n'
import { tap } from '@/native/haptics'
import { Interp } from '@/features/programs/components/Interp'
import { weekStartFor } from '@/features/progress/lib/weeks'
import { displayOrder } from '@/features/schedule/schedule'
import {
  Button,
  Chip,
  ChipGroup,
  ConfirmDialog,
  EmptyState,
  IconButton,
  ListGroup,
  ListRow,
  Num,
  PageHeader,
  SegmentedControl,
  Sheet,
  Stepper,
  TextField,
  toast,
  toastError,
  useStickyActionInset,
} from '@/ui'
import { ArrowDownIcon, ArrowUpIcon, CopyIcon, EyeIcon, PlusIcon, TrashIcon } from '@/ui/icons'
import { HandSheet } from './components/HandSheet'
import { ItemSheet } from './components/ItemSheet'
import { DoseText, Thumb, useWeekdayNames } from './components/shared'
import { dominantSide, type SidePolicy } from './lib/expand'
import {
  addItem,
  copyRoutine,
  hasPnf,
  HOLD_LIMIT_SEC,
  HOLD_MIN_SEC,
  moveSlot,
  PNF_LIMIT,
  removeSlot,
  renameRoutine,
  routineMeta,
  setHold,
  setPnf,
  setPolicy,
  slotDose,
  toggleDay,
  visibleSlots,
} from './lib/model'
import { routineBlurb, routineName } from './lib/seed'
import { startStretchSession } from './startStretch'
import { stretchStrings } from './strings'
import { slotHoldSec } from './lib/expand'
import type { ProgramExercise, StretchRoutine } from '@/core/types'

export default function RoutinePage() {
  const { id, mode } = useParams<{ id: string; mode?: string }>()
  const routine = useLiveQuery(async () => (await db.routines.get(id)) ?? null, [id])
  const t = useStrings(stretchStrings)
  if (routine === undefined) return <PageHeader title="" back={routes.stretching} />
  if (routine === null) {
    return (
      <>
        <PageHeader title={t.title} back={routes.stretching} />
        <EmptyState title={t.emptyRoutine} />
      </>
    )
  }
  return <Routine routine={routine} edit={mode === 'edit'} />
}

function Routine({ routine, edit }: { routine: StretchRoutine; edit: boolean }) {
  const t = useStrings(stretchStrings)
  const locale = useLocale()
  const { text } = useL()
  const settings = useSettings()
  const program = useActiveProgram()
  const [, go] = useLocation()
  const live = useLiveWorkoutRoute()
  const dayNames = useWeekdayNames()
  const [itemId, setItemId] = useState<string | null>(null)
  const [pickerOpen, setPickerOpen] = useState(false)
  const [handOpen, setHandOpen] = useState(false)
  const [starting, setStarting] = useState(false)
  const startRef = useRef<HTMLDivElement>(null)
  useStickyActionInset(startRef, !edit)

  const dominant = dominantSide(settings.dominantHand)
  const slots = visibleSlots(routine, settings.stretchSleeper)
  const meta = routineMeta(routine, dominant, settings.stretchSleeper)
  const name = routineName(routine, locale)
  const bundledName = routineName({ templateId: routine.templateId }, locale)
  const blurb = routineBlurb(routine, locale)
  const save = (next: StretchRoutine) => void db.routines.put(next)
  const setEdit = (on: boolean) => go(routes.stretchRoutine(routine.id, on), { replace: true })
  const after = (routine.offerAfter ?? [])
    .map((w) => program?.workouts.find((x) => x.id === w)?.name)
    .filter((x): x is string => !!x)
    .join(', ')

  const doStart = async () => {
    if (starting) return
    setStarting(true)
    try {
      const res = await startStretchSession(routine.id)
      if (!res.ok) return toastError(res.reason === 'empty' ? t.emptyRoutine : t.startFailed)
      if (res.resumed) toast(t.startedElsewhere)
      go(live)
    } catch {
      toastError(t.startFailed)
    } finally {
      setStarting(false)
    }
  }
  const start = () => {
    tap()
    if (settings.dominantHand === undefined) return setHandOpen(true)
    void doStart()
  }

  return (
    <>
      <PageHeader
        title={name}
        back={routes.stretching}
        subtitle={
          <>
            <Interp text={t.min} values={{ n: <Num value={meta.min} /> }} />
            {' · '}
            {meta.items === 1 ? t.item1 : <Interp text={t.items} values={{ n: <Num value={meta.items} /> }} />}
          </>
        }
        actions={
          <Button variant="ghost" size="md" onClick={() => setEdit(!edit)}>
            {edit ? t.saved : t.edit}
          </Button>
        }
      />
      <div className="flex flex-col gap-6 pb-6" data-testid={edit ? 'stretch-editor' : 'stretch-routine'}>
        {!edit && (blurb || after) && (
          <div className="flex flex-col gap-1 px-4">
            {blurb && <p className="text-body text-ink-2">{blurb}</p>}
            {after && (
              <p className="text-caption text-ink-3">
                <Interp text={t.cooldownAfter} values={{ w: after }} />
              </p>
            )}
            {routine.record === false && <p className="text-caption text-ink-3">{t.guideOnly}</p>}
          </div>
        )}

        {edit ? (
          <>
            <div className="px-4">
              <NameField key={routine.id} value={routine.name ?? bundledName} onCommit={(v) => save(renameRoutine(routine, v, bundledName))} />
            </div>
            <ul role="list" className="flex flex-col border-y border-line" data-testid="stretch-slots">
              {slots.map((s, i) => (
                <SlotEditor
                  key={s.id}
                  slot={s}
                  first={i === 0}
                  last={i === slots.length - 1}
                  onChange={save}
                  routine={routine}
                  onOpen={() => setItemId(s.exerciseId)}
                />
              ))}
            </ul>
            <div className="px-4">
              <Button variant="secondary" size="lg" block icon={<PlusIcon />} onClick={() => setPickerOpen(true)}>
                {t.addItem}
              </Button>
            </div>
            <DaysGroup routine={routine} dayNames={dayNames} onChange={save} />
            <ListGroup footer={routine.templateId ? t.hideNote : undefined}>
              <ListRow
                icon={<CopyIcon />}
                label={t.duplicate}
                onClick={async () => {
                  const copy = copyRoutine(routine, `${name} 2`.slice(0, 40))
                  await db.routines.put(copy)
                  toast(t.created)
                  go(routes.stretchRoutine(copy.id, true))
                }}
              />
              {routine.templateId ? (
                <ListRow
                  icon={<EyeIcon />}
                  label={t.hide}
                  onClick={async () => {
                    await db.routines.update(routine.id, {
                      hidden: true,
                      updatedAt: Date.now(),
                    })
                    go(routes.stretching)
                  }}
                />
              ) : (
                <ConfirmDialog
                  title={t.deleteTitle}
                  description={t.deleteBody}
                  confirmLabel={t.delete}
                  cancelLabel={t.cancel}
                  onConfirm={async () => {
                    await db.routines.delete(routine.id)
                    go(routes.stretching)
                  }}
                  trigger={
                    <button
                      type="button"
                      className="relative flex min-h-14 w-full items-center gap-3 px-4 text-start text-body text-danger active:bg-press"
                    >
                      <TrashIcon aria-hidden className="size-6" />
                      {t.delete}
                    </button>
                  }
                />
              )}
            </ListGroup>
          </>
        ) : (
          <>
            {slots.length === 0 ? (
              <EmptyState title={t.emptyRoutine} action={{ label: t.edit, onClick: () => setEdit(true) }} />
            ) : (
              <ListGroup title={t.preview} footer={t.safety}>
                {slots.map((s) => {
                  const item = getStretchItem(s.exerciseId)!
                  return (
                    <ListRow
                      key={s.id}
                      label={text(item.name)}
                      description={<DoseText dose={slotDose(s, item)} />}
                      trailing={<Thumb item={s.exerciseId} label={text(item.name)} size={48} />}
                      onClick={() => setItemId(s.exerciseId)}
                    />
                  )
                })}
              </ListGroup>
            )}
            <div ref={startRef} className="px-4">
              <Button size="lg" block loading={starting} disabled={slots.length === 0} onClick={start} data-testid="stretch-start">
                {t.start}
              </Button>
            </div>
            <DaysGroup routine={routine} dayNames={dayNames} onChange={save} />
          </>
        )}
      </div>

      <ItemSheet itemId={itemId} onClose={() => setItemId(null)} />
      <HandSheet open={handOpen} onOpenChange={setHandOpen} onDone={() => void doStart()} />
      <PickerSheet
        open={pickerOpen}
        onOpenChange={setPickerOpen}
        routine={routine}
        sleeper={settings.stretchSleeper}
        onPick={(itemIdPicked) => {
          save(addItem(routine, itemIdPicked))
          setPickerOpen(false)
          tap()
        }}
      />
    </>
  )
}

function NameField({ value, onCommit }: { value: string; onCommit: (v: string) => void }) {
  const t = useStrings(stretchStrings)
  const [v, setV] = useState(value)
  return <TextField label={t.rename} value={v} onValueChange={setV} onBlur={() => onCommit(v)} maxLength={40} />
}

function DaysGroup({
  routine,
  dayNames,
  onChange,
}: {
  routine: StretchRoutine
  dayNames: Record<number, string>
  onChange: (r: StretchRoutine) => void
}) {
  const t = useStrings(stretchStrings)
  const locale = useLocale()
  const settings = useSettings()
  const order = useMemo(() => displayOrder(weekStartFor(locale, settings.weekStartsOn)), [locale, settings.weekStartsOn])
  return (
    <section className="flex flex-col gap-2 px-4" data-testid="stretch-days">
      <h2 className="text-label text-ink-2">{t.daysTitle}</h2>
      <ChipGroup label={t.daysTitle}>
        {order.map((d) => (
          <Chip key={d} role="checkbox" selected={(routine.days ?? []).includes(d)} onToggle={() => onChange(toggleDay(routine, d))}>
            {dayNames[d]}
          </Chip>
        ))}
      </ChipGroup>
      <p className="text-caption text-ink-3">{t.daysFooter}</p>
    </section>
  )
}

function SlotEditor({
  slot,
  routine,
  first,
  last,
  onChange,
  onOpen,
}: {
  slot: ProgramExercise
  routine: StretchRoutine
  first: boolean
  last: boolean
  onChange: (r: StretchRoutine) => void
  onOpen: () => void
}) {
  const t = useStrings(stretchStrings)
  const { text } = useL()
  const item = getStretchItem(slot.exerciseId)
  if (!item) return null
  const policy: SidePolicy = slot.sidePolicy ?? 'both'
  return (
    <li className="flex flex-col gap-3 border-b border-line px-4 py-3 last:border-b-0" data-slot={slot.exerciseId}>
      <div className="flex items-center gap-1">
        <button type="button" onClick={onOpen} className="flex min-h-11 min-w-0 flex-1 flex-col text-start">
          <span className="text-body break-words text-ink">{text(item.name)}</span>
          <span className="text-caption text-ink-2">
            <DoseText dose={slotDose(slot, item)} />
          </span>
        </button>
        <IconButton label={t.moveUp} icon={<ArrowUpIcon />} size="sm" disabled={first} onClick={() => onChange(moveSlot(routine, slot.id, -1))} />
        <IconButton label={t.moveDown} icon={<ArrowDownIcon />} size="sm" disabled={last} onClick={() => onChange(moveSlot(routine, slot.id, 1))} />
        <IconButton label={t.remove} icon={<TrashIcon />} size="sm" onClick={() => onChange(removeSlot(routine, slot.id))} />
      </div>
      <div className="flex flex-wrap items-center justify-between gap-3">
        <span className="text-label text-ink-2">{t.holdSec}</span>
        <Stepper
          size="md"
          label={t.holdSec}
          value={slotHoldSec(slot, item)}
          step={5}
          min={HOLD_MIN_SEC}
          max={HOLD_LIMIT_SEC}
          onValueChange={(v) => onChange(setHold(routine, slot.id, v))}
        />
      </div>
      {item.perSide && (
        <div className="flex flex-col gap-2">
          <span className="text-label text-ink-2">{t.sidesPolicy}</span>
          <SegmentedControl<SidePolicy>
            label={t.sidesPolicy}
            value={policy}
            onValueChange={(v) => onChange(setPolicy(routine, slot.id, v))}
            options={[
              { value: 'both', label: t.both },
              { value: 'dominant-extra', label: t.dominantExtra },
              { value: 'dominant-only', label: t.dominantOnly },
            ]}
          />
        </div>
      )}
      {hasPnf(slot.exerciseId) && (
        <div className="flex flex-wrap items-center justify-between gap-3">
          <span className="text-label text-ink-2">{t.pnfCycles}</span>
          <Stepper
            size="md"
            label={t.pnfCycles}
            value={slot.pnfCycles ?? 0}
            min={0}
            max={PNF_LIMIT}
            onValueChange={(v) => onChange(setPnf(routine, slot.id, v))}
          />
        </div>
      )}
    </li>
  )
}

function PickerSheet({
  open,
  onOpenChange,
  routine,
  sleeper,
  onPick,
}: {
  open: boolean
  onOpenChange: (o: boolean) => void
  routine: StretchRoutine
  sleeper: boolean
  onPick: (itemId: string) => void
}) {
  const t = useStrings(stretchStrings)
  const { text } = useL()
  const have = new Set(routine.exercises.map((s) => s.exerciseId))
  const items = STRETCH_ITEMS.filter((i) => sleeper || !stretchMeta(i.id)?.optIn)
  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={t.pickItem}>
      <ListGroup>
        {items.map((i) => (
          <ListRow
            key={i.id}
            label={text(i.name)}
            description={have.has(i.id) ? t.already : undefined}
            trailing={<Thumb item={i.id} label={text(i.name)} size={44} />}
            onClick={() => onPick(i.id)}
          />
        ))}
      </ListGroup>
    </Sheet>
  )
}
