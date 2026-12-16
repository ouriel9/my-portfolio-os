/**
 * /stretching/:id (and /stretching/:id/edit): one routine. Preview: its items in order with a
 * still and the dose of each (a tap opens the item), the days the weekly plan holds it (a row into
 * the plan, 3.2: the plan is the one home of days), the safety line and "Start". Edit: rename, hold, sides, PNF
 * cycles, reorder, add and remove items; a bundled routine is hidden, never deleted.
 * V3-WORKOUT-UX §3.16: "Start · 40 min" stays at the bottom of the screen while the preview scrolls;
 * in the editor each item is one closed row ("60 s per side", ↑ ↓ and remove), and a tap opens its
 * hold, sides and PNF controls, one item at a time (no drag to reorder).
 */
import { useMemo, useState, type ReactNode } from 'react'
import { useLocation, useParams } from 'wouter'
import { useActiveProgram } from '@/app/hooks'
import { routes } from '@/app/routes'
import { useSettings } from '@/app/settings'
import { db } from '@/core/db'
import { getStretchItem, STRETCH_ITEMS, stretchMeta } from '@/data/stretches'
import { useL, useLocale, useStrings } from '@/i18n'
import { tap } from '@/native/haptics'
import { Interp } from '@/features/programs/components/Interp'
import { weekStartFor } from '@/features/progress/lib/weeks'
import { displayOrder } from '@/features/schedule/schedule'
import { routineWeekdays } from '@/features/schedule/plan'
import { usePlan } from '@/features/schedule/planData'
import { planStrings } from '@/features/schedule/planStrings'
import {
  Button,
  ConfirmDialog,
  EmptyState,
  ListGroup,
  ListRow,
  Num,
  PageHeader,
  SegmentedControl,
  Sheet,
  Stepper,
  TextField,
  toast,
  toastUndo,
} from '@/ui'
import { cn } from '@/ui/cn'
import { CalendarBlankIcon, CaretDownIcon, CopyIcon, EyeIcon, InfoIcon, PlusIcon, TrashIcon } from '@/ui/icons'
import { programStrings } from '@/features/programs/strings'
import { ListGroupShell, rowDivider } from '@/features/programs/components/ListShell'
import { SortableList } from '@/features/programs/components/SortableList'
import { SwipeToRemove } from '@/features/programs/components/SwipeToRemove'
import { StickyAction } from '@/features/home/components/TrainParts'
import { StretchRow } from '@/features/exercises/components/StretchList'
import { ItemSheet } from './components/ItemSheet'
import { useRoutines } from './hooks'
import { DoseText, useWeekdayNames } from './components/shared'
import { dominantSide, type SidePolicy } from './lib/expand'
import {
  addItem,
  copyRoutine,
  hasPnf,
  HOLD_LIMIT_SEC,
  HOLD_MIN_SEC,
  insertSlotAt,
  PNF_LIMIT,
  removeSlot,
  reorderSlots,
  renameRoutine,
  routineMeta,
  setHold,
  setPnf,
  setPolicy,
  slotDose,
  visibleSlots,
} from './lib/model'
import { routineBlurb, routineExpect, routineName } from './lib/seed'
import { useStartStretch } from './useStartStretch'
import { stretchStrings } from './strings'
import { slotHoldSec } from './lib/expand'
import type { ProgramExercise, StretchRoutine } from '@/core/types'

export default function RoutinePage() {
  const { id, mode } = useParams<{ id: string; mode?: string }>()
  const rows = useRoutines()
  const routine = rows === undefined ? undefined : (rows.find((r) => r.id === id) ?? null)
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
  const dayNames = useWeekdayNames()
  const [itemId, setItemId] = useState<string | null>(null)
  const [pickerOpen, setPickerOpen] = useState(false)
  const { start, starting, sheet: startSheet } = useStartStretch()
  // The editor's one open item (an accordion: opening one closes the other).
  const [openSlot, setOpenSlot] = useState<string | null>(null)

  const dominant = dominantSide(settings.dominantHand)
  const slots = visibleSlots(routine, settings.stretchSleeper)
  const meta = routineMeta(routine, dominant, settings.stretchSleeper)
  const name = routineName(routine, locale)
  const bundledName = routineName({ templateId: routine.templateId }, locale)
  const blurb = routineBlurb(routine, locale)
  const expect = routineExpect(routine, locale)
  const save = (next: StretchRoutine) => void db.routines.put(next)
  const p = useStrings(programStrings)
  /** Removes an item with Undo (back at its place, unless the item was added again meanwhile). */
  const remove = (slot: ProgramExercise) => {
    const at = routine.exercises.findIndex((x) => x.id === slot.id)
    if (openSlot === slot.id) setOpenSlot(null)
    save(removeSlot(routine, slot.id))
    const item = getStretchItem(slot.exerciseId)
    toastUndo(t.removedItem(item ? text(item.name) : ''), () => {
      void db.routines.get(routine.id).then((now) => now && save(insertSlotAt(now, slot, at)))
    })
  }
  const setEdit = (on: boolean) => go(routes.stretchRoutine(routine.id, on), { replace: true })
  const after = (routine.offerAfter ?? [])
    .map((w) => program?.workouts.find((x) => x.id === w)?.name)
    .filter((x): x is string => !!x)
    .join(', ')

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
            {expect && (
              <p className="text-caption text-ink-3" data-testid="routine-expect">
                {expect}
              </p>
            )}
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
            {/* The same list as the workout editor: a handle to drag, a swipe (or the item's own
                "Remove from the routine") to remove with Undo, a tap to open the item's controls. */}
            <ListGroupShell footer={p.editorFooter}>
              <div data-testid="stretch-slots">
                <SortableList
                  items={slots}
                  itemName={(s) => text(getStretchItem(s.exerciseId)?.name ?? { he: '', en: '' })}
                  onCommit={(ids) => save(reorderSlots(routine, ids))}
                  className="flex flex-col border-y border-line"
                  itemClassName={rowDivider}
                  renderItem={(s, { handle }) => (
                    <SlotEditor
                      slot={s}
                      handle={handle}
                      onChange={save}
                      onRemove={() => remove(s)}
                      routine={routine}
                      open={openSlot === s.id}
                      onToggle={() => setOpenSlot((o) => (o === s.id ? null : s.id))}
                      onInfo={() => setItemId(s.exerciseId)}
                    />
                  )}
                />
              </div>
            </ListGroupShell>
            <div className="px-4">
              <Button variant="secondary" size="lg" block icon={<PlusIcon />} onClick={() => setPickerOpen(true)}>
                {t.addItem}
              </Button>
            </div>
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
                  return <StretchRow key={s.id} item={item} caption={<DoseText dose={slotDose(s, item)} />} onClick={() => setItemId(s.exerciseId)} />
                })}
              </ListGroup>
            )}
            <StickyAction>
              <Button size="lg" block loading={starting} disabled={slots.length === 0} onClick={() => start(routine.id)} data-testid="stretch-start">
                <Interp text={t.startMin} values={{ n: <Num value={meta.min} /> }} />
              </Button>
            </StickyAction>
            <PlanDays routine={routine} dayNames={dayNames} />
          </>
        )}
      </div>

      <ItemSheet itemId={itemId} onClose={() => setItemId(null)} />
      {startSheet}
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

/** The days the weekly plan holds this routine, as one row into the plan (where days are changed). */
function PlanDays({ routine, dayNames }: { routine: StretchRoutine; dayNames: Record<number, string> }) {
  const t = useStrings(stretchStrings)
  const pt = useStrings(planStrings)
  const locale = useLocale()
  const settings = useSettings()
  const plan = usePlan()
  const order = useMemo(() => displayOrder(weekStartFor(locale, settings.weekStartsOn)), [locale, settings.weekStartsOn])
  if (!plan) return null
  const on = routineWeekdays(plan.week, routine.id)
  const names = order.filter((d) => on.includes(d)).map((d) => dayNames[d])
  return (
    <div data-testid="stretch-days">
      <ListGroup title={t.daysTitle}>
        <ListRow
          icon={<CalendarBlankIcon />}
          label={pt.weekPlan}
          description={names.length ? new Intl.ListFormat(locale, { type: 'conjunction' }).format(names) : pt.notInPlan}
          href={routes.schedule}
        />
      </ListGroup>
    </div>
  )
}

function SlotEditor({
  slot,
  routine,
  handle,
  onChange,
  onRemove,
  open,
  onToggle,
  onInfo,
}: {
  slot: ProgramExercise
  routine: StretchRoutine
  /** The drag handle (SortableList). */
  handle: ReactNode
  onChange: (r: StretchRoutine) => void
  onRemove: () => void
  /** This item's controls are showing. */
  open: boolean
  onToggle: () => void
  /** The item's how-to sheet. */
  onInfo: () => void
}) {
  const t = useStrings(stretchStrings)
  const { text } = useL()
  const item = getStretchItem(slot.exerciseId)
  if (!item) return null
  const policy: SidePolicy = slot.sidePolicy ?? 'both'
  const panelId = `slot-${slot.id}`
  return (
    <div className="flex flex-col" data-slot={slot.exerciseId} data-open={open || undefined}>
      <div className="flex items-stretch">
        <div className="flex items-center ps-1">{handle}</div>
        <SwipeToRemove className="flex-1" label={t.remove} onRemove={onRemove}>
          <button
            type="button"
            onClick={onToggle}
            aria-expanded={open}
            aria-controls={panelId}
            className="flex min-h-14 w-full min-w-0 items-center gap-3 py-2 ps-1 pe-4 text-start outline-offset-[-2px] transition-colors duration-fast active:bg-press"
          >
            <span className="flex min-w-0 flex-1 flex-col">
              <span className="text-body break-words text-ink">{text(item.name)}</span>
              <span className="text-caption text-ink-2">
                <DoseText dose={slotDose(slot, item)} />
              </span>
            </span>
            <CaretDownIcon aria-hidden size={18} className={cn('shrink-0 text-ink-3 transition-transform duration-moderate motion-reduce:transition-none', open && 'rotate-180')} />
          </button>
        </SwipeToRemove>
      </div>
      {open && (
        <div id={panelId} className="flex flex-col gap-3 ps-13 pe-4 pb-4">
          <Button variant="ghost" size="md" icon={<InfoIcon />} className="-ms-3 self-start" onClick={onInfo}>
            {t.itemInfo}
          </Button>
          <div className="flex flex-col gap-2">
            <span className="text-label text-ink-2">{t.holdSec}</span>
            <Stepper
              className="w-full"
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
            <div className="flex flex-col gap-2">
              <span className="text-label text-ink-2">{t.pnfCycles}</span>
              <Stepper
                className="w-full"
                size="md"
                label={t.pnfCycles}
                value={slot.pnfCycles ?? 0}
                min={0}
                max={PNF_LIMIT}
                onValueChange={(v) => onChange(setPnf(routine, slot.id, v))}
              />
            </div>
          )}
          <Button variant="ghost" size="md" icon={<TrashIcon />} className="-ms-3 self-start text-danger" onClick={onRemove}>
            {t.removeItem}
          </Button>
        </div>
      )}
    </div>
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
  const have = new Set(routine.exercises.map((s) => s.exerciseId))
  const items = STRETCH_ITEMS.filter((i) => sleeper || !stretchMeta(i.id)?.optIn)
  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={t.pickItem}>
      <ListGroup>
        {items.map((i) => (
          <StretchRow key={i.id} item={i} caption={have.has(i.id) ? t.already : undefined} onClick={() => onPick(i.id)} />
        ))}
      </ListGroup>
    </Sheet>
  )
}
