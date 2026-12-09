/**
 * The "⋯" menu of the focus screen (a Sheet, like every menu in the app) and the exercise list
 * it opens. Skips and jumps are undoable (the undo chip appears), so none of them asks first;
 * "End workout" opens the classic finish sheet (preview, finish, discard with its own confirm).
 */
import { useL, useStrings } from '@/i18n'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { Sheet } from '@/ui/Sheet'
import {
  ArrowCounterClockwiseIcon,
  ClipboardTextIcon,
  DirIcon,
  FlagIcon,
  SkipForwardIcon,
  StackIcon, PersonSimpleRunIcon } from '@/ui/icons'
import { tpl } from '@/features/workout/tpl'
import type { FocusPlan, FocusState } from '../machine'
import { activityStrings } from '@/features/activities/strings'
import { focusStrings } from '../strings'

export function FocusMenu({
  open,
  onOpenChange,
  canSkip,
  canUndo,
  onSkipSet,
  onSkipExercise,
  onExerciseList,
  onUndo,
  onFullLog,
  onEnd,
  onAddCardio,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  canSkip: boolean
  canUndo: boolean
  onSkipSet: () => void
  onSkipExercise: () => void
  onExerciseList: () => void
  onUndo: () => void
  onFullLog: () => void
  onEnd: () => void
  /** v3 (§10.1 row 9): log a warm-up linked to this workout. */
  onAddCardio?: () => void
}) {
  const a = useStrings(activityStrings)
  const t = useStrings(focusStrings)
  const close = (fn: () => void) => () => {
    onOpenChange(false)
    fn()
  }
  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={t.menuTitle} contentClassName="px-0">
      <div className="flex flex-col gap-4 pb-2">
        <ListGroup>
          <ListRow icon={<SkipForwardIcon />} label={t.skipSet} onClick={close(onSkipSet)} disabled={!canSkip} />
          <ListRow icon={<SkipForwardIcon weight="fill" />} label={t.skipExercise} onClick={close(onSkipExercise)} disabled={!canSkip} />
          <ListRow icon={<StackIcon />} label={t.exerciseList} onClick={close(onExerciseList)} chevron />
          <ListRow icon={<DirIcon icon={ArrowCounterClockwiseIcon} />} label={t.undoLast} onClick={close(onUndo)} disabled={!canUndo} />
        </ListGroup>
        <ListGroup>
          {onAddCardio && <ListRow icon={<PersonSimpleRunIcon />} label={a.pickCardio} onClick={close(onAddCardio)} chevron />}
          <ListRow icon={<ClipboardTextIcon />} label={t.fullLog} description={t.fullLogHint} onClick={close(onFullLog)} chevron />
          <ListRow icon={<FlagIcon />} label={t.endWorkout} onClick={close(onEnd)} />
        </ListGroup>
      </div>
    </Sheet>
  )
}

/** Every exercise with its logged / total sets; picking one moves there (JUMP_TO). */
export function JumpSheet({
  open,
  onOpenChange,
  plan,
  state,
  currentIndex,
  onPick,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  plan: FocusPlan
  state: FocusState
  currentIndex: number
  onPick: (exerciseIndex: number) => void
}) {
  const t = useStrings(focusStrings)
  const L = useL()
  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={t.jumpTitle} contentClassName="px-0">
      <div className="pb-2">
        <ListGroup insetDividers={false}>
          {plan.exercises.map((ex, i) => {
            const total = ex.sets.filter((s) => state.status[s.setId] !== 'skipped').length
            const done = ex.sets.filter((s) => state.status[s.setId] === 'done').length
            const open = ex.sets.some((s) => !state.status[s.setId])
            const current = i === currentIndex && state.cursor.phase !== 'done'
            return (
              <ListRow
                key={ex.sessionExerciseId}
                icon={<Num value={i + 1} className="text-label text-ink-3" />}
                label={L.text(ex.name)}
                description={tpl(t.jumpSets, { count: <Num value={`${done}/${total}`} /> })}
                detail={current ? t.jumpCurrent : !open ? t.jumpDone : undefined}
                onClick={
                  open && !current
                    ? () => {
                        onOpenChange(false)
                        onPick(i)
                      }
                    : undefined
                }
                disabled={!open && !current}
              />
            )
          })}
        </ListGroup>
      </div>
    </Sheet>
  )
}
