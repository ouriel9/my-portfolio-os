/**
 * The "⋯ עוד" menu of the focus screen (V3-WORKOUT-UX §3.2), in this order: Replace exercise · Later
 * ("moves to the end of the workout", hidden on the last exercise) · Skip set · Skip exercise ·
 * Exercise list · End workout (red). Replace, Later, the skips and the jumps are all undoable, so
 * none of them asks first, and a mis-tap between neighbours costs one undo. The full log and the
 * linked cardio stay one row away, above End.
 */
import { useMemo } from 'react'
import { useL, useStrings } from '@/i18n'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { Sheet } from '@/ui/Sheet'
import {
  ArrowCounterClockwiseIcon,
  ClipboardTextIcon,
  DirIcon,
  FlagIcon,
  MagnifyingGlassIcon,
  RepeatIcon,
  SkipForwardIcon,
  StackIcon,
  SwapIcon,
  PersonSimpleRunIcon,
} from '@/ui/icons'
import { tpl } from '@/features/workout/tpl'
import type { ExerciseDef } from '@/core/types'
import type { FocusPlan, FocusState } from '../machine'
import { activityStrings } from '@/features/activities/strings'
import { focusStrings } from '../strings'

export function FocusMenu({
  open,
  onOpenChange,
  canSkip,
  canLater,
  onReplace,
  onLater,
  onSkipSet,
  onSkipExercise,
  onExerciseList,
  onFullLog,
  onEnd,
  onAddCardio,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  canSkip: boolean
  /** Later is hidden on the last exercise (nothing to move behind). */
  canLater: boolean
  onReplace: () => void
  onLater: () => void
  onSkipSet: () => void
  onSkipExercise: () => void
  onExerciseList: () => void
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
      <div data-focus-menu="" className="flex flex-col gap-4 pb-2">
        <ListGroup>
          <ListRow icon={<SwapIcon />} label={t.menuReplace} onClick={close(onReplace)} disabled={!canSkip} chevron />
          {canLater && <ListRow icon={<RepeatIcon />} label={t.menuLater} description={t.menuLaterSub} onClick={close(onLater)} disabled={!canSkip} />}
          <ListRow icon={<SkipForwardIcon />} label={t.menuSkipSet} onClick={close(onSkipSet)} disabled={!canSkip} />
          <ListRow icon={<SkipForwardIcon weight="fill" />} label={t.menuSkipExercise} onClick={close(onSkipExercise)} disabled={!canSkip} />
          <ListRow icon={<StackIcon />} label={t.menuList} onClick={close(onExerciseList)} chevron />
        </ListGroup>
        <ListGroup>
          {onAddCardio && <ListRow icon={<PersonSimpleRunIcon />} label={a.pickCardio} onClick={close(onAddCardio)} chevron />}
          <ListRow icon={<ClipboardTextIcon />} label={t.fullLog} description={t.fullLogHint} onClick={close(onFullLog)} chevron />
          <ListRow icon={<FlagIcon />} label={t.menuEnd} onClick={close(onEnd)} destructive />
        </ListGroup>
      </div>
    </Sheet>
  )
}

/**
 * Replace exercise (§3.8): "חזרה ל{original}" pinned at the top when the slot was replaced earlier in
 * this session; then the exercises not already in this workout, the same primary muscle first, then
 * the same equipment (the curated alternatives lead each group); "search all" opens the full picker.
 */
export function ReplaceSheet({
  open,
  onOpenChange,
  current,
  original,
  all,
  excludeIds,
  onPick,
  onSearch,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  current: ExerciseDef
  /** The exercise the slot held before an earlier replace (the pinned "Back to …"). */
  original: ExerciseDef | null
  all: readonly ExerciseDef[]
  /** Already in this workout (or done today). */
  excludeIds: ReadonlySet<string>
  onPick: (exerciseId: string) => void
  onSearch: () => void
}) {
  const t = useStrings(focusStrings)
  const L = useL()
  const ranked = useMemo(() => rankReplacements(current, all, excludeIds).slice(0, 12), [current, all, excludeIds])
  const pick = (id: string) => () => {
    onOpenChange(false)
    onPick(id)
  }
  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={t.replaceTitleV3} description={L.text(current.name)} contentClassName="px-0" fullHeight>
      <div data-replace-sheet="" className="flex flex-col gap-4 pb-2">
        {original && (
          <ListGroup>
            <ListRow icon={<DirIcon icon={ArrowCounterClockwiseIcon} />} label={t.replaceBack.replace('{name}', L.text(original.name))} onClick={pick(original.id)} />
          </ListGroup>
        )}
        {ranked.length ? (
          <ListGroup>
            {ranked.map((ex) => (
              <ListRow key={ex.id} label={L.text(ex.name)} onClick={pick(ex.id)} />
            ))}
          </ListGroup>
        ) : (
          <p className="px-4 text-body text-ink-2">{t.replaceEmpty}</p>
        )}
        <ListGroup>
          <ListRow
            icon={<MagnifyingGlassIcon />}
            label={t.swap}
            onClick={() => {
              onOpenChange(false)
              onSearch()
            }}
            chevron
          />
        </ListGroup>
      </div>
    </Sheet>
  )
}

/** Candidates for replacing `current`: same primary muscle first, then the same equipment; alternatives lead. */
export function rankReplacements(current: Pick<ExerciseDef, 'id' | 'primary' | 'equipment' | 'alternatives' | 'logType'>, all: readonly ExerciseDef[], exclude: ReadonlySet<string>): ExerciseDef[] {
  const prim = new Set(current.primary)
  const alt = new Set(current.alternatives ?? [])
  const scored: { ex: ExerciseDef; score: number }[] = []
  for (const ex of all) {
    if (ex.id === current.id || exclude.has(ex.id) || ex.archived) continue
    const sharesFirst = ex.primary[0] != null && ex.primary[0] === current.primary[0]
    const shares = ex.primary.some((m) => prim.has(m))
    if (!shares && !alt.has(ex.id)) continue
    let score = 0
    if (alt.has(ex.id)) score += 4
    if (sharesFirst) score += 2
    else if (shares) score += 1
    if (ex.equipment === current.equipment) score += 1
    if (ex.logType === current.logType) score += 0.5
    scored.push({ ex, score })
  }
  return scored.sort((a, b) => b.score - a.score).map((x) => x.ex)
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
