/**
 * v3 Settings › Training: the anatomy rows (V3-SPEC §10.3 row 31). Rows only: the integrator places
 * `<AnatomySettings />` inside the Training ListGroup (docs/v3-requests/ana.md).
 *
 * - **Count volume from the work map** (`volumeFromWorkMap`, off, §17 decision 27). Turning it on
 *   never moves a number by itself: the switch opens the change sheet first, and only its
 *   "Turn on" button sets the flag (§8.4: the sheet shows the list "before any number moves").
 *   Turning it off applies at once. "What changes" opens the same sheet at any time.
 * - **Show reasoning-only splits** (`showReasoningSplits`, off, §17 decision 26): the work map and
 *   the muscle list draw splits whose evidence is reasoning only, hatched.
 *
 * The change list is `ALL_CHANGES` (data/anatomy/derived.ts, pinned by its contract test), grouped by
 * exercise in the order it first appears.
 */
import { useMemo, useState } from 'react'
import { setSettings, useSettings } from '@/app/settings'
import type { MuscleId } from '@/core/types'
import { getBuiltinExercise } from '@/data/library'
import { ALL_CHANGES, type ExplainedChange, type ListRole } from '@/data/anatomy/derived'
import { useL, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { Button } from '@/ui/Button'
import { ArrowRightIcon, ClipboardTextIcon, DirIcon, EyeIcon, StackIcon } from '@/ui/icons'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { Sheet } from '@/ui/Sheet'
import { anatomyStrings } from '../anatomyStrings'

/** Digit runs inside a sentence go through <Num> (tabular, bidi-isolated). */
function withNums(sentence: string) {
  return sentence.split(/(\d+)/).map((part, i) => (/^\d+$/.test(part) ? <Num key={i} value={Number(part)} /> : part))
}

interface ExerciseChanges {
  exerciseId: string
  changes: ExplainedChange[]
}

/** `ALL_CHANGES` grouped by exercise, in first-appearance order. */
function changesByExercise(list: readonly ExplainedChange[] = ALL_CHANGES): ExerciseChanges[] {
  const out = new Map<string, ExplainedChange[]>()
  for (const c of list) {
    const l = out.get(c.exerciseId)
    if (l) l.push(c)
    else out.set(c.exerciseId, [c])
  }
  return [...out].map(([exerciseId, changes]) => ({ exerciseId, changes }))
}

export function AnatomySettings() {
  const t = useStrings(anatomyStrings)
  const s = useSettings()
  const [open, setOpen] = useState(false)
  const groups = useMemo(() => changesByExercise(), [])

  const onVolume = (on: boolean) => {
    if (on) setOpen(true)
    else void setSettings({ volumeFromWorkMap: false })
  }

  return (
    <>
      <ListRow
        icon={<StackIcon />}
        label={t.volume}
        description={t.volumeHelp}
        switch={{ checked: s.volumeFromWorkMap, onCheckedChange: onVolume }}
      />
      <ListRow
        icon={<ClipboardTextIcon />}
        label={t.changes}
        description={withNums(t.changesCount(String(ALL_CHANGES.length), String(groups.length)))}
        chevron
        onClick={() => setOpen(true)}
      />
      <ListRow
        icon={<EyeIcon />}
        label={t.splits}
        description={t.splitsHelp}
        switch={{ checked: s.showReasoningSplits, onCheckedChange: (v) => void setSettings({ showReasoningSplits: v }) }}
      />
      <ChangeSheet
        open={open}
        onOpenChange={setOpen}
        groups={groups}
        on={s.volumeFromWorkMap}
        onSet={(v) => {
          setOpen(false)
          void setSettings({ volumeFromWorkMap: v })
        }}
      />
    </>
  )
}

function ChangeSheet({
  open,
  onOpenChange,
  groups,
  on,
  onSet,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  groups: ExerciseChanges[]
  on: boolean
  onSet: (on: boolean) => void
}) {
  const t = useStrings(anatomyStrings)
  const c = useStrings(common)
  const { text } = useL()
  const role = (r: ListRole) => (r === 'primary' ? t.roles.primary : r === 'secondary' ? t.roles.secondary : t.roles.none)
  const muscle = (m: MuscleId) => c.muscles[m] ?? m

  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      title={t.sheetTitle}
      description={on ? `${t.isOn} ${t.sheetHelp}` : t.sheetHelp}
      fullHeight
      footer={
        on ? (
          <Button size="lg" variant="secondary" block onClick={() => onSet(false)} data-testid="anatomy-volume-off">
            {t.turnOff}
          </Button>
        ) : (
          <Button size="lg" block onClick={() => onSet(true)} data-testid="anatomy-volume-on">
            {t.turnOn}
          </Button>
        )
      }
    >
      <p className="pb-1 text-caption text-ink-3" data-testid="anatomy-changes">
        {withNums(t.changesCount(String(groups.reduce((n, g) => n + g.changes.length, 0)), String(groups.length)))}
      </p>
      {groups.map((g) => (
        <ListGroup
          key={g.exerciseId}
          title={text(getBuiltinExercise(g.exerciseId)?.name) || g.exerciseId}
          insetDividers={false}
          className="mt-2"
        >
          {g.changes.map((ch) => (
            <ListRow
              key={ch.muscle}
              label={muscle(ch.muscle)}
              description={
                <>
                  <span className="flex flex-wrap items-center gap-x-1.5 text-ink-2" aria-hidden>
                    <span>{role(ch.from)}</span>
                    <DirIcon icon={ArrowRightIcon} size={16} className="shrink-0" />
                    <span className="font-semibold text-ink">{role(ch.to)}</span>
                  </span>
                  <span className="sr-only">{t.roleChange(role(ch.from), role(ch.to))}. </span>
                  <span className="mt-0.5 block text-ink-3">{text(ch.reason)}</span>
                </>
              }
            />
          ))}
        </ListGroup>
      ))}
    </Sheet>
  )
}
