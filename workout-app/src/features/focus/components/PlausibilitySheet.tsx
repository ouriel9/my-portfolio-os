/**
 * The plausibility check (V3-WORKOUT-UX §3.7): a value that looks like a slip ("725 ק״ג") is not
 * committed until a choice is made. The suggestion is the primary button (64 px); keeping the value
 * is the secondary (56 px); "עריכה" goes back to the keypad. No record is evaluated before the choice.
 */
import { useStrings } from '@/i18n'
import { tpl } from '@/features/workout/tpl'
import { Button } from '@/ui/Button'
import { Num } from '@/ui/Num'
import { Sheet } from '@/ui/Sheet'
import { useUnitLabel, useUnits } from '@/ui/units'
import { formatWeight } from '@/core/units'
import { focusStrings } from '../strings'

export type PlausibilityAsk =
  | { kind: 'weight'; value: number; suggest: number | null; ref: number | null; refKind: 'last' | 'planned' }
  | { kind: 'reps'; value: number; suggest: number; target: string }

export function PlausibilitySheet({
  ask,
  onOpenChange,
  onChoose,
  onEdit,
}: {
  ask: PlausibilityAsk | null
  onOpenChange: (open: boolean) => void
  /** The value chosen (the suggestion or the typed one). */
  onChoose: (value: number) => void
  onEdit: () => void
}) {
  const t = useStrings(focusStrings)
  const units = useUnits()
  const unit = useUnitLabel()
  const kg = (v: number) => <Num value={formatWeight(v, units)} unit={unit} />
  const a = ask
  const title = !a ? '' : a.kind === 'weight' ? tpl(t.plausWeight, { value: kg(a.value) }) : t.plausReps(a.value)
  const sub = !a
    ? null
    : a.kind === 'weight'
      ? a.ref != null
        ? tpl(a.refKind === 'planned' ? t.plausPlanned : t.plausLast, { value: kg(a.ref) })
        : null
      : tpl(t.plausRepsTarget, { value: <Num value={a.target} /> })
  const suggest = a ? (a.kind === 'weight' ? (a.suggest ?? a.ref) : a.suggest) : null
  const pick = (v: number) => {
    onChoose(v)
    onOpenChange(false)
  }
  return (
    <Sheet open={a != null} onOpenChange={onOpenChange} title={<span className="text-[28px] leading-tight font-bold">{title}</span>} showClose={false}>
      {a && (
        <div data-plausibility={a.kind} className="flex flex-col gap-3 pb-2">
          {sub && <p className="text-[18px] leading-snug text-ink-2">{sub}</p>}
          {suggest != null && (
            <button
              type="button"
              data-plaus-suggest=""
              onClick={() => pick(suggest)}
              className="press flex h-16 w-full items-center justify-center rounded-lg border-2 border-ink bg-raised text-[24px] font-bold text-ink active:bg-press light:bg-surface"
            >
              {a.kind === 'weight' ? kg(suggest) : <Num value={suggest} />}
            </button>
          )}
          <Button variant="secondary" size="lg" block onClick={() => pick(a.value)} data-plaus-keep="">
            {a.kind === 'weight' ? tpl(t.plausKeep, { value: kg(a.value) }) : t.plausRepsKeep(a.value)}
          </Button>
          <Button
            variant="ghost"
            size="lg"
            block
            onClick={() => {
              onOpenChange(false)
              onEdit()
            }}
          >
            {t.plausEdit}
          </Button>
        </div>
      )}
    </Sheet>
  )
}
