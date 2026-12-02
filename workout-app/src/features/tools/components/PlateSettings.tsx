/**
 * Bar + available plates editor. Lives with the tools (they own the plate logic)
 * and is embedded twice: in Settings (a ListGroup) and in a Sheet from the plate
 * calculator, so the plate set can be fixed without leaving the tool.
 * Settings store kg; this edits in the display unit (45 lb bar in lb mode).
 */
import { useState } from 'react'
import { setSettings } from '@/app/settings'
import { formatNumber, parseDecimal } from '@/core/units'
import { useStrings } from '@/i18n'
import { select } from '@/native/haptics'
import { Button } from '@/ui/Button'
import { cn } from '@/ui/cn'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { NumberPad, NumberPadDisplay } from '@/ui/NumberPad'
import { Sheet } from '@/ui/Sheet'
import { useUnitLabel } from '@/ui/units'
import { usePlateSetup } from '../hooks'
import { barChoices, plateChoices, plateLook, setupToKg, type PlateSetup } from '../plates'
import { plateSettingsStrings } from '../strings'

function save(setup: PlateSetup, patch: { bar?: number; plates?: number[] }) {
  return setSettings(setupToKg(setup.units, patch.bar ?? setup.bar, patch.plates ?? setup.plates))
}

/** ListGroup: bar weight row (opens the bar picker) + plate toggle chips. */
export function BarAndPlatesGroup({ title, className }: { title?: string; className?: string }) {
  const t = useStrings(plateSettingsStrings)
  const setup = usePlateSetup()
  const unit = useUnitLabel()
  const [barOpen, setBarOpen] = useState(false)
  return (
    <>
      <ListGroup title={title} footer={t.footer} className={className}>
        <ListRow label={t.bar} detail={<Num value={setup.bar} unit={unit} />} chevron onClick={() => setBarOpen(true)} />
        <li className="px-4 pb-4 pt-3">
          <PlateChipsEditor setup={setup} />
        </li>
      </ListGroup>
      <BarPickerSheet open={barOpen} onOpenChange={setBarOpen} setup={setup} />
    </>
  )
}

function PlateChipsEditor({ setup }: { setup: PlateSetup }) {
  const t = useStrings(plateSettingsStrings)
  const unit = useUnitLabel()
  const choices = plateChoices(setup.units)
  const extra = setup.plates.filter((p) => !choices.standard.includes(p) && !choices.fractional.includes(p))
  const on = new Set(setup.plates)
  const toggle = (p: number) => {
    const next = on.has(p) ? setup.plates.filter((x) => x !== p) : [...setup.plates, p]
    if (!next.length) return // keep at least one plate size
    void save(setup, { plates: next })
  }
  const chip = (p: number) => (
    <PlateToggle key={p} weight={p} on={on.has(p)} setup={setup} onToggle={() => toggle(p)} only={on.has(p) && on.size === 1} />
  )
  // Four chips a row; at large text they reflow to fewer (never narrower than 4rem).
  return (
    <div className="flex flex-col gap-3">
      <span className="text-body text-ink">
        {t.plates} <span className="text-caption text-ink-2">({unit})</span>
      </span>
      <div role="group" aria-label={t.plates} className="grid grid-cols-[repeat(auto-fill,minmax(max(4rem,calc((100%_-_1.5rem)/4)),1fr))] gap-2">
        {[...choices.standard, ...extra].map(chip)}
      </div>
      <span className="text-caption text-ink-2">{t.fractional}</span>
      <div role="group" aria-label={t.fractional} className="grid grid-cols-[repeat(auto-fill,minmax(max(4rem,calc((100%_-_1.5rem)/4)),1fr))] gap-2">
        {choices.fractional.map(chip)}
      </div>
    </div>
  )
}

function PlateToggle({
  weight,
  on,
  only,
  setup,
  onToggle,
}: {
  weight: number
  on: boolean
  only: boolean
  setup: PlateSetup
  onToggle: () => void
}) {
  const look = plateLook(weight, setup.units)
  return (
    <button
      type="button"
      aria-pressed={on}
      aria-disabled={only || undefined}
      onClick={() => {
        if (only) return
        select()
        onToggle()
      }}
      className={cn(
        'press flex h-11 min-w-0 items-center justify-center gap-2 rounded-md border px-2 text-label',
        on ? 'border-transparent bg-tonal text-ink' : 'border-control text-ink-3',
      )}
    >
      <span
        aria-hidden
        className={cn('h-4 w-2 shrink-0 rounded-sm', !on && 'opacity-0')}
        style={{ backgroundColor: look.color, boxShadow: look.outline ? 'inset 0 0 0 1px var(--color-control)' : undefined }}
      />
      <Num value={weight} />
    </button>
  )
}

/** Bar weight picker: common bars for the unit, or any other weight on the pad. */
export function BarPickerSheet({
  open,
  onOpenChange,
  setup,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  setup: PlateSetup
}) {
  const t = useStrings(plateSettingsStrings)
  const unit = useUnitLabel()
  const choices = barChoices(setup.units)
  const isCustom = !choices.includes(setup.bar)
  const [custom, setCustom] = useState<string | null>(null)
  const [error, setError] = useState(false)

  const close = (next: boolean) => {
    onOpenChange(next)
    if (!next) {
      setCustom(null)
      setError(false)
    }
  }
  const pick = (bar: number) => {
    void save(setup, { bar })
    close(false)
  }
  const saveCustom = () => {
    const v = parseDecimal(custom ?? '')
    if (v == null || v < 0 || v > 100 || Math.abs(v * 4 - Math.round(v * 4)) > 0.02) {
      setError(true)
      return
    }
    pick(v)
  }

  return (
    <Sheet
      open={open}
      onOpenChange={close}
      title={t.barTitle}
      description={t.barHelp}
      footer={
        custom != null ? (
          <Button size="lg" block onClick={saveCustom}>
            {t.saveBar}
          </Button>
        ) : undefined
      }
    >
      {custom == null ? (
        <ListGroup insetDividers={false} className="-mx-4">
          {choices.map((b) => (
            <ListRow key={b} label={<Num value={b} unit={unit} />} selected={setup.bar === b} onClick={() => pick(b)} />
          ))}
          <ListRow
            label={t.otherBar}
            detail={isCustom ? <Num value={setup.bar} unit={unit} /> : undefined}
            selected={isCustom}
            onClick={() => setCustom(isCustom ? formatNumber(setup.bar) : '')}
          />
        </ListGroup>
      ) : (
        <div className="flex flex-col gap-3 pt-1">
          <NumberPadDisplay
            label={t.barTitle}
            value={custom}
            unit={unit}
            active
            invalid={error}
            error={t.barInvalid}
          />
          <NumberPad
            value={custom}
            onValueChange={(v) => {
              setError(false)
              setCustom(v)
            }}
            step={setup.units === 'kg' ? 0.5 : 1}
            maxIntegerDigits={3}
            captureKeyboard
          />
        </div>
      )}
    </Sheet>
  )
}
