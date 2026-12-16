import { useMemo, useState } from 'react'
import type { WarmupEquipment } from '@/core/lifting'
import { parseDecimal, percentText } from '@/core/units'
import { useLocale, useStrings } from '@/i18n'
import { cn } from '@/ui/cn'
import { Num } from '@/ui/Num'
import { NumberPad, NumberPadDisplay } from '@/ui/NumberPad'
import { PageHeader } from '@/ui/PageHeader'
import { SegmentedControl } from '@/ui/SegmentedControl'
import { useUnitLabel, useUnits } from '@/ui/units'
import { PlateChips } from './components/BarDiagram'
import { DockedPad } from './components/DockedPad'
import { usePlateSetup, useToolMemory } from './hooks'
import { warmupPlan, type WarmupStep } from './plates'
import { toolStrings } from './strings'

type Field = 'weight' | 'reps'

/** /tools/warmup — working weight + reps + equipment → warm-up ramp with plates per step. */
export function WarmupTool() {
  const t = useStrings(toolStrings)
  const units = useUnits()
  const unit = useUnitLabel()
  const setup = usePlateSetup()
  const [mem, setMem] = useToolMemory('warmup', units, {
    weight: '',
    reps: '5',
    equipment: 'barbell' as WarmupEquipment,
  })
  const [field, setField] = useState<Field | null>(mem.weight === '' ? 'weight' : null)
  const [editKey, setEditKey] = useState(0)
  const [fieldsEl, setFieldsEl] = useState<HTMLDivElement | null>(null)
  const open = (f: Field | null) => {
    if (f && f !== field) setEditKey((k) => k + 1)
    setField(f)
  }

  const w = parseDecimal(mem.weight)
  const r = parseDecimal(mem.reps)
  const steps = useMemo(
    () => (w && r ? warmupPlan(w, Math.round(r), mem.equipment, setup) : []),
    [w, r, mem.equipment, setup],
  )
  const step = mem.equipment === 'barbell' ? setup.step : units === 'kg' ? 2.5 : 5

  return (
    <>
      <PageHeader title={t.warmup} back="/tools" />
      <div className="flex flex-col px-4">
        <div ref={setFieldsEl} className="grid grid-cols-[3fr_2fr] gap-2">
          <div className="flex min-w-0 flex-col gap-2">
            <span className="text-label text-ink-2">{t.working}</span>
            <NumberPadDisplay label={t.working} value={mem.weight} unit={mem.weight ? unit : undefined} active={field === 'weight'} onClick={() => open('weight')} />
          </div>
          <div className="flex min-w-0 flex-col gap-2">
            <span className="text-label text-ink-2">{t.reps}</span>
            <NumberPadDisplay label={t.workingReps} value={mem.reps} active={field === 'reps'} onClick={() => open('reps')} />
          </div>
        </div>

        <div className="mt-4 flex flex-col gap-2">
          <span className="text-label text-ink-2">{t.equipment}</span>
          <SegmentedControl
            label={t.equipment}
            value={mem.equipment}
            onValueChange={(v) => setMem({ equipment: v })}
            options={[
              { value: 'barbell', label: t.barbell },
              { value: 'other', label: t.other },
            ]}
          />
        </div>

        <section aria-live="polite" className="mt-8">
          {/* Each tool names its result the same way (1RM: "1RM משוער", plates: "לכל צד"). */}
          <h2 className="text-label text-ink-2">{t.warmupSets}</h2>
          {steps.length === 0 ? (
            <p className="mt-2 text-body text-ink-2">{t.typeWorking}</p>
          ) : (
            <>
              {steps.length === 1 && <p className="mt-2 text-body text-ink-2">{t.noWarmup}</p>}
              <ol className="mt-3 border-t border-line">
                {steps.map((s, i) => (
                  <StepRow key={`${s.kind}-${s.load}-${i}`} step={s} index={i} unit={unit} units={units} />
                ))}
              </ol>
              {steps.length > 1 && <p className="mt-3 text-caption text-ink-2">{t.warmupNote}</p>}
            </>
          )}
        </section>
      </div>

      <DockedPad
        open={field != null}
        onClose={() => open(null)}
        field={fieldsEl}
        echo={
          field === 'weight'
            ? { label: t.working, value: mem.weight, unit }
            : { label: t.workingReps, value: mem.reps }
        }
      >
        {field === 'weight' ? (
          <NumberPad
            value={mem.weight}
            onValueChange={(v) => setMem({ weight: v })}
            step={step}
            onNext={() => open('reps')}
            editKey={`w${editKey}`}
            captureKeyboard
          />
        ) : (
          <NumberPad
            value={mem.reps}
            onValueChange={(v) => setMem({ reps: v })}
            allowDecimal={false}
            maxIntegerDigits={2}
            step={1}
            min={1}
            onDone={() => open(null)}
            doneLabel={t.done}
            editKey={`r${editKey}`}
            captureKeyboard
          />
        )}
      </DockedPad>
    </>
  )
}

function StepRow({ step, index, unit, units }: { step: WarmupStep; index: number; unit: string; units: 'kg' | 'lb' }) {
  const t = useStrings(toolStrings)
  const locale = useLocale()
  const working = step.kind === 'working'
  const plates = step.plates?.perSide ?? []
  return (
    <li className={cn('flex min-h-14 items-center gap-3 border-b border-line py-2', working && 'border-b-0')}>
      <span className={cn('w-5 shrink-0 text-caption', working ? 'text-ink' : 'text-ink-3')}>
        {working ? null : <Num value={index + 1} />}
      </span>
      <div className="flex min-w-0 flex-1 flex-col">
        <span className={cn('text-caption', working ? 'text-ink' : 'text-ink-2')}>
          {working ? t.workingSet : step.kind === 'bar' ? t.emptyBar : <Num value={percentText(Math.round(step.pct * 100))} />}
        </span>
        {/* Like Num with a unit, "load × reps" follows the reading direction: "60 ק״ג × 8" reads weight first. */}
        <bdi dir={locale === 'he' ? 'rtl' : 'ltr'} className="num self-start whitespace-nowrap text-body">
          <Num value={step.load} unit={unit} className="font-semibold text-ink" />
          <span className="mx-[0.3em] text-ink-3">×</span>
          <Num value={step.reps} className="text-ink-2" />
        </bdi>
      </div>
      {step.plates && (
        <div className="flex max-w-[55%] flex-col items-end gap-1">
          {plates.length ? (
            <PlateChips plates={plates} units={units} className="justify-end" />
          ) : (
            <span className="text-caption text-ink-3">{t.noPlates}</span>
          )}
        </div>
      )}
    </li>
  )
}
