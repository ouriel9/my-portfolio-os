import { useState } from 'react'
import { E1RM_CHART_MAX_REPS, estimate1RM, rpeToRir } from '@/core/lifting'
import { parseDecimal, percentText } from '@/core/units'
import { useStrings } from '@/i18n'
import { cn } from '@/ui/cn'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { NumberPad, NumberPadDisplay } from '@/ui/NumberPad'
import { PageHeader } from '@/ui/PageHeader'
import { SegmentedControl } from '@/ui/SegmentedControl'
import { Sheet } from '@/ui/Sheet'
import { useUnitLabel, useUnits } from '@/ui/units'
import { fill } from '@/features/settings/rich'
import { DockedPad } from './components/DockedPad'
import { useToolMemory } from './hooks'
import { percentTable, repsTable } from './plates'
import { toolStrings } from './strings'

const RPES = [7, 7.5, 8, 8.5, 9, 9.5, 10]
type Field = 'weight' | 'reps'

/** /tools/e1rm — weight × reps (+ RPE) → estimated 1RM, % table and reps table. */
export function E1rmTool() {
  const t = useStrings(toolStrings)
  const units = useUnits()
  const unit = useUnitLabel()
  const step = units === 'kg' ? 2.5 : 5
  const [mem, setMem] = useToolMemory('e1rm', units, {
    weight: '',
    reps: '',
    rpe: null as number | null,
    table: 'pct' as 'pct' | 'reps',
  })
  const [field, setField] = useState<Field | null>(mem.weight === '' ? 'weight' : null)
  const [editKey, setEditKey] = useState(0)
  const [fieldsEl, setFieldsEl] = useState<HTMLDivElement | null>(null)
  const [rpeOpen, setRpeOpen] = useState(false)

  const open = (f: Field | null) => {
    if (f && f !== field) setEditKey((k) => k + 1)
    setField(f)
  }

  const w = parseDecimal(mem.weight)
  const r = parseDecimal(mem.reps)
  const tooMany = r != null && r > E1RM_CHART_MAX_REPS
  const e1rm = w && r && !tooMany ? estimate1RM(w, r, rpeToRir(mem.rpe)) : null

  return (
    <>
      <PageHeader title={t.e1rm} back="/tools" />
      <div className="flex flex-col px-4">
        <div ref={setFieldsEl} className="grid grid-cols-[3fr_2fr] gap-2">
          <Field label={t.weight}>
            <NumberPadDisplay label={t.weight} value={mem.weight} unit={mem.weight ? unit : undefined} active={field === 'weight'} onClick={() => open('weight')} />
          </Field>
          <Field label={t.reps}>
            <NumberPadDisplay
              label={t.reps}
              value={mem.reps}
              active={field === 'reps'}
              invalid={tooMany}
              onClick={() => open('reps')}
            />
          </Field>
        </div>
      </div>

      <ListGroup className="mt-4">
        <ListRow
          size="md"
          label={t.rpe}
          detail={mem.rpe == null ? t.rpeNone : <Num value={mem.rpe} />}
          chevron
          onClick={() => {
            open(null)
            setRpeOpen(true)
          }}
        />
      </ListGroup>

      <div className="flex flex-col px-4">
        <section aria-live="polite" className="mt-8">
          <h2 className="text-label text-ink-2">{t.estimate}</h2>
          {tooMany ? (
            <p className="mt-2 text-body text-danger">{t.tooManyReps}</p>
          ) : e1rm ? (
            <>
              <Num value={e1rm} maxDecimals={1} unit={unit} size="num-lg" condensed className="mt-1 block font-bold text-ink whitespace-normal! [overflow-wrap:anywhere]" />
              <p className="mt-3 text-caption text-ink-2">{t.formula}</p>
            </>
          ) : (
            <p className="mt-2 text-body text-ink-2">{t.typeSet}</p>
          )}
        </section>

        {e1rm != null && (
          <section className="mt-8">
            <SegmentedControl
              label={t.tables}
              value={mem.table}
              onValueChange={(v) => setMem({ table: v })}
              options={[
                { value: 'pct', label: t.byPercent },
                { value: 'reps', label: t.byReps },
              ]}
            />
            {mem.table === 'pct' ? (
              <LoadTable
                head={[t.pctCol, t.loadCol, t.repsCol]}
                rows={percentTable(e1rm, step).map((row) => ({
                  key: row.pct,
                  cells: [
                    <Num value={percentText(row.pct)} />,
                    <Num value={row.load} unit={unit} />,
                    row.reps == null ? <Num value={null} /> : <Num value={t.repsAbout(String(row.reps))} />,
                  ],
                }))}
              />
            ) : (
              <LoadTable
                head={[t.repsCol, t.loadCol]}
                current={r != null ? Math.round(r) : undefined}
                rows={repsTable(e1rm, step).map((row) => ({
                  key: row.reps,
                  cells: [<Num value={row.reps} />, <Num value={row.load} unit={unit} />],
                }))}
              />
            )}
            <p className="mt-2 text-caption text-ink-2">
              {fill(t.roundedTo, { step: <Num value={step} unit={unit} /> })}
            </p>
          </section>
        )}
      </div>

      <DockedPad
        open={field != null}
        onClose={() => open(null)}
        field={fieldsEl}
        echo={
          field === 'weight'
            ? { label: t.weight, value: mem.weight, unit }
            : { label: t.reps, value: mem.reps }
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
            onDone={() => open(null)}
            doneLabel={t.done}
            editKey={`r${editKey}`}
            captureKeyboard
          />
        )}
      </DockedPad>

      <Sheet open={rpeOpen} onOpenChange={setRpeOpen} title={t.rpeTitle} description={t.rpeHelp}>
        <ListGroup insetDividers={false}>
          <ListRow
            size="md"
            label={t.rpeNone}
            selected={mem.rpe == null}
            onClick={() => {
              setMem({ rpe: null })
              setRpeOpen(false)
            }}
          />
          {RPES.map((rpe) => (
            <ListRow
              key={rpe}
              size="md"
              label={<Num value={rpe} />}
              detail={t.rir(rpeToRir(rpe))}
              selected={mem.rpe === rpe}
              onClick={() => {
                setMem({ rpe })
                setRpeOpen(false)
              }}
            />
          ))}
        </ListGroup>
      </Sheet>
    </>
  )
}

function Field({ label, children }: { label: string; children: React.ReactNode }) {
  return (
    <div className="flex min-w-0 flex-col gap-2">
      <span className="text-label text-ink-2">{label}</span>
      {children}
    </div>
  )
}

function LoadTable({
  head,
  rows,
  current,
}: {
  head: string[]
  rows: Array<{ key: number; cells: React.ReactNode[] }>
  current?: number
}) {
  return (
    <table className="mt-4 w-full border-collapse text-body">
      <thead>
        <tr className="border-b border-line text-caption text-ink-2">
          {head.map((h, i) => (
            <th key={h} scope="col" className={cn('h-8 pb-1 align-bottom font-medium', i === 0 ? 'text-start' : 'text-end')}>
              {h}
            </th>
          ))}
        </tr>
      </thead>
      <tbody>
        {rows.map((row) => {
          const here = row.key === current
          return (
            <tr key={row.key} aria-current={here || undefined} className={cn('border-b border-line', here && 'bg-tonal')}>
              {row.cells.map((c, i) => (
                <td
                  key={i}
                  className={cn(
                    'h-11',
                    i === 0 ? 'ps-2 text-start text-ink-2' : 'text-end',
                    i === 1 && 'font-semibold text-ink',
                    i === row.cells.length - 1 && 'pe-2',
                    i === 2 && 'text-ink-2',
                  )}
                >
                  {c}
                </td>
              ))}
            </tr>
          )
        })}
      </tbody>
    </table>
  )
}
