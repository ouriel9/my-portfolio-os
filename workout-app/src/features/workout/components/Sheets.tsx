/**
 * Page-level sheets of the workout screen (one instance each, driven by state):
 * exercise ⋯ menu, rest time, note + machine setup, set type / RPE, technique.
 */
import { useState, type ReactNode } from 'react'
import { saveExercisePrefs } from '@/core/repo'
import type { ExercisePrefs, SetKind, Units } from '@/core/types'
import { stepFor } from '@/core/units'
import { useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { success } from '@/native/haptics'
import { ExerciseTechnique } from '@/features/exercises/components/ExerciseTechnique'
import { Button } from '@/ui/Button'
import { cn } from '@/ui/cn'
import { formatClock } from '@/ui/Duration'
import {
  ArrowDownIcon,
  ArrowUpIcon,
  BookOpenTextIcon,
  FlagIcon,
  LinkIcon,
  NotePencilIcon,
  PlusIcon,
  SwapIcon,
  TimerIcon,
  TrashIcon,
  XIcon,
} from '@/ui/icons'
import { IconButton } from '@/ui/IconButton'
import { ListGroup, ListRow } from '@/ui/List'
import { Num } from '@/ui/Num'
import { SegmentedControl } from '@/ui/SegmentedControl'
import { Sheet } from '@/ui/Sheet'
import { Stepper } from '@/ui/Stepper'
import { workoutStrings } from '../strings'

/* ───────────────────────── Exercise ⋯ menu ───────────────────────── */

export type MenuAction = 'replace' | 'technique' | 'setup' | 'rest' | 'warmups' | 'superset' | 'ungroup' | 'up' | 'down' | 'remove'

export function ExerciseMenuSheet({
  open,
  onOpenChange,
  name,
  canUp,
  canDown,
  inSuperset,
  canWarmup,
  onAction,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  name: string
  canUp: boolean
  canDown: boolean
  inSuperset: boolean
  canWarmup: boolean
  onAction: (a: MenuAction) => void
}) {
  const t = useStrings(workoutStrings)
  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={name} contentClassName="px-0">
      <ListGroup>
        <ListRow icon={<SwapIcon />} label={t.menuReplace} onClick={() => onAction('replace')} />
        <ListRow icon={<BookOpenTextIcon />} label={t.menuTechnique} onClick={() => onAction('technique')} />
        <ListRow icon={<NotePencilIcon />} label={t.menuNoteSetup} onClick={() => onAction('setup')} />
        <ListRow icon={<TimerIcon />} label={t.menuRest} onClick={() => onAction('rest')} />
        {canWarmup && <ListRow icon={<FlagIcon />} label={t.menuWarmups} onClick={() => onAction('warmups')} />}
        {inSuperset ? (
          <ListRow icon={<LinkIcon />} label={t.menuUngroup} onClick={() => onAction('ungroup')} />
        ) : (
          canDown && <ListRow icon={<LinkIcon />} label={t.menuSupersetNext} onClick={() => onAction('superset')} />
        )}
        <ListRow icon={<ArrowUpIcon />} label={t.menuMoveUp} disabled={!canUp} onClick={() => onAction('up')} />
        <ListRow icon={<ArrowDownIcon />} label={t.menuMoveDown} disabled={!canDown} onClick={() => onAction('down')} />
      </ListGroup>
      <div className="h-4" />
      <ListGroup>
        <ListRow icon={<TrashIcon />} label={t.menuRemove} destructive onClick={() => onAction('remove')} />
      </ListGroup>
    </Sheet>
  )
}

/* ───────────────────────── Rest time ───────────────────────── */

const REST_PRESETS = [60, 90, 120, 150, 180] as const

export function RestSheet({
  open,
  onOpenChange,
  name,
  value,
  onChange,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  name: string
  value: number
  onChange: (sec: number) => void
}) {
  const t = useStrings(workoutStrings)
  const preset = REST_PRESETS.find((p) => p === value)
  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      title={t.restTitle}
      description={name}
      footer={
        <Button size="lg" block onClick={() => onOpenChange(false)}>
          {t.restDone}
        </Button>
      }
    >
      <Stepper
        label={t.restLabel}
        value={value}
        onValueChange={(v) => onChange(Math.max(0, Math.min(600, v)))}
        step={15}
        min={0}
        max={600}
        format={(v) => (v > 0 ? formatClock(v) : t.restOff)}
      />
      <SegmentedControl
        className="mt-4"
        label={t.restTitle}
        value={preset != null ? String(preset) : ''}
        onValueChange={(v) => onChange(Number(v))}
        options={REST_PRESETS.map((p) => ({ value: String(p), label: <Num value={formatClock(p)} /> }))}
      />
      <p className="mt-4 text-caption text-ink-2">{t.restHint}</p>
    </Sheet>
  )
}

/* ───────────────────────── Note + machine setup ───────────────────────── */

const KG_STEPS = [1, 1.25, 2, 2.5, 5]
const LB_STEPS = [1, 2.5, 5] // stored kg increments that map to 2.5 / 5 / 10 lb

const inputClass =
  'h-11 w-full min-w-0 rounded-md border border-control bg-surface px-3 text-body text-ink outline-offset-2 placeholder:text-ink-3'

export function SetupSheet({
  open,
  onOpenChange,
  exerciseId,
  name,
  prefs,
  defaultIncrementKg,
  units,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  exerciseId: string
  name: string
  prefs: ExercisePrefs | undefined
  defaultIncrementKg: number
  units: Units
}) {
  // Fresh form each time it opens.
  const [session, setSession] = useState(0)
  const [wasOpen, setWasOpen] = useState(open)
  if (open !== wasOpen) {
    setWasOpen(open)
    if (open) setSession((s) => s + 1)
  }
  return (
    <SetupForm
      key={`${exerciseId}:${session}`}
      open={open}
      onOpenChange={onOpenChange}
      exerciseId={exerciseId}
      name={name}
      prefs={prefs}
      defaultIncrementKg={defaultIncrementKg}
      units={units}
    />
  )
}

function SetupForm({
  open,
  onOpenChange,
  exerciseId,
  name,
  prefs,
  defaultIncrementKg,
  units,
}: Parameters<typeof SetupSheet>[0]) {
  const t = useStrings(workoutStrings)
  const c = useStrings(common)
  const [note, setNote] = useState(prefs?.note ?? '')
  const [rows, setRows] = useState<Array<{ label: string; value: string }>>(prefs?.setup?.length ? prefs.setup : [])
  const [inc, setInc] = useState<number>(prefs?.incrementKg ?? defaultIncrementKg)
  const presets = Object.values(t.setupPresets).filter((p) => !rows.some((r) => r.label === p))
  const steps = units === 'kg' ? KG_STEPS : LB_STEPS
  const incOptions = steps.includes(inc) ? steps : [...steps, inc].sort((a, b) => a - b)

  const save = async () => {
    await saveExercisePrefs(exerciseId, {
      note: note.trim() || undefined,
      setup: rows.map((r) => ({ label: r.label.trim(), value: r.value.trim() })).filter((r) => r.value),
      incrementKg: inc === defaultIncrementKg ? null : inc,
    })
    success()
    onOpenChange(false)
  }

  return (
    <Sheet
      open={open}
      onOpenChange={onOpenChange}
      title={t.setupTitle}
      description={name}
      keyboardAware
      footer={
        <Button size="lg" block onClick={save}>
          {t.saveSetup}
        </Button>
      }
    >
      <label className="flex flex-col gap-1.5">
        <span className="text-label text-ink-2">{t.noteLabel}</span>
        <textarea
          value={note}
          onChange={(e) => setNote(e.target.value)}
          rows={3}
          dir="auto"
          placeholder={t.notePlaceholder}
          className={cn(inputClass, 'h-auto resize-none py-2.5')}
        />
      </label>

      <div className="mt-6 flex flex-col gap-2">
        <span className="text-label text-ink-2">{t.setupLabel}</span>
        {rows.map((r, i) => (
          <div key={i} className="flex items-center gap-2">
            <input
              aria-label={t.setupLabelPlaceholder}
              value={r.label}
              dir="auto"
              placeholder={t.setupLabelPlaceholder}
              onChange={(e) => setRows(rows.map((x, j) => (j === i ? { ...x, label: e.target.value } : x)))}
              className={cn(inputClass, 'flex-[3]')}
            />
            <input
              aria-label={`${r.label || t.setupLabelPlaceholder}, ${t.setupValuePlaceholder}`}
              value={r.value}
              dir="auto"
              placeholder={t.setupValuePlaceholder}
              autoFocus={r.value === '' && i === rows.length - 1 && r.label !== ''}
              onChange={(e) => setRows(rows.map((x, j) => (j === i ? { ...x, value: e.target.value } : x)))}
              className={cn(inputClass, 'flex-[2] text-center font-semibold')}
            />
            <IconButton label={t.setupRemove(r.label)} icon={<XIcon />} onClick={() => setRows(rows.filter((_, j) => j !== i))} />
          </div>
        ))}
        <div className="flex flex-wrap gap-2">
          {presets.map((p) => (
            <Chip key={p} onClick={() => setRows([...rows, { label: p, value: '' }])}>
              <PlusIcon size={16} weight="bold" aria-hidden />
              {p}
            </Chip>
          ))}
          <Chip onClick={() => setRows([...rows, { label: '', value: '' }])}>
            <PlusIcon size={16} weight="bold" aria-hidden />
            {t.setupAdd}
          </Chip>
        </div>
      </div>

      <div className="mt-6 flex flex-col gap-2">
        <span className="text-label text-ink-2">
          {t.incrementLabel} · {units === 'kg' ? c.kg : c.lb}
        </span>
        <SegmentedControl
          label={t.incrementLabel}
          value={String(inc)}
          onValueChange={(v) => setInc(Number(v))}
          options={incOptions.map((k) => ({
            value: String(k),
            label: <Num value={stepFor(units, k)} />,
          }))}
        />
        <p className="text-caption text-ink-2">{t.incrementHint}</p>
      </div>
    </Sheet>
  )
}

function Chip({ children, onClick }: { children: ReactNode; onClick: () => void }) {
  return (
    <button
      type="button"
      onClick={onClick}
      className="press inline-flex h-11 items-center gap-1.5 rounded-full bg-tonal px-4 text-label text-ink active:bg-press"
    >
      {children}
    </button>
  )
}

/* ───────────────────────── Set type + RPE ───────────────────────── */

const KINDS: SetKind[] = ['normal', 'warmup', 'drop', 'failure']
const RPES = [6, 7, 7.5, 8, 8.5, 9, 9.5, 10]

export function SetSheet({
  open,
  onOpenChange,
  title,
  description,
  kind,
  rpe,
  showRpe,
  onKind,
  onRpe,
  onDelete,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  title: string
  description: string
  kind: SetKind
  rpe: number | null
  showRpe: boolean
  onKind: (k: SetKind) => void
  onRpe: (r: number | null) => void
  onDelete: () => void
}) {
  const t = useStrings(workoutStrings)
  const c = useStrings(common)
  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={title} description={description} contentClassName="px-0">
      <ListGroup title={t.setKind}>
        {KINDS.map((k) => (
          <ListRow
            key={k}
            label={c.setKinds[k]}
            icon={<KindLetter kind={k} />}
            selected={kind === k}
            onClick={() => onKind(k)}
          />
        ))}
      </ListGroup>
      {showRpe && (
        <section className="mt-6 px-4">
          <h2 className="pb-2 text-label text-ink-2">{t.rpe}</h2>
          <div className="flex flex-wrap gap-2" role="radiogroup" aria-label={t.rpe}>
            {[null, ...RPES].map((r) => (
              <button
                key={String(r)}
                type="button"
                role="radio"
                aria-checked={rpe === r}
                onClick={() => onRpe(r)}
                className={cn(
                  'press h-11 min-w-12 rounded-md px-3 text-label',
                  rpe === r ? 'bg-primary text-on-primary' : 'bg-tonal text-ink',
                )}
              >
                {r == null ? t.rpeClear : <Num value={r} />}
              </button>
            ))}
          </div>
        </section>
      )}
      <div className="h-6" />
      <ListGroup>
        <ListRow icon={<TrashIcon />} label={t.deleteSet} destructive onClick={onDelete} />
      </ListGroup>
    </Sheet>
  )
}

function KindLetter({ kind }: { kind: SetKind }) {
  const c = useStrings(common)
  return (
    <span className="grid size-6 place-items-center rounded-sm bg-tonal text-caption font-bold text-ink">
      {kind === 'normal' ? <Num value={1} /> : c.setKindShort[kind]}
    </span>
  )
}

/* ───────────────────────── Technique ───────────────────────── */

export function TechniqueSheet({
  open,
  onOpenChange,
  exerciseId,
  name,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  exerciseId: string | null
  name: string
}) {
  return (
    <Sheet open={open} onOpenChange={onOpenChange} title={name} fullHeight>
      {exerciseId && <ExerciseTechnique exerciseId={exerciseId} compact />}
    </Sheet>
  )
}
