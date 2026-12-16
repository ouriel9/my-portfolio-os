/**
 * Create / edit / delete a custom exercise. Stored with repo.saveCustomExercise.
 * "Delete" archives an exercise that history or a program still uses (it leaves
 * the library and pickers but keeps resolving by id), and hard-deletes an unused
 * one. Both offer Undo.
 *
 *   <CustomExerciseSheet open={o} onOpenChange={setO} onSaved={(id) => …} />              // create
 *   <CustomExerciseSheet open={o} onOpenChange={setO} exercise={ex} onDeleted={() => …} />  // edit
 *   <CustomExerciseSheet … initialName="Hack squat" />                                      // create from a search
 */
import { useEffect, useMemo, useRef, useState } from 'react'
import { archiveCustomExercise, deleteCustomExercise, isExerciseInUse, restoreCustomExercise, saveCustomExercise } from '@/core/repo'
import { GROUP_MAIN_MUSCLE, MUSCLES, type Equipment, type ExerciseDef, type Locale, type LogType, type MuscleGroup, type MuscleId } from '@/core/types'
import { LB_INCREMENTS_KG, stepFor } from '@/core/units'
import { getBuiltinExercise, LIBRARY } from '@/data/library'
import { GROUP_ORDER } from '@/data/muscles'
import { dirOf, LOCALES, useL, useLocale, useStrings } from '@/i18n'
import { common } from '@/i18n/common'
import { Button } from '@/ui/Button'
import { ConfirmDialog } from '@/ui/ConfirmDialog'
import { formatClock } from '@/ui/Duration'
import { Num } from '@/ui/Num'
import { SegmentedControl } from '@/ui/SegmentedControl'
import { Sheet } from '@/ui/Sheet'
import { Stepper } from '@/ui/Stepper'
import { Switch } from '@/ui/Switch'
import { TextField } from '@/ui/TextField'
import { toastError, toastUndo } from '@/ui/Toaster'
import { useUnitLabel, useUnits } from '@/ui/units'
import { success } from '@/native/haptics'
import { useSettings } from '@/app/settings'
import { countExerciseSets, deriveCategory, newCustomId } from '../data'
import { EQUIPMENT_ORDER } from '../model'
import { exStrings } from '../strings'
import { Chip, CHIP_UNIT, ChipGroup } from './Chip'
import { ExercisePickerSheet } from './ExercisePickerSheet'
import { ForwardIcon } from '@/ui/icons'

/** Longest exercise name: two lines of a list row; the field shows a counter near it. */
const NAME_MAX = 80
/** The "72/80" counter appears under a name field this close to the limit (and not before). */
const COUNTER_FROM = 15

function nameCounter(value: string) {
  if (value.length < NAME_MAX - COUNTER_FROM) return undefined
  return (
    <span className={value.length >= NAME_MAX ? 'block text-end text-ink' : 'block text-end text-ink-2'}>
      <Num value={`${value.length}/${NAME_MAX}`} />
    </span>
  )
}

/**
 * Equipment that can be logged per hand: two dumbbells, or two cables on two stacks
 * (both low pulleys). Logged per hand, volume counts both, as for the built-ins.
 */
const perHandable = (e: Equipment) => e === 'dumbbell' || e === 'cable'

export interface CustomExerciseSheetProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  /** Edit this custom exercise; omit to create. */
  exercise?: ExerciseDef | null
  /** Prefill the name in the current language (create from a search query). */
  initialName?: string
  /** Prefill the muscle group (e.g. from an active filter). */
  initialGroup?: MuscleGroup
  onSaved?: (id: string) => void
  onDeleted?: () => void
}

interface Draft {
  nameHe: string
  nameEn: string
  /** 3.2 (D74): the French name; its field shows in French, or when the exercise has one. */
  nameFr: string
  group: MuscleGroup
  equipment: Equipment
  logType: LogType
  primary: MuscleId[]
  secondary: MuscleId[]
  repMin: number
  repMax: number
  restSec: number
  incrementKg: number
  perHand: boolean
  animation: string | null
}

/** Muscles usually involved when the main group is X (shown first; "All muscles" reveals the rest). */
const RELATED: Record<MuscleGroup, MuscleId[]> = {
  chest: ['chest', 'upper-chest', 'front-delts', 'triceps'],
  back: ['lats', 'upper-back', 'traps', 'lower-back', 'rear-delts', 'biceps', 'brachialis', 'forearms'],
  shoulders: ['front-delts', 'side-delts', 'rear-delts', 'traps', 'upper-chest', 'triceps'],
  arms: ['biceps', 'brachialis', 'forearms', 'triceps', 'front-delts'],
  legs: ['quads', 'hamstrings', 'glutes', 'adductors', 'abductors', 'calves', 'lower-back'],
  core: ['abs', 'obliques', 'hip-flexors', 'lower-back'],
  // v3: reserved for the bundled stretch items, never offered for a custom exercise (V3-SPEC §4.5).
  mobility: [],
}

const REP_RANGES: Array<[number, number]> = [
  [3, 5],
  [5, 8],
  [6, 10],
  [8, 12],
  [10, 15],
  [12, 20],
  [15, 25],
]

const INCREMENTS_KG = [1, 1.25, 2.5, 5]

function draftFrom(
  ex: ExerciseDef | null | undefined,
  locale: Locale,
  initialName = '',
  initialGroup?: MuscleGroup,
  defaultRestSec = 90,
): Draft {
  if (ex)
    return {
      nameHe: ex.name.he ?? '',
      nameEn: ex.name.en ?? '',
      // A name an older build stored has no `fr`; a copy of another language is not a French name.
      nameFr: ex.name.fr && ex.name.fr !== ex.name.en && ex.name.fr !== ex.name.he ? ex.name.fr : '',
      group: ex.group,
      equipment: ex.equipment,
      logType: ex.logType,
      primary: [...ex.primary],
      secondary: [...ex.secondary],
      repMin: ex.repRange[0],
      repMax: ex.repRange[1],
      restSec: ex.restSec,
      incrementKg: ex.incrementKg,
      perHand: !!ex.perHand,
      animation: ex.animation,
    }
  return {
    nameHe: locale === 'he' ? initialName.slice(0, NAME_MAX) : '',
    nameEn: locale === 'en' ? initialName.slice(0, NAME_MAX) : '',
    nameFr: locale === 'fr' ? initialName.slice(0, NAME_MAX) : '',
    group: initialGroup ?? 'chest',
    equipment: 'machine',
    logType: 'weight_reps',
    // Preselected (and shown) so the sets count toward a muscle; the lifter edits it.
    primary: [GROUP_MAIN_MUSCLE[initialGroup ?? 'chest'] ?? 'chest'],
    secondary: [],
    repMin: 8,
    repMax: 12,
    restSec: defaultRestSec,
    incrementKg: 2.5,
    perHand: false,
    animation: null,
  }
}

const toggle = <T,>(list: T[], v: T) => (list.includes(v) ? list.filter((x) => x !== v) : [...list, v])

export function CustomExerciseSheet({
  open,
  onOpenChange,
  exercise,
  initialName,
  initialGroup,
  onSaved,
  onDeleted,
}: CustomExerciseSheetProps) {
  const t = useStrings(exStrings)
  const c = useStrings(common)
  const L = useL()
  const locale = useLocale()
  const settings = useSettings()
  const units = useUnits()
  const unitLabel = useUnitLabel()
  const [d, setD] = useState<Draft>(() => draftFrom(exercise, locale, initialName, initialGroup, settings.defaultRestSec))
  const [nameError, setNameError] = useState<string | null>(null)
  const [muscleError, setMuscleError] = useState<string | null>(null)
  // Muscles the lifter chose (or an edited exercise's saved ones) are never replaced by a group change.
  const [musclesChosen, setMusclesChosen] = useState(!!exercise)
  const primaryRef = useRef<HTMLElement>(null)
  const [saving, setSaving] = useState(false)
  const [demoOpen, setDemoOpen] = useState(false)
  const [confirmOpen, setConfirmOpen] = useState(false)
  const [usage, setUsage] = useState<{ sets: number; inUse: boolean }>({ sets: 0, inUse: false })
  const [allMuscles, setAllMuscles] = useState(false)
  const firstName = useRef<HTMLInputElement>(null)
  const editing = !!exercise

  useEffect(() => {
    if (!open) return
    setD(draftFrom(exercise, locale, initialName, initialGroup, settings.defaultRestSec))
    setNameError(null)
    setMuscleError(null)
    setMusclesChosen(!!exercise)
    setAllMuscles(false)
  }, [open]) // eslint-disable-line react-hooks/exhaustive-deps

  const set = <K extends keyof Draft>(k: K, v: Draft[K]) => setD((x) => ({ ...x, [k]: v }))

  /**
   * A new group swaps the preselected muscle of a NEW exercise while the lifter has not chosen
   * muscles; an empty choice is filled too (it can't be saved). Chosen and saved muscles stay.
   */
  const setGroup = (g: MuscleGroup) => {
    const main = GROUP_MAIN_MUSCLE[g] ?? 'chest'
    const swap = !musclesChosen || !d.primary.length
    if (swap) setMuscleError(null)
    setD((x) =>
      swap ? { ...x, group: g, primary: [main], secondary: x.secondary.filter((m) => m !== main) } : { ...x, group: g },
    )
  }

  // Related muscles of the chosen group first; the rest on demand (selected ones always stay visible).
  const muscleOrder = useMemo(() => {
    const related = RELATED[d.group]
    const rest = MUSCLES.filter((m) => !related.includes(m))
    return allMuscles ? [...related, ...rest] : [...related, ...rest.filter((m) => d.primary.includes(m) || d.secondary.includes(m))]
  }, [d.group, allMuscles, d.primary, d.secondary])
  const hiddenMuscles = MUSCLES.length - muscleOrder.length

  const ranges = REP_RANGES.some(([a, b]) => a === d.repMin && b === d.repMax)
    ? REP_RANGES
    : [...REP_RANGES, [d.repMin, d.repMax] as [number, number]].sort((a, b) => a[0] - b[0] || a[1] - b[1])

  // Stored kg increments; each chip shows (and is selected by) the step it gives in the display unit.
  const increments = units === 'kg' ? INCREMENTS_KG : LB_INCREMENTS_KG
  const incrementStep = stepFor(units, d.incrementKg)

  const builtinIds = useMemo(() => new Set(LIBRARY.map((e) => e.id)), [])
  const demo = d.animation ? getBuiltinExercise(d.animation) : undefined

  const save = async () => {
    const he = d.nameHe.trim()
    const en = d.nameEn.trim()
    const fr = d.nameFr.trim()
    if (!he && !en && !fr) {
      setNameError(t.nameRequired)
      firstName.current?.focus()
      return
    }
    if (!d.primary.length) {
      setMuscleError(t.muscleRequired)
      primaryRef.current?.scrollIntoView({ block: 'center', behavior: 'smooth' })
      return
    }
    setSaving(true)
    try {
      const id = exercise?.id ?? newCustomId()
      const def: ExerciseDef = {
        ...(exercise ?? {}),
        id,
        // Every language gets a name: a missing one reads as another (English first, D74).
        name: { he: he || en || fr, en: en || he || fr, fr: fr || en || he },
        equipment: d.equipment,
        category: deriveCategory(d.primary, d.secondary),
        group: d.group,
        primary: d.primary,
        secondary: d.secondary.filter((m) => !d.primary.includes(m)),
        logType: d.logType,
        repRange: [Math.min(d.repMin, d.repMax), Math.max(d.repMin, d.repMax)],
        restSec: d.restSec,
        incrementKg: d.incrementKg,
        animation: d.animation,
        perHand: perHandable(d.equipment) ? d.perHand : undefined,
        custom: true,
      }
      await saveCustomExercise(def)
      success()
      onOpenChange(false)
      onSaved?.(id)
    } catch {
      toastError(t.saveFailed)
    } finally {
      setSaving(false)
    }
  }

  const askDelete = async () => {
    if (!exercise) return
    const [sets, inUse] = await Promise.all([countExerciseSets(exercise.id), isExerciseInUse(exercise.id)])
    setUsage({ sets, inUse })
    setConfirmOpen(true)
  }

  const doDelete = async () => {
    if (!exercise) return
    const snapshot = exercise
    try {
      // Re-checked at confirm time: a set may have been logged since the dialog opened.
      const archive = await isExerciseInUse(snapshot.id)
      if (archive) await archiveCustomExercise(snapshot.id)
      else await deleteCustomExercise(snapshot.id)
      onOpenChange(false)
      onDeleted?.()
      toastUndo(t.deleted(L.text(snapshot.name)), () => {
        void (archive ? restoreCustomExercise(snapshot.id) : saveCustomExercise(snapshot))
      })
    } catch {
      toastError(t.deleteFailed)
    }
  }

  const nameField = (l: Locale) => {
    const key = l === 'he' ? 'nameHe' : l === 'en' ? 'nameEn' : 'nameFr'
    const meta = {
      he: { label: t.nameHe, placeholder: t.namePlaceholderHe },
      en: { label: t.nameEn, placeholder: t.namePlaceholderEn },
      fr: { label: t.nameFr, placeholder: t.namePlaceholderFr },
    }[l]
    return (
      <TextField
        key={l}
        ref={locale === l ? firstName : undefined}
        label={meta.label}
        value={d[key]}
        onValueChange={(v) => {
          set(key, v)
          if (nameError) setNameError(null)
        }}
        placeholder={meta.placeholder}
        maxLength={NAME_MAX}
        hint={nameCounter(d[key])}
        dir={dirOf(l)}
        lang={l}
        enterKeyHint="next"
        error={locale === l ? nameError : null}
      />
    )
  }
  // The UI language first, then English (or Hebrew in English, as before). A third language shows
  // only when the exercise already has a name in it (D74): a French lifter is not asked for Hebrew.
  const second: Locale = locale === 'en' ? 'he' : 'en'
  const nameLocales = [locale, second, ...LOCALES.filter((l) => l !== locale && l !== second && d[l === 'he' ? 'nameHe' : l === 'en' ? 'nameEn' : 'nameFr'])]
  const nameFields = nameLocales.map(nameField)

  return (
    <>
      <Sheet
        open={open}
        onOpenChange={onOpenChange}
        title={editing ? t.editTitle : t.newExercise}
        description={editing ? L.text(exercise!.name) : undefined}
        fullHeight
        keyboardAware
        footer={
          <Button size="lg" block loading={saving} onClick={save}>
            {editing ? t.saveExercise : t.createSave}
          </Button>
        }
      >
        <div className="flex flex-col gap-8 pb-4">
          <div className="flex flex-col gap-4">{nameFields}</div>

          <Field title={t.muscleGroup}>
            <ChipGroup label={t.muscleGroup} single>
              {GROUP_ORDER.map((g) => (
                <Chip key={g} role="radio" selected={d.group === g} onToggle={() => setGroup(g)}>
                  {c.groups[g]}
                </Chip>
              ))}
            </ChipGroup>
          </Field>

          <Field title={t.equipment}>
            <ChipGroup label={t.equipment} single>
              {EQUIPMENT_ORDER.map((e) => (
                <Chip key={e} role="radio" selected={d.equipment === e} onToggle={() => set('equipment', e)}>
                  {c.equipment[e]}
                </Chip>
              ))}
            </ChipGroup>
            {perHandable(d.equipment) && (
              <label className="mt-1 flex min-h-11 cursor-pointer items-center justify-between gap-3">
                <span className="text-body text-ink">{t.perHand}</span>
                <Switch checked={d.perHand} onCheckedChange={(v) => set('perHand', v)} />
              </label>
            )}
          </Field>

          <Field title={t.logType}>
            <SegmentedControl<LogType>
              label={t.logType}
              value={d.logType}
              onValueChange={(v) => set('logType', v)}
              options={(['weight_reps', 'bodyweight_reps', 'duration'] as LogType[]).map((v) => ({ value: v, label: t.logTypes[v] }))}
            />
          </Field>

          <Field title={t.primaryMuscles} hint={t.primaryHint} sectionRef={primaryRef}>
            <ChipGroup label={t.primaryMuscles}>
              {muscleOrder.map((m) => (
                <Chip
                  key={m}
                  selected={d.primary.includes(m)}
                  onToggle={() => {
                    setMuscleError(null)
                    setMusclesChosen(true)
                    setD((x) => ({ ...x, primary: toggle(x.primary, m), secondary: x.secondary.filter((s) => s !== m) }))
                  }}
                >
                  {c.muscles[m]}
                </Chip>
              ))}
            </ChipGroup>
            {muscleError && (
              <p role="alert" className="text-caption text-danger">
                {muscleError}
              </p>
            )}
          </Field>

          <Field title={t.secondaryMuscles}>
            <ChipGroup label={t.secondaryMuscles}>
              {muscleOrder
                .filter((m) => !d.primary.includes(m))
                .map((m) => (
                  <Chip key={m} selected={d.secondary.includes(m)} onToggle={() => set('secondary', toggle(d.secondary, m))}>
                    {c.muscles[m]}
                  </Chip>
                ))}
            </ChipGroup>
            {hiddenMuscles > 0 && (
              <Button variant="ghost" className="-ms-4 self-start" onClick={() => setAllMuscles(true)}>
                {t.allMuscles}
              </Button>
            )}
          </Field>

          {d.logType !== 'duration' && (
            <Field title={t.repRange}>
              <ChipGroup label={t.repRange} single>
                {ranges.map(([a, b]) => (
                  <Chip
                    key={`${a}-${b}`}
                    role="radio"
                    selected={d.repMin === a && d.repMax === b}
                    onToggle={() => setD((x) => ({ ...x, repMin: a, repMax: b }))}
                  >
                    <bdi dir="ltr" className="num">{`${a}–${b}`}</bdi>
                  </Chip>
                ))}
              </ChipGroup>
            </Field>
          )}

          <Field title={t.restBetween}>
            <Stepper
              size="md"
              label={t.restBetween}
              value={d.restSec}
              step={15}
              min={0}
              max={600}
              format={formatClock}
              onValueChange={(v) => set('restSec', v)}
            />
          </Field>

          {d.logType !== 'duration' && d.equipment !== 'bodyweight' && (
            <Field title={t.increment}>
              <ChipGroup label={t.increment} single>
                {increments.map((kg) => {
                  const v = stepFor(units, kg)
                  return (
                    <Chip key={kg} role="radio" selected={Math.abs(incrementStep - v) < 0.01} onToggle={() => set('incrementKg', kg)}>
                      <Num value={v} unit={unitLabel} unitClassName={CHIP_UNIT} />
                    </Chip>
                  )
                })}
              </ChipGroup>
            </Field>
          )}

          <Field title={t.movesLike} hint={t.movesLikeHint}>
            <ul role="list" className="-mx-4 border-y border-line">
              <li>
                <button
                  type="button"
                  onClick={() => setDemoOpen(true)}
                  className="flex min-h-14 w-full items-center gap-3 px-4 text-start outline-offset-[-2px] transition-colors duration-fast active:bg-press"
                >
                  <span className="flex-1 text-body text-ink">{demo ? L.text(demo.name) : t.movesLikePick}</span>
                  {!demo && <span className="text-body text-ink-2">{t.none}</span>}
                  <ForwardIcon aria-hidden size={20} className="shrink-0 text-ink-3" />
                </button>
              </li>
            </ul>
            {demo && (
              <Button variant="ghost" className="-ms-4 self-start" onClick={() => set('animation', null)}>
                {t.clearDemo}
              </Button>
            )}
          </Field>

          {editing && !exercise?.archived && (
            <Button variant="destructive" className="-ms-4 self-start" onClick={askDelete}>
              {t.deleteExercise}
            </Button>
          )}
        </div>

        <ExercisePickerSheet
          open={demoOpen}
          onOpenChange={setDemoOpen}
          title={t.movesLikePick}
          onlyIds={builtinIds}
          allowCreate={false}
          onPick={(id) => {
            set('animation', id)
            setDemoOpen(false)
          }}
        />
      </Sheet>

      {exercise && (
        <ConfirmDialog
          open={confirmOpen}
          onOpenChange={setConfirmOpen}
          title={t.deleteTitle(L.text(exercise.name))}
          description={usage.sets ? t.deleteBodyUsed(usage.sets) : usage.inUse ? t.deleteBodyInProgram : t.deleteBodyUnused}
          confirmLabel={t.deleteExercise}
          onConfirm={doDelete}
        />
      )}
    </>
  )
}

function Field({
  title,
  hint,
  children,
  sectionRef,
}: {
  title: string
  hint?: string
  children: React.ReactNode
  sectionRef?: React.Ref<HTMLElement>
}) {
  return (
    <section ref={sectionRef} className="flex flex-col gap-3">
      <div className="flex flex-col gap-0.5">
        <h3 className="text-label text-ink-2">{title}</h3>
        {hint && <p className="text-caption text-ink-3">{hint}</p>}
      </div>
      {children}
    </section>
  )
}
