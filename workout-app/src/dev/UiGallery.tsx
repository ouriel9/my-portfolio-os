/**
 * #/dev/ui — every UI component in its variants and states, with theme and
 * language switches. Used for screenshot review; not linked from the app.
 * Overlay demos expose data-testid hooks for Playwright (open-sheet, open-confirm …).
 */
import { useState } from 'react'
import { applyTheme } from '@/app/settings'
import { setLocale, useLocale } from '@/i18n'
import { common } from '@/i18n/common'
import { parseDecimal } from '@/core/units'
import {
  Button,
  ConfirmDialog,
  DayTag,
  Duration,
  EmptyState,
  IconButton,
  ListGroup,
  ListRow,
  Num,
  NumberPad,
  NumberPadDisplay,
  PageHeader,
  PRMark,
  Section,
  SegmentedControl,
  SetKindBadge,
  Sheet,
  SheetClose,
  Skeleton,
  SkeletonGroup,
  SkeletonRow,
  SkeletonText,
  Stepper,
  Switch,
  toast,
  toastError,
  toastUndo,
  Weight,
} from '@/ui'
import {
  BarbellIcon,
  BellIcon,
  CheckIcon,
  ClockCounterClockwiseIcon,
  DotsThreeIcon,
  ForwardIcon,
  MagnifyingGlassIcon,
  PencilSimpleIcon,
  PlayIcon,
  PlusIcon,
  ScalesIcon,
  TimerIcon,
  TranslateIcon,
  TrashIcon,
  VibrateIcon,
} from '@/ui/icons'
import type { SetKind } from '@/core/types'

const copy = {
  he: {
    title: 'רכיבי ממשק',
    subtitle: 'כיוון A · פלטפורמה',
    theme: 'ערכת צבע',
    dark: 'כהה',
    light: 'בהירה',
    language: 'שפה',
    type: 'טיפוגרפיה',
    screenTitle: 'אימון B',
    sectionTitle: 'השבוע',
    body: 'המשקל עולה כשכל הסטים מגיעים לקצה טווח החזרות. הסט הקודם:',
    label: 'שמירת סט',
    caption: 'לפני 3 ימים · 52 דק׳',
    colour: 'צבעים',
    buttons: 'כפתורים',
    start: 'התחלת אימון B',
    saveSet: 'שמירת סט',
    addSet: 'הוספת סט',
    history: 'כל ההיסטוריה',
    deleteProgram: 'מחיקת התוכנית',
    saving: 'שמירה',
    disabled: 'סיום אימון',
    iconButtons: 'כפתורי אייקון',
    controls: 'בקרים',
    units: 'יחידות',
    metric: 'מדד',
    range: 'טווח',
    workout: 'אימון',
    weight: 'משקל',
    reps: 'חזרות',
    keypad: 'מקלדת מספרים',
    keypadHint: 'הקשה על שדה בוחרת אותו. הספרה הראשונה מחליפה את הערך.',
    invalid: 'משקל לא תקין. אפשר להקליד עד 2 ספרות אחרי הנקודה.',
    lists: 'רשימות',
    training: 'אימון',
    defaultRest: 'מנוחה ברירת מחדל',
    autoRest: 'הפעלת טיימר אחרי כל סט',
    vibrate: 'רטט בסוף מנוחה',
    vibrateHelp: 'גם כשהמסך כבוי',
    programs: 'תוכניות',
    language2: 'שפה',
    hebrew: 'עברית',
    resetAll: 'מחיקת כל הנתונים',
    restFooter: 'הטיימר מתחיל כשמסמנים סט. סט דרופ לא מפעיל טיימר.',
    marks: 'תגיות וסימונים',
    numbers: 'מספרים',
    bench: 'לחיצת חזה במוט',
    pullup: 'מתח',
    lastTime: 'בפעם הקודמת',
    delta: 'שינוי',
    sessionLength: 'משך אימון',
    empty: 'מצבים ריקים וטעינה',
    emptyTitle: 'עוד אין אימונים בהיסטוריה',
    emptyBody: 'כל אימון שמסתיים נשמר כאן, עם הסטים והשיאים שלו.',
    emptyAction: 'התחלת אימון A',
    noResults: 'לא נמצאו תרגילים בשם "סקוואט בולגרי"',
    noResultsBody: 'אפשר לחפש גם באנגלית או לפי שריר.',
    overlays: 'שכבות',
    openSheet: 'בחירת סוג סט',
    setType: 'סוג סט',
    setTypeDesc: 'סט 3 · לחיצת חזה במוט',
    openEdit: 'עריכת סט',
    editSet: 'עריכת סט 2',
    editSetDesc: 'לחיצת חזה במוט · בפעם הקודמת',
    openKeyboard: 'הערה לתרגיל',
    note: 'הערה',
    notePlaceholder: 'מושב 4, פין 7, ידיות רחבות',
    saveNote: 'שמירת הערה',
    openNested: 'החלפת תרגיל',
    replace: 'החלפת תרגיל',
    replaceDesc: 'לחיצת חזה בשיפוע שלילי',
    alternatives: 'חלופות',
    incline: 'לחיצת חזה בשיפוע חיובי',
    dbBench: 'לחיצת חזה במשקולות יד',
    machine: 'לחיצת חזה במכונה',
    more: 'עוד אפשרויות',
    confirm: 'מחיקת אימון B',
    confirmTitle: 'מחיקת אימון B מהתוכנית?',
    confirmBody: 'האימונים שכבר נרשמו יישארו בהיסטוריה.',
    toasts: 'הודעות',
    toastPlain: 'הודעה',
    toastUndoBtn: 'מחיקת סט',
    toastErrorBtn: 'שגיאה',
    toastSaved: 'הגיבוי נשמר',
    setDeleted: 'סט 3 נמחק',
    restored: 'הסט שוחזר',
    fileError: 'הקובץ לא נקרא. יש לבחור קובץ גיבוי של Spotter.',
  },
  en: {
    title: 'UI components',
    subtitle: 'Direction A · Platform',
    theme: 'Theme',
    dark: 'Dark',
    light: 'Light',
    language: 'Language',
    type: 'Typography',
    screenTitle: 'Workout B',
    sectionTitle: 'This week',
    body: 'The weight goes up once every set reaches the top of the rep range. Last set:',
    label: 'Save set',
    caption: '3 days ago · 52 min',
    colour: 'Colour',
    buttons: 'Buttons',
    start: 'Start workout B',
    saveSet: 'Save set',
    addSet: 'Add set',
    history: 'All history',
    deleteProgram: 'Delete program',
    saving: 'Save',
    disabled: 'Finish workout',
    iconButtons: 'Icon buttons',
    controls: 'Controls',
    units: 'Units',
    metric: 'Metric',
    range: 'Range',
    workout: 'Workout',
    weight: 'Weight',
    reps: 'Reps',
    keypad: 'Number pad',
    keypadHint: 'Tap a field to select it. The first digit replaces the value.',
    invalid: 'Weight is not valid. Use at most 2 digits after the point.',
    lists: 'Lists',
    training: 'Training',
    defaultRest: 'Default rest',
    autoRest: 'Start timer after each set',
    vibrate: 'Vibrate when rest ends',
    vibrateHelp: 'Also with the screen off',
    programs: 'Programs',
    language2: 'Language',
    hebrew: 'English',
    resetAll: 'Delete all data',
    restFooter: 'The timer starts when you tick a set. Drop sets start no timer.',
    marks: 'Tags and marks',
    numbers: 'Numbers',
    bench: 'Barbell bench press',
    pullup: 'Pull-up',
    lastTime: 'Last time',
    delta: 'Change',
    sessionLength: 'Workout length',
    empty: 'Empty and loading',
    emptyTitle: 'No workouts in your history yet',
    emptyBody: 'Every finished workout is kept here with its sets and records.',
    emptyAction: 'Start workout A',
    noResults: 'No exercises match "bulgarian squat"',
    noResultsBody: 'Try the Hebrew name or search by muscle.',
    overlays: 'Overlays',
    openSheet: 'Choose set type',
    setType: 'Set type',
    setTypeDesc: 'Set 3 · Barbell bench press',
    openEdit: 'Edit set',
    editSet: 'Edit set 2',
    editSetDesc: 'Barbell bench press · last time',
    openKeyboard: 'Exercise note',
    note: 'Note',
    notePlaceholder: 'Seat 4, pin 7, wide handles',
    saveNote: 'Save note',
    openNested: 'Replace exercise',
    replace: 'Replace exercise',
    replaceDesc: 'Decline barbell bench press',
    alternatives: 'Alternatives',
    incline: 'Incline barbell bench press',
    dbBench: 'Dumbbell bench press',
    machine: 'Machine chest press',
    more: 'More options',
    confirm: 'Delete workout B',
    confirmTitle: 'Delete workout B from the program?',
    confirmBody: 'Workouts you already logged stay in your history.',
    toasts: 'Toasts',
    toastPlain: 'Message',
    toastUndoBtn: 'Delete set',
    toastErrorBtn: 'Error',
    toastSaved: 'Backup saved',
    setDeleted: 'Set 3 deleted',
    restored: 'Set restored',
    fileError: 'That file could not be read. Pick a Spotter backup file.',
  },
} as const

export default function UiGallery() {
  const locale = useLocale()
  // A dev page: its own copy is he / en; French shows the English copy around the French components.
  const g = copy[locale === 'he' ? 'he' : 'en']
  const c = common[locale]
  const [theme, setTheme] = useState<'dark' | 'light'>(
    document.documentElement.dataset.theme === 'light' ? 'light' : 'dark',
  )

  return (
    <div className="flex flex-col">
      <PageHeader
        title={g.title}
        subtitle={g.subtitle}
        back="/"
        actions={<IconButton label={g.more} icon={<DotsThreeIcon weight="bold" />} />}
      />

      <div className="flex flex-col gap-3 px-4">
        <SegmentedControl
          label={g.theme}
          value={theme}
          onValueChange={(v) => {
            setTheme(v)
            applyTheme(v)
          }}
          options={[
            { value: 'dark', label: g.dark },
            { value: 'light', label: g.light },
          ]}
        />
        <SegmentedControl
          label={g.language}
          value={locale}
          onValueChange={(v) => setLocale(v)}
          options={[
            { value: 'he', label: 'עברית' },
            { value: 'en', label: 'English' },
            { value: 'fr', label: 'Français' },
          ]}
        />
      </div>

      <TypeSection g={g} />
      <ColourSection g={g} />
      <ButtonsSection g={g} />
      <ControlsSection g={g} c={c} />
      <KeypadSection g={g} c={c} />
      <ListsSection g={g} />
      <MarksSection g={g} />
      <NumbersSection g={g} c={c} />
      <EmptySection g={g} />
      <OverlaysSection g={g} c={c} />
    </div>
  )
}

type G = (typeof copy)['he'] | (typeof copy)['en']
type C = (typeof common)['he']

function TypeSection({ g }: { g: G }) {
  return (
    <Section title={g.type}>
      <div className="flex flex-col gap-4">
        <div className="flex items-center gap-3">
          <DayTag index={1} label="B" size="lg" />
          <p className="text-screen-title font-condensed">{g.screenTitle}</p>
        </div>
        <p className="text-title">{g.sectionTitle}</p>
        <p className="text-body text-ink">
          {g.body} <Num value="80 × 8" />
        </p>
        <p className="text-label">{g.label}</p>
        <p className="text-caption text-ink-2">{g.caption}</p>
        <div className="flex flex-wrap items-end gap-x-6 gap-y-2 border-t border-line pt-4">
          <Num value={82.5} unit="kg" size="num" condensed className="font-bold" />
          <Num value={102.5} size="num-lg" condensed className="font-extrabold" />
        </div>
        <Duration seconds={105} size="timer" condensed="compressed" className="font-extrabold" />
      </div>
    </Section>
  )
}

const SWATCHES: Array<[string, string]> = [
  ['bg', 'bg-bg'],
  ['surface', 'bg-surface'],
  ['raised', 'bg-raised'],
  ['sunk', 'bg-sunk'],
  ['tonal', 'bg-tonal'],
  ['line', 'bg-line'],
  ['control', 'bg-control'],
  ['ink', 'bg-ink'],
  ['ink-2', 'bg-ink-2'],
  ['ink-3', 'bg-ink-3'],
  ['primary', 'bg-primary'],
  ['focus', 'bg-focus'],
  ['rest', 'bg-rest'],
  ['danger · pr', 'bg-danger'],
  ['success', 'bg-success'],
  ['muscle', 'bg-muscle'],
  ['muscle-soft', 'bg-muscle-soft'],
  ['day-a', 'bg-day-a'],
  ['day-b', 'bg-day-b'],
  ['day-c', 'bg-day-c'],
]

function ColourSection({ g }: { g: G }) {
  return (
    <Section title={g.colour}>
      <ul className="grid grid-cols-[repeat(auto-fill,minmax(9rem,1fr))] gap-x-4 gap-y-2" dir="ltr">
        {SWATCHES.map(([name, cls]) => (
          <li key={name} className="flex items-center gap-2">
            <span className={`size-6 shrink-0 rounded-sm border border-line ${cls}`} />
            <span className="text-caption text-ink-2">{name}</span>
          </li>
        ))}
      </ul>
    </Section>
  )
}

function ButtonsSection({ g }: { g: G }) {
  const [loading, setLoading] = useState(false)
  return (
    <Section title={g.buttons}>
      <div className="flex flex-col gap-3">
        <Button size="lg" block icon={<PlayIcon weight="fill" />}>
          {g.start}
        </Button>
        <Button
          size="lg"
          block
          variant="secondary"
          loading={loading}
          icon={<CheckIcon weight="bold" />}
          onClick={() => {
            setLoading(true)
            setTimeout(() => setLoading(false), 1500)
          }}
        >
          {g.saveSet}
        </Button>
        <div className="flex flex-wrap items-center gap-2">
          <Button variant="secondary" icon={<PlusIcon weight="bold" />}>
            {g.addSet}
          </Button>
          <Button variant="ghost" iconEnd={<ForwardIcon />}>
            {g.history}
          </Button>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <Button variant="destructive" icon={<TrashIcon />}>
            {g.deleteProgram}
          </Button>
          <Button loading>{g.saving}</Button>
          <Button disabled>{g.disabled}</Button>
        </div>
      </div>
      <h3 className="mt-6 mb-2 text-label text-ink-2">{g.iconButtons}</h3>
      <div className="flex flex-wrap items-center gap-2">
        <IconButton label="ghost" icon={<PencilSimpleIcon />} />
        <IconButton label="secondary" icon={<TimerIcon />} variant="secondary" />
        <IconButton label="primary" icon={<CheckIcon weight="bold" />} variant="primary" />
        <IconButton label="lg secondary" icon={<PlusIcon weight="bold" />} variant="secondary" size="lg" />
        <IconButton label="lg primary" icon={<CheckIcon weight="bold" />} variant="primary" size="lg" />
        <IconButton label="disabled" icon={<TrashIcon />} variant="secondary" disabled />
      </div>
    </Section>
  )
}

function ControlsSection({ g, c }: { g: G; c: C }) {
  const [units, setUnits] = useState<'kg' | 'lb'>('kg')
  const [metric, setMetric] = useState('e1rm')
  const [range, setRange] = useState('3m')
  const [day, setDay] = useState('b')
  const [on, setOn] = useState(true)
  const [off, setOff] = useState(false)
  const [kg, setKg] = useState(82.5)
  const [reps, setReps] = useState(8)
  return (
    <Section title={g.controls}>
      <div className="flex flex-col gap-3">
        <SegmentedControl
          label={g.workout}
          value={day}
          onValueChange={setDay}
          size="lg"
          options={[
            { value: 'a', label: <DayTag index={0} label="A" size="sm" />, ariaLabel: 'A' },
            { value: 'b', label: <DayTag index={1} label="B" size="sm" />, ariaLabel: 'B' },
            { value: 'c', label: <DayTag index={2} label="C" size="sm" />, ariaLabel: 'C' },
          ]}
        />
        <SegmentedControl
          label={g.metric}
          value={metric}
          onValueChange={setMetric}
          options={[
            { value: 'e1rm', label: 'e1RM' },
            { value: 'max', label: 'Max' },
            { value: 'volume', label: c.sets },
          ]}
        />
        <div className="flex flex-wrap items-center gap-3">
          <SegmentedControl
            label={g.units}
            value={units}
            onValueChange={setUnits}
            block={false}
            options={[
              { value: 'kg', label: c.kg },
              { value: 'lb', label: c.lb },
            ]}
          />
          <SegmentedControl
            label={g.range}
            value={range}
            onValueChange={setRange}
            disabled
            block={false}
            options={[
              { value: '1m', label: '1M' },
              { value: '3m', label: '3M' },
              { value: 'all', label: 'All' },
            ]}
          />
        </div>
        <div className="flex flex-wrap items-center gap-6 py-2">
          <Switch checked={on} onCheckedChange={setOn} label="on" />
          <Switch checked={off} onCheckedChange={setOff} label="off" />
          <Switch checked disabled onCheckedChange={() => undefined} label="disabled" />
        </div>
        <Stepper label={g.weight} value={kg} onValueChange={setKg} step={2.5} unit={c.kg} />
        <Stepper label={g.reps} value={reps} onValueChange={setReps} step={1} max={30} size="md" />
      </div>
    </Section>
  )
}

function KeypadSection({ g, c }: { g: G; c: C }) {
  const [field, setField] = useState<'w' | 'r'>('w')
  const [w, setW] = useState('')
  const [r, setR] = useState('8')
  const wInvalid = w !== '' && (parseDecimal(w) == null || (w.split('.')[1]?.length ?? 0) > 2)
  return (
    <Section title={g.keypad} description={g.keypadHint}>
      <div className="mb-3 grid grid-cols-2 gap-2">
        <NumberPadDisplay
          label={g.weight}
          value={w}
          placeholder="80"
          unit={c.kg}
          active={field === 'w'}
          invalid={wInvalid}
          error={g.invalid}
          onClick={() => setField('w')}
        />
        <NumberPadDisplay
          label={g.reps}
          value={r}
          placeholder="8"
          active={field === 'r'}
          onClick={() => setField('r')}
        />
      </div>
      {field === 'w' ? (
        <NumberPad value={w} onValueChange={setW} step={2.5} editKey="w" onNext={() => setField('r')} />
      ) : (
        <NumberPad
          value={r}
          onValueChange={setR}
          allowDecimal={false}
          step={1}
          editKey="r"
          onDone={() => toast(`${w || '80'} × ${r || '8'}`)}
        />
      )}
    </Section>
  )
}

function ListsSection({ g }: { g: G }) {
  const [auto, setAuto] = useState(true)
  const [vib, setVib] = useState(false)
  return (
    <Section title={g.lists} gutter={false}>
      <ListGroup title={g.training} footer={g.restFooter}>
        <ListRow icon={<TimerIcon />} label={g.defaultRest} detail={<Duration seconds={120} />} onClick={() => undefined} chevron />
        <ListRow icon={<PlayIcon />} label={g.autoRest} switch={{ checked: auto, onCheckedChange: setAuto }} />
        <ListRow
          icon={<VibrateIcon />}
          label={g.vibrate}
          description={g.vibrateHelp}
          switch={{ checked: vib, onCheckedChange: setVib }}
        />
        <ListRow icon={<BarbellIcon />} label={g.programs} detail="A/B" href="/programs" />
        <ListRow icon={<TranslateIcon />} label={g.language2} detail={g.hebrew} onClick={() => undefined} chevron />
        <ListRow icon={<BellIcon />} label="Disabled" disabled onClick={() => undefined} chevron />
      </ListGroup>
      <div className="h-6" />
      <ListGroup>
        <ListRow icon={<TrashIcon />} label={g.resetAll} destructive onClick={() => undefined} />
      </ListGroup>
    </Section>
  )
}

function MarksSection({ g }: { g: G }) {
  const kinds: Array<[SetKind, number | undefined]> = [
    ['warmup', undefined],
    ['normal', 1],
    ['normal', 2],
    ['drop', undefined],
    ['failure', undefined],
  ]
  return (
    <Section title={g.marks}>
      <div className="flex flex-col gap-4">
        <div className="flex flex-wrap items-center gap-3">
          <DayTag index={0} label="A" size="lg" />
          <DayTag index={1} label="B" size="lg" />
          <DayTag index={2} label="C" size="lg" />
          <DayTag index={3} label="D" size="lg" />
          <DayTag index={0} label="A" />
          <DayTag index={1} label="B" />
          <DayTag index={2} label="C" size="sm" />
          <DayTag index={0} label="Push" />
        </div>
        <div className="flex flex-wrap items-center gap-4">
          <DayTag index={0} label="A" variant="dot" />
          <DayTag index={1} label="B" variant="dot" />
          <DayTag index={2} label="C" variant="dot" />
        </div>
        <div className="flex flex-wrap items-center gap-2">
          {kinds.map(([k, n], i) => (
            <SetKindBadge key={i} kind={k} number={n} done={i === 1} />
          ))}
        </div>
        <div className="flex flex-wrap items-baseline gap-6">
          <PRMark animate>
            <Weight kg={82.5} size="num" condensed className="font-bold" />
          </PRMark>
          <PRMark>
            <Num value={12} unit="×" />
          </PRMark>
          <PRMark />
        </div>
      </div>
    </Section>
  )
}

function NumbersSection({ g, c }: { g: G; c: C }) {
  return (
    <Section title={g.numbers} gutter={false}>
      <ListGroup>
        <ListRow
          icon={<BarbellIcon />}
          label={g.bench}
          description={
            <>
              {g.lastTime}: <Num value="80 × 8" />
            </>
          }
          trailing={<Weight kg={82.5} className="text-body text-ink" />}
        />
        <ListRow
          icon={<ScalesIcon />}
          label={g.pullup}
          description={<Weight kg={-15} sign />}
          trailing={
            <span className="text-body text-ink">
              <Num value={8} unit={c.reps} />
            </span>
          }
        />
        <ListRow icon={<ClockCounterClockwiseIcon />} label={g.sessionLength} detail={<Duration seconds={3125} format="minutes" />} />
        <ListRow label={g.delta} detail={<Weight kg={2.5} sign />} />
      </ListGroup>
      <div className="mt-4 grid grid-cols-[auto_minmax(0,6rem)_minmax(0,3rem)] items-center justify-items-end gap-x-4 gap-y-1 px-4 text-body" dir="ltr">
        {[
          [1, 111, 8],
          [2, 88.5, 10],
          [3, 102.5, 6],
        ].map(([n, kg, reps]) => (
          <Row key={n} n={n} kg={kg} reps={reps} />
        ))}
      </div>
    </Section>
  )
}

function Row({ n, kg, reps }: { n: number; kg: number; reps: number }) {
  return (
    <>
      <SetKindBadge kind="normal" number={n} />
      <Weight kg={kg} showUnit={false} condensed className="text-title" />
      <Num value={reps} condensed className="text-title" />
    </>
  )
}

function EmptySection({ g }: { g: G }) {
  return (
    <Section title={g.empty} gutter={false}>
      <EmptyState title={g.emptyTitle} description={g.emptyBody} action={{ label: g.emptyAction, onClick: () => undefined }} />
      <div className="border-t border-line">
        <EmptyState icon={<MagnifyingGlassIcon />} title={g.noResults} description={g.noResultsBody} />
      </div>
      <SkeletonGroup className="border-t border-line py-4">
        <div className="px-4">
          <Skeleton className="mb-3 h-7 w-40" />
          <SkeletonText lines={2} />
        </div>
        <SkeletonRow />
        <SkeletonRow />
      </SkeletonGroup>
    </Section>
  )
}

function OverlaysSection({ g, c }: { g: G; c: C }) {
  const [kind, setKind] = useState<SetKind>('normal')
  const [kindOpen, setKindOpen] = useState(false)
  const [editOpen, setEditOpen] = useState(false)
  const [editKg, setEditKg] = useState(82.5)
  const [editReps, setEditReps] = useState(8)
  const [editKind, setEditKind] = useState('normal')
  const [noteOpen, setNoteOpen] = useState(false)
  const [replaceOpen, setReplaceOpen] = useState(false)
  const [moreOpen, setMoreOpen] = useState(false)
  const [confirmOpen, setConfirmOpen] = useState(false)

  return (
    <Section title={g.overlays}>
      <div className="flex flex-col gap-2">
        <Button variant="secondary" block data-testid="open-sheet" onClick={() => setKindOpen(true)}>
          {g.openSheet}
        </Button>
        <Button variant="secondary" block data-testid="open-edit" onClick={() => setEditOpen(true)}>
          {g.openEdit}
        </Button>
        <Button variant="secondary" block data-testid="open-keyboard" onClick={() => setNoteOpen(true)}>
          {g.openKeyboard}
        </Button>
        <Button variant="secondary" block data-testid="open-nested" onClick={() => setReplaceOpen(true)}>
          {g.openNested}
        </Button>
        <Button variant="destructive" block data-testid="open-confirm" onClick={() => setConfirmOpen(true)}>
          {g.confirm}
        </Button>
      </div>

      <h3 className="mt-6 mb-2 text-label text-ink-2">{g.toasts}</h3>
      <div className="flex flex-wrap gap-2">
        <Button variant="secondary" data-testid="toast-plain" onClick={() => toast(g.toastSaved)}>
          {g.toastPlain}
        </Button>
        <Button
          variant="secondary"
          data-testid="toast-undo"
          onClick={() => toastUndo(g.setDeleted, () => toast(g.restored))}
        >
          {g.toastUndoBtn}
        </Button>
        <Button variant="secondary" data-testid="toast-error" onClick={() => toastError(g.fileError)}>
          {g.toastErrorBtn}
        </Button>
      </div>

      <Sheet open={kindOpen} onOpenChange={setKindOpen} title={g.setType} description={g.setTypeDesc}>
        <ListGroup insetDividers={false} className="-mx-4">
          {(['normal', 'warmup', 'drop', 'failure'] as SetKind[]).map((k) => (
            <ListRow
              key={k}
              icon={<SetKindBadge kind={k} number={3} />}
              label={c.setKinds[k]}
              selected={kind === k}
              onClick={() => {
                setKind(k)
                setKindOpen(false)
              }}
            />
          ))}
        </ListGroup>
      </Sheet>

      <Sheet
        open={editOpen}
        onOpenChange={setEditOpen}
        title={g.editSet}
        description={
          <>
            {g.editSetDesc} <Num value="80 × 8" />
          </>
        }
        footer={<SheetClose render={<Button size="lg" block icon={<CheckIcon weight="bold" />} />}>{g.saveSet}</SheetClose>}
      >
        <div className="flex flex-col gap-4 pt-1">
          <SegmentedControl
            label={g.setType}
            value={editKind}
            onValueChange={setEditKind}
            options={[
              { value: 'warmup', label: c.setKinds.warmup },
              { value: 'normal', label: c.setKinds.normal },
              { value: 'drop', label: c.setKinds.drop },
            ]}
          />
          <div>
            <p className="mb-2 text-label text-ink-2">{g.weight}</p>
            <Stepper label={g.weight} value={editKg} onValueChange={setEditKg} step={2.5} unit={c.kg} />
          </div>
          <div>
            <p className="mb-2 text-label text-ink-2">{g.reps}</p>
            <Stepper label={g.reps} value={editReps} onValueChange={setEditReps} step={1} max={50} />
          </div>
        </div>
      </Sheet>

      <Sheet
        open={noteOpen}
        onOpenChange={setNoteOpen}
        title={g.note}
        description={g.bench}
        keyboardAware
        footer={<SheetClose render={<Button size="lg" block />}>{g.saveNote}</SheetClose>}
      >
        <textarea
          rows={4}
          placeholder={g.notePlaceholder}
          className="w-full resize-none rounded-md border border-control bg-surface p-3 text-body text-ink focus-visible:outline-2"
        />
      </Sheet>

      <Sheet
        open={replaceOpen}
        onOpenChange={setReplaceOpen}
        title={g.replace}
        description={g.replaceDesc}
        snapPoints={['24rem', 1]}
      >
        <ListGroup title={g.alternatives} insetDividers={false} className="-mx-4">
          {[g.incline, g.dbBench, g.machine].map((name) => (
            <ListRow key={name} icon={<BarbellIcon />} label={name} onClick={() => setReplaceOpen(false)} />
          ))}
          <ListRow icon={<DotsThreeIcon weight="bold" />} label={g.more} onClick={() => setMoreOpen(true)} chevron />
        </ListGroup>
        <Sheet open={moreOpen} onOpenChange={setMoreOpen} title={g.more}>
          <ListGroup insetDividers={false} className="-mx-4">
            <ListRow icon={<PencilSimpleIcon />} label={g.openKeyboard} onClick={() => setMoreOpen(false)} />
            <ListRow icon={<TrashIcon />} label={g.toastUndoBtn} destructive onClick={() => setMoreOpen(false)} />
          </ListGroup>
        </Sheet>
      </Sheet>

      <ConfirmDialog
        open={confirmOpen}
        onOpenChange={setConfirmOpen}
        title={g.confirmTitle}
        description={g.confirmBody}
        confirmLabel={g.confirm}
        onConfirm={() => void toast(g.confirm)}
      />
    </Section>
  )
}
