/**
 * /onboarding — first run: language → units → program → rest-timer alerts.
 * One question per screen, sensible answers preselected (four taps to finish),
 * big targets, progress at the top, back at the top start (and Android back).
 * Language and units apply the moment they are picked; the program choice is
 * applied once, at the end (programChoice.ts).
 */
import { Fragment, useEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import { flushSync } from 'react-dom'
import { useLocation } from 'wouter'
import { useOverlay } from '@/app/overlays'
import { ensureSeed } from '@/app/seed'
import { setSettings, useSettings } from '@/app/settings'
import type { Units } from '@/core/types'
import { getBuiltinExercise } from '@/data/library'
import { DEFAULT_TEMPLATE_ID, TEMPLATES } from '@/data/programs'
import { BidiText } from '@/features/exercises/components/BidiText'
import { defaultSetupKg } from '@/features/tools/plates'
import { useTimerPermissions } from '@/features/timer/useTimerPermissions'
import { dirOf, getLocale, isRTL, LANGUAGE_NAMES, LOCALES, useLocale, useStrings } from '@/i18n'
import { select, success } from '@/native/haptics'
import { Button } from '@/ui/Button'
import { cn } from '@/ui/cn'
import { DayTag } from '@/ui/DayTag'
import { IconButton } from '@/ui/IconButton'
import { BackIcon, CheckIcon } from '@/ui/icons'
import { AnimatePresence, exit, m, spring } from '@/ui/motion'
import { useStickyActionInset, useTopBarInset } from '@/ui/useStickyActionInset'
import { applyProgramChoice, type ProgramChoice } from './programChoice'
import { onboardingStrings } from './strings'

const STEPS = 4

export default function OnboardingPage() {
  const t = useStrings(onboardingStrings)
  const locale = useLocale()
  const settings = useSettings()
  const [, navigate] = useLocation()
  const [step, setStep] = useState(0)
  const [dir, setDir] = useState<1 | -1>(1)
  const [program, setProgram] = useState<ProgramChoice>(DEFAULT_TEMPLATE_ID)
  const [busy, setBusy] = useState(false)
  const [finished, setFinished] = useState(false)
  const headingRef = useRef<HTMLHeadingElement>(null)
  const topBar = useRef<HTMLDivElement>(null)
  useTopBarInset(topBar)

  // After "Delete all data" the database is empty: put the A/B program back so step 3 can preview it.
  useEffect(() => {
    void ensureSeed()
  }, [])

  const go = (next: number) => {
    setDir(next > step ? 1 : -1)
    setStep(next)
    window.scrollTo(0, 0)
  }
  // Back steps through the questions; once finished there is no step to go back to.
  useOverlay(step > 0 && !finished, () => go(step - 1))
  useEffect(() => {
    headingRef.current?.focus({ preventScroll: true })
  }, [step])

  const finish = async () => {
    if (busy) return
    setBusy(true)
    try {
      await applyProgramChoice(program, getLocale())
    } catch (e) {
      console.error('onboarding: program', e)
    }
    await setSettings({ onboarded: true })
    success()
    // Drop the back-step layer BEFORE leaving: otherwise, while Train's chunk loads, the layer
    // (still mounted) gets a history entry over Train that is popped again a moment later, and
    // a reload or deep link in that moment lands on a stale entry.
    flushSync(() => setFinished(true))
    navigate('/', { replace: true })
  }

  const alerts = useAlerts(() => void finish())
  const offset = 16 * dir * (isRTL(locale) ? -1 : 1)

  return (
    // overflow-x: clip (not hidden: the sticky progress bar keeps working) stops the ±16 px step
    // slide-in from making the page pan sideways while it animates.
    <div className="flex min-h-dvh flex-col overflow-x-clip">
      <div ref={topBar} className="sticky top-0 z-sticky bg-bg pt-safe">
        <div className="flex h-12 items-center gap-2 px-1">
          <IconButton
            label={t.back}
            icon={<BackIcon />}
            onClick={() => go(step - 1)}
            className={cn(step === 0 && 'invisible')}
            aria-hidden={step === 0 || undefined}
            tabIndex={step === 0 ? -1 : undefined}
          />
          <Progress step={step} label={t.step(step + 1, STEPS)} />
          <span className="w-11 shrink-0" aria-hidden />
        </div>
      </div>

      <AnimatePresence initial={false} mode="wait">
        <m.div
          key={step}
          initial={{ opacity: 0, x: offset }}
          animate={{ opacity: 1, x: 0, transition: spring.moderate }}
          exit={{ opacity: 0, transition: exit.fast }}
          className="flex flex-1 flex-col"
        >
          {step === 0 && (
            <Step
              title={t.languageTitle}
              subtitle={LOCALES.filter((l) => l !== locale).map((l, i) => (
                <Fragment key={l}>
                  {i > 0 && ' · '}
                  <span lang={l} dir={dirOf(l)}>
                    {onboardingStrings[l].languageTitle}
                  </span>
                </Fragment>
              ))}
              headingRef={headingRef}
              intro={<Brand />}
            >
              <Options label={t.languageTitle}>
                {LOCALES.map((l) => (
                  <Option
                    key={l}
                    selected={settings.locale === l}
                    onSelect={() => void setSettings({ locale: l })}
                    label={
                      <span lang={l} dir={dirOf(l)}>
                        {LANGUAGE_NAMES[l]}
                      </span>
                    }
                  />
                ))}
              </Options>
            </Step>
          )}

          {step === 1 && (
            <Step title={t.unitsTitle} subtitle={t.unitsBody} headingRef={headingRef}>
              <Options label={t.unitsTitle}>
                {(['kg', 'lb'] as Units[]).map((u) => (
                  <Option
                    key={u}
                    selected={settings.units === u}
                    onSelect={() => {
                      if (u !== settings.units) void setSettings({ units: u, ...defaultSetupKg(u) })
                    }}
                    label={u === 'kg' ? t.kg : t.lb}
                    detail={u === 'kg' ? t.kgShort : t.lbShort}
                  />
                ))}
              </Options>
            </Step>
          )}

          {step === 2 && (
            <Step title={t.programTitle} subtitle={t.programBody} headingRef={headingRef}>
              <ProgramOptions value={program} onChange={setProgram} />
            </Step>
          )}

          {step === 3 && (
            <Step title={t.alertsTitle} subtitle={t.alertsBody} headingRef={headingRef}>
              <AlertsNote alerts={alerts} />
              {/* Only while the choice is still open: a blocked or unsupported browser can't be fixed in Settings. */}
              {alerts.status === 'prompt' && <p className="mt-4 px-4 text-caption text-ink-2">{t.alertsLater}</p>}
            </Step>
          )}
        </m.div>
      </AnimatePresence>

      <Footer>
        {step < 3 ? (
          <Button size="lg" block onClick={() => go(step + 1)}>
            {t.continue}
          </Button>
        ) : alerts.canAsk ? (
          <>
            <Button size="lg" block loading={busy} onClick={() => void alerts.request()}>
              {t.enableAlerts}
            </Button>
            <Button variant="ghost" block disabled={busy} onClick={() => void finish()}>
              {t.notNow}
            </Button>
          </>
        ) : (
          <Button size="lg" block loading={busy} onClick={() => void finish()}>
            {t.finish}
          </Button>
        )}
      </Footer>
    </div>
  )
}

/* ───────────────────────── Pieces ───────────────────────── */

function Progress({ step, label }: { step: number; label: string }) {
  return (
    <div className="flex flex-1 items-center gap-1.5" role="progressbar" aria-label={label} aria-valuemin={1} aria-valuemax={STEPS} aria-valuenow={step + 1}>
      {Array.from({ length: STEPS }, (_, i) => (
        <span
          key={i}
          aria-hidden
          className={cn('h-1 flex-1 rounded-full transition-colors duration-moderate', i <= step ? 'bg-ink' : 'bg-line')}
        />
      ))}
    </div>
  )
}

/**
 * First screen identity: the wordmark and one quiet line, static (no motion, no
 * illustration). The name is a wordmark, so it stays Latin and LTR in Hebrew too.
 * Like a logo it does not grow past 56 px with the text size, and at large text the
 * line under it gives way (container query in rem), so the language choice stays
 * on the first screen.
 */
function Brand() {
  const t = useStrings(onboardingStrings)
  return (
    <div className="@container mb-[min(2.5rem,48px)]">
      <p
        lang="en"
        dir="ltr"
        translate="no"
        className="w-fit font-condensed text-[min(3.5rem,56px)] font-bold leading-none tracking-tight text-ink"
      >
        Spotter
      </p>
      <p className="mt-2 hidden max-w-[44ch] text-body text-ink-2 @[17rem]:block">{t.tagline}</p>
    </div>
  )
}

function Step({
  title,
  subtitle,
  headingRef,
  intro,
  children,
}: {
  title: ReactNode
  subtitle?: ReactNode
  headingRef: React.RefObject<HTMLHeadingElement | null>
  /** Above the question (the first step's wordmark). */
  intro?: ReactNode
  children: ReactNode
}) {
  return (
    <section className="flex flex-1 flex-col pb-40">
      <div className="px-4 pb-8 pt-8">
        {intro}
        <h1 ref={headingRef} tabIndex={-1} className="text-screen-title font-condensed text-ink outline-none">
          {title}
        </h1>
        {subtitle && <p className="mt-2 max-w-[40ch] text-body text-ink-2">{subtitle}</p>}
      </div>
      {children}
    </section>
  )
}

function Footer({ children }: { children: ReactNode }) {
  const bar = useRef<HTMLDivElement>(null)
  useStickyActionInset(bar)
  return (
    <div
      ref={bar}
      className="fixed inset-x-0 bottom-0 z-sticky mx-auto flex max-w-xl flex-col gap-2 bg-bg px-4 pb-[calc(1rem+var(--safe-bottom))] pt-3"
    >
      {children}
    </div>
  )
}

function Options({ label, children }: { label: string; children: ReactNode }) {
  return (
    <ul role="radiogroup" aria-label={label} className="border-y border-line">
      {children}
    </ul>
  )
}

function Option({
  selected,
  onSelect,
  label,
  detail,
  description,
  children,
}: {
  selected: boolean
  onSelect: () => void
  label: ReactNode
  detail?: ReactNode
  description?: ReactNode
  children?: ReactNode
}) {
  return (
    <li className="border-b border-line last:border-b-0">
      <button
        type="button"
        role="radio"
        aria-checked={selected}
        onClick={() => {
          if (!selected) select()
          onSelect()
        }}
        className="flex min-h-16 w-full items-center gap-3 px-4 py-3 text-start outline-offset-[-2px] transition-colors duration-fast active:bg-press"
      >
        <span className="flex min-w-0 flex-1 flex-col gap-0.5">
          <span className="text-title text-ink">{label}</span>
          {description && <span className="text-body text-ink-2">{description}</span>}
        </span>
        {detail != null && <span className="shrink-0 text-body text-ink-2">{detail}</span>}
        <Radio on={selected} />
      </button>
      {selected && children}
    </li>
  )
}

function Radio({ on }: { on: boolean }) {
  return (
    <span
      aria-hidden
      className={cn(
        'grid size-6 shrink-0 place-items-center rounded-full border-2 transition-colors duration-fast',
        on ? 'border-primary bg-primary text-on-primary' : 'border-control',
      )}
    >
      {on && <CheckIcon weight="bold" className="size-3.5" />}
    </span>
  )
}

function ProgramOptions({ value, onChange }: { value: ProgramChoice; onChange: (v: ProgramChoice) => void }) {
  const t = useStrings(onboardingStrings)
  const locale = useLocale()
  // Build each template once per language for the preview (build() mints ids).
  const built = useMemo(() => new Map(TEMPLATES.map((tpl) => [tpl.id, tpl.build(locale)])), [locale])
  const [namesOpen, setNamesOpen] = useState(false)
  return (
    <Options label={t.programTitle}>
      {TEMPLATES.map((tpl) => {
        const p = built.get(tpl.id)!
        const selected = value === tpl.id
        return (
          <Option
            key={tpl.id}
            selected={selected}
            onSelect={() => onChange(tpl.id)}
            label={tpl.name[locale]}
            detail={tpl.name[locale].includes(tpl.split) ? undefined : <bdi dir="ltr">{tpl.split}</bdi>}
            description={selected ? undefined : tpl.description[locale]}
          >
            <div className="flex flex-col gap-4 px-4 pb-4">
              <p className="text-body text-ink-2">{tpl.description[locale]}</p>
              {/* Each workout as its focus and a count; the names wait behind one expander (V3-WORKOUT-UX §3.16). */}
              {p.workouts.map((w, i) => (
                <div key={w.id} className="flex gap-3">
                  <DayTag index={i} label={w.name} size="md" className="mt-0.5" />
                  <div className="flex min-w-0 flex-col">
                    <span className="text-label text-ink">{w.focus}</span>
                    {namesOpen ? (
                      <span className="text-caption text-ink-2">
                        {w.exercises.map((e, i) => (
                          <Fragment key={e.id}>
                            {i > 0 && ' · '}
                            <BidiText text={getBuiltinExercise(e.exerciseId)?.name[locale] ?? e.exerciseId} />
                          </Fragment>
                        ))}
                      </span>
                    ) : (
                      <span className="text-caption text-ink-2">{t.exercises(w.exercises.length)}</span>
                    )}
                  </div>
                </div>
              ))}
              <Button variant="ghost" size="md" aria-expanded={namesOpen} className="-ms-3 -mt-2 self-start" onClick={() => setNamesOpen((o) => !o)}>
                {namesOpen ? t.hideExercises : t.showExercises}
              </Button>
            </div>
          </Option>
        )
      })}
      <Option
        selected={value === 'none'}
        onSelect={() => onChange('none')}
        label={t.buildOwn}
        description={t.buildOwnBody}
      />
    </Options>
  )
}

/** Step 4 state: permission status from the timer module, asked once from a tap. */
function useAlerts(onGranted: () => void) {
  const perms = useTimerPermissions()
  const [asked, setAsked] = useState(false)
  const status = perms.notifications
  useEffect(() => {
    if (asked && status === 'granted') onGranted()
  }, [asked, status])
  return {
    status,
    asked,
    platform: perms.platform,
    canAsk: (status === 'prompt' || (status === 'denied' && perms.platform === 'android')) && !(asked && status === 'denied'),
    request: async () => {
      await perms.request()
      setAsked(true)
    },
  }
}

function AlertsNote({ alerts }: { alerts: ReturnType<typeof useAlerts> }) {
  const t = useStrings(onboardingStrings)
  const { status } = alerts
  const note =
    status === 'granted' ? t.alertsOn : status === 'denied' ? (alerts.platform === 'web' ? t.alertsDeniedWeb : t.alertsDenied) : status === 'unsupported' ? t.alertsUnsupported : null
  if (!note) return null
  return (
    <p role="status" className="flex items-start gap-2 px-4 text-body text-ink">
      {status === 'granted' && <CheckIcon aria-hidden weight="bold" className="mt-1 size-5 shrink-0" />}
      {note}
    </p>
  )
}
