/**
 * Dev-only mount points for the exercises module's contract components, used by
 * screenshot / QA scripts (never imported by the app):
 *
 *   const h = await import('/src/features/exercises/dev/harness.tsx')
 *   h.mountPicker({ suggestedIds: ['incline-barbell-bench-press'], excludeIds: ['barbell-bench-press'] })
 *   h.mountTechniqueSheet('barbell-bench-press')
 *   h.mountCompactCues('cable-reverse-fly')       // focus-mode pieces: one-line setup, chips, 5 cues
 *   h.mountDetails('cable-reverse-fly', 'כיוון המכשיר')  // focus details: 5 cues, setup card under a section title
 */
import { useState, type ReactNode } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { DirectionProvider } from '@base-ui/react/direction-provider'
import { Router } from 'wouter'
import { useHashLocation } from 'wouter/use-hash-location'
import { isRTL, useLocale } from '@/i18n'
import { IconContext } from '@/ui/icons'
import { MotionProvider } from '@/ui/motion'
import { Section } from '@/ui/Section'
import { Sheet } from '@/ui/Sheet'
import { ExercisePickerSheet, type ExercisePickerSheetProps } from '../components/ExercisePickerSheet'
import { ExerciseTechnique } from '../components/ExerciseTechnique'
import { RichCues } from '../components/RichCues'
import { SetupCardView } from '../components/SetupCardView'

let root: Root | null = null

function Providers({ children }: { children: ReactNode }) {
  const locale = useLocale()
  return (
    <DirectionProvider direction={isRTL(locale) ? 'rtl' : 'ltr'}>
      <MotionProvider>
        <IconContext.Provider value={{ size: 24, weight: 'regular', mirrored: false }}>
          <Router hook={useHashLocation}>{children}</Router>
        </IconContext.Provider>
      </MotionProvider>
    </DirectionProvider>
  )
}

function mount(node: ReactNode) {
  let el = document.getElementById('ex-harness')
  if (!el) {
    el = document.createElement('div')
    el.id = 'ex-harness'
    document.body.appendChild(el)
  }
  root?.unmount()
  root = createRoot(el)
  root.render(<Providers>{node}</Providers>)
}

function PickerDemo(props: Partial<ExercisePickerSheetProps>) {
  const [open, setOpen] = useState(true)
  const [picked, setPicked] = useState<string | null>(null)
  return (
    <>
      <output id="ex-harness-picked">{picked}</output>
      <ExercisePickerSheet open={open} onOpenChange={setOpen} onPick={setPicked} {...props} />
    </>
  )
}

export function mountPicker(props: Partial<ExercisePickerSheetProps> = {}) {
  mount(<PickerDemo {...props} />)
}

function TechniqueSheetDemo({ id }: { id: string }) {
  const [open, setOpen] = useState(true)
  return (
    <Sheet open={open} onOpenChange={setOpen} title={id} fullHeight>
      <ExerciseTechnique exerciseId={id} compact />
    </Sheet>
  )
}

export function mountTechniqueSheet(id: string) {
  mount(<TechniqueSheetDemo id={id} />)
}

/** The compact variants as focus mode places them, on a plain page. */
export function mountCompactCues(id: string) {
  mount(
    <div id="ex-harness-compact" className="flex flex-col gap-6 bg-bg px-4 py-6">
      <SetupCardView exerciseId={id} compact editableMemo={false} className="text-body text-ink-2" />
      <SetupCardView exerciseId={id} compact />
      <RichCues exerciseId={id} compact limit={5} className="-mx-4" />
    </div>,
  )
}

/** The focus details screen's technique and setup sections (the setup card without its own heading). */
export function mountDetails(id: string, setupTitle = 'Setup') {
  mount(
    <div id="ex-harness-details" className="flex flex-col bg-bg py-6">
      <Section title="Technique" gutter={false}>
        <RichCues exerciseId={id} compact limit={5} />
      </Section>
      <Section title={setupTitle} gutter={false}>
        <SetupCardView exerciseId={id} heading={false} />
      </Section>
    </div>,
  )
}

export function unmount() {
  root?.unmount()
  root = null
}
