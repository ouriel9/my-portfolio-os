/** TEMPORARY dev harness for the exercise-page contract panels. Deleted before hand-off. */
import '@/styles/index.css'
import { createRoot } from 'react-dom/client'
import { DirectionProvider } from '@base-ui/react/direction-provider'
import { Router, useRoute } from 'wouter'
import { useHashLocation } from 'wouter/use-hash-location'
import { applyDocumentLocale, isRTL, useL, useLocale } from '@/i18n'
import { IconContext } from '@/ui/icons'
import { MotionProvider } from '@/ui/motion'
import { Toaster } from '@/ui/Toaster'
import { PageHeader } from '@/ui/PageHeader'
import { useExercise } from '@/data/library'
import { ExerciseProgress } from '../components/ExerciseProgress'
import { ExerciseHistory } from '../components/ExerciseHistory'
import { ExerciseRecords } from '../components/ExerciseRecords'

applyDocumentLocale()

function Panel() {
  const [, params] = useRoute('/x/:id/:tab')
  const id = params?.id ?? 'barbell-bench-press'
  const tab = params?.tab ?? 'progress'
  const ex = useExercise(id)
  const { text } = useL()
  return (
    <div className="min-h-dvh bg-bg pb-16">
      <PageHeader title={text(ex?.name)} back />
      {tab === 'progress' && <ExerciseProgress exerciseId={id} />}
      {tab === 'history' && <ExerciseHistory exerciseId={id} />}
      {tab === 'records' && <ExerciseRecords exerciseId={id} />}
    </div>
  )
}

function Root() {
  const locale = useLocale()
  return (
    <DirectionProvider direction={isRTL(locale) ? 'rtl' : 'ltr'}>
      <MotionProvider>
        <IconContext.Provider value={{ size: 24, weight: 'regular', mirrored: false }}>
          <Router hook={useHashLocation}>
            <Panel />
          </Router>
          <Toaster />
        </IconContext.Provider>
      </MotionProvider>
    </DirectionProvider>
  )
}

createRoot(document.getElementById('root')!).render(<Root />)
