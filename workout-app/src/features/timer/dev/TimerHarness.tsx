/**
 * DEV ONLY: renders RestDock over a stand-in workout screen, or the settings section, for
 * screenshot review while the real workout/settings screens are being built.
 * Mounted by /timer-dev.html?lang=he|en&theme=dark|light&view=dock|settings (temporary file).
 */
import '@/styles/index.css'
import { createRoot } from 'react-dom/client'
import { DirectionProvider } from '@base-ui/react/direction-provider'
import { applyDocumentLocale, isRTL, setLocale, useLocale } from '@/i18n'
import { PageHeader } from '@/ui'
import { IconContext } from '@/ui/icons'
import { MotionProvider } from '@/ui/motion'
import { Toaster } from '@/ui/Toaster'
import { RestDock } from '../RestDock'
import { TimerSettingsSection } from '../TimerSettingsSection'
import { initRestTimerSync } from '../sync'

const q = new URLSearchParams(location.search)
const lang = q.get('lang') === 'en' ? 'en' : q.get('lang') === 'fr' ? 'fr' : 'he'
const theme = q.get('theme') === 'light' ? 'light' : 'dark'
const view = q.get('view') ?? 'dock'
setLocale(lang)
applyDocumentLocale(lang)
document.documentElement.dataset.theme = theme
document.documentElement.style.colorScheme = theme
initRestTimerSync()

const rows = {
  he: ['לחיצת חזה במוט', 'סט 1 · 80 ק״ג × 8', 'סט 2 · 80 ק״ג × 8', 'סט 3 · 80 ק״ג × 8', 'לחיצת חזה בשיפוע שלילי', 'סט 1 · 70 ק״ג × 10'],
  en: ['Barbell bench press', 'Set 1 · 80 kg × 8', 'Set 2 · 80 kg × 8', 'Set 3 · 80 kg × 8', 'Decline bench press', 'Set 1 · 70 kg × 10'],
  fr: ['Développé couché à la barre', 'Série 1 · 80 kg × 8', 'Série 2 · 80 kg × 8', 'Série 3 · 80 kg × 8', 'Développé décliné à la barre', 'Série 1 · 70 kg × 10'],
}

function Harness() {
  const l = useLocale()
  return (
    <DirectionProvider direction={isRTL(l) ? 'rtl' : 'ltr'}>
      <MotionProvider>
        <IconContext.Provider value={{ size: 24, weight: 'regular', mirrored: false }}>
          <div className="min-h-dvh bg-bg">
            {view === 'settings' ? (
              <>
                <PageHeader title={{ he: 'הגדרות', en: 'Settings', fr: 'Paramètres' }[l]} />
                <div className="pb-12">
                  <TimerSettingsSection />
                </div>
              </>
            ) : (
              <>
                <PageHeader title={{ he: 'אימון A', en: 'Workout A', fr: 'Séance A' }[l]} />
                <ul className="flex flex-col px-4 pb-[calc(var(--rest-dock-h,0px)+1.5rem)]">
                  {rows[l].map((r, i) => (
                    <li key={i} className="border-b border-line py-4 text-body text-ink">
                      {r}
                    </li>
                  ))}
                </ul>
                <RestDock />
              </>
            )}
          </div>
          <Toaster />
        </IconContext.Provider>
      </MotionProvider>
    </DirectionProvider>
  )
}

createRoot(document.getElementById('root')!).render(<Harness />)
