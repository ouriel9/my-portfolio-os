/**
 * Bootstrap: locale + theme before paint, persistent storage, open the database (or show
 * why it can't be), first-run seed, onboarding redirect, render, then the background syncs
 * that need the database (training-day reminders, a stale native workout session), native
 * chrome (status bar, splash) or the service worker.
 */
import '@/styles/index.css'
import { createRoot, type Root } from 'react-dom/client'
import { Capacitor } from '@capacitor/core'
import Dexie from 'dexie'
import { openDatabase } from '@/core/db'
import { getSettings } from '@/core/repo'
import { applyDocumentLocale, getLocale, isLocale, setLocale } from '@/i18n'
import App from '@/app/App'
import { shouldSkipOnboarding } from '@/app/onboardingGate'
import { ensureSeed } from '@/app/seed'
import { applyTheme } from '@/app/settings'
import { firstScreenReady } from '@/app/launch'
import { StorageUnavailable } from '@/app/StorageUnavailable'
import { shellStrings } from '@/app/strings'
import { updateHandlers } from '@/app/updatePrompt'
import { toast, toastError, toastPinned } from '@/ui/Toaster'
import { initRestTimerSync } from '@/features/timer/sync'
import { initReminders } from '@/native/reminders'

const native = (() => {
  try {
    return Capacitor.isNativePlatform()
  } catch {
    return false
  }
})()

/** Hex mirrors of --color-bg for native APIs that do not parse oklch(). Keep in sync with styles/index.css. */
const BG_HEX = { dark: '#100e0d', light: '#f8f6f5' } as const

applyDocumentLocale()
applyTheme()
// Rest timer: finish ticker, in-app cue, Android notification bridge, iOS/web fallbacks.
// Must run at startup so changes made from the notification while the app was dead are adopted.
initRestTimerSync()

void navigator.storage?.persist?.().catch(() => undefined)

// Logging writes are fire-and-forget (one tap must never wait on IndexedDB). If one fails
// (quota, a closed database), say so instead of letting the typed value vanish on reload.
const isStorageError = (e: unknown) =>
  e instanceof Dexie.DexieError || (typeof DOMException !== 'undefined' && e instanceof DOMException && e.name === 'QuotaExceededError')
let lastStorageError = 0
addEventListener('unhandledrejection', (ev) => {
  if (!isStorageError(ev.reason)) return
  console.error('storage write failed', ev.reason)
  if (Date.now() - lastStorageError < 8000) return
  lastStorageError = Date.now()
  const t = shellStrings[getLocale()]
  toastError(t.saveFailed, { duration: 10_000, action: { label: t.reload, onClick: () => location.reload() } })
})

async function bootstrap() {
  const root = createRoot(document.getElementById('root')!)

  // Storage first: with IndexedDB blocked (private mode, site data off) or stuck, every screen
  // would wait on it forever. Say what failed and how to fix it instead of showing skeletons.
  const { first, whenOpen } = openDatabase()
  let opened = await first
  if (!opened.ok) {
    console.error('storage unavailable', opened.reason, opened.error)
    showStorageError(root, opened.reason)
    if (opened.reason !== 'timeout') return
    // A late open (another tab let go of the database) still starts the app.
    opened = await whenOpen
    if (!opened.ok) return showStorageError(root, opened.reason)
  }

  try {
    // A slow database must not hold the first paint for long.
    await Promise.race([ensureSeed(), new Promise((r) => setTimeout(r, 1500))])
    const s = await Promise.race([getSettings(), new Promise<null>((r) => setTimeout(() => r(null), 500))])
    // The database is the source of truth for the language (D74): an install from before 3.2 whose
    // first paint guessed (no stored choice) takes the language it already had.
    if (s?.onboarded && isLocale(s.locale)) setLocale(s.locale)
    const path = '/' + location.hash.replace(/^#?\/?/, '')
    if (s && !s.onboarded && !shouldSkipOnboarding(path)) location.replace('#/onboarding')
  } catch (err) {
    console.error('bootstrap', err)
  }

  root.render(<App />)

  // Both need the open database. Reminders (a no-op on the web): the active program's training
  // days, kept in sync from now on. Android: a native workout session left running with no
  // workout open (one that ended while the app was not running) is stopped.
  initReminders()
  if (native) void import('@/app/nativeSession').then((m) => m.stopStaleWorkoutSession()).catch(() => undefined)

  if (native) setupNativeChrome()
  else registerServiceWorker()
}

function showStorageError(root: Root, reason: Parameters<typeof StorageUnavailable>[0]['reason']) {
  // Native: private browsing does not exist there, so every failure gets the generic copy.
  root.render(<StorageUnavailable reason={native && reason === 'blocked' ? 'failed' : reason} />)
  if (native) setupNativeChrome()
}

let nativeChrome = false
function setupNativeChrome() {
  if (nativeChrome) return
  nativeChrome = true
  void import('@capacitor/status-bar').then(({ StatusBar, Style }) => {
    const sync = () => {
      const dark = document.documentElement.dataset.theme !== 'light'
      StatusBar.setStyle({ style: dark ? Style.Dark : Style.Light }).catch(() => undefined)
      StatusBar.setBackgroundColor({ color: dark ? BG_HEX.dark : BG_HEX.light }).catch(() => undefined)
    }
    sync()
    new MutationObserver(sync).observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme'] })
  })
  // 3.2: the splash leaves once Today has its content (no frame of skeleton), at most LAUNCH_MAX_MS.
  void Promise.all([import('@capacitor/splash-screen'), firstScreenReady()]).then(([{ SplashScreen }]) => {
    requestAnimationFrame(() => SplashScreen.hide({ fadeOutDuration: 160 }).catch(() => undefined))
  })
}

function registerServiceWorker() {
  if (!import.meta.env.PROD || !('serviceWorker' in navigator)) return
  void import('virtual:pwa-register').then(({ registerSW }) => {
    const updateSW = registerSW({
      immediate: true,
      // Only the tab where "Reload" was tapped reloads; other open tabs are told and reload when the user wants.
      ...updateHandlers({
        applyUpdate: () => void updateSW(true),
        reload: () => location.reload(),
        prompt(kind, onReload) {
          const t = shellStrings[getLocale()]
          // Top, waits for the user, closes with "Not now": never over a bottom action or a sheet's footer.
          toastPinned(kind === 'available' ? t.updateAvailable : t.updateApplied, { label: t.reload, onClick: onReload }, { id: 'forma-update' })
        },
      }),
      onOfflineReady() {
        // First launch: not during onboarding (it would sit on the step bar); once, a moment after it ends.
        afterOnboarding(() => toast(shellStrings[getLocale()].offlineReady))
      },
    })
  })
}

const onOnboarding = () => /^#?\/?onboarding(\/|$)/.test(location.hash)

/** Runs `show` now, or 1.5 s after the user leaves onboarding. */
function afterOnboarding(show: () => void) {
  if (!onOnboarding()) return show()
  const onHash = () => {
    if (onOnboarding()) return
    removeEventListener('hashchange', onHash)
    setTimeout(show, 1500)
  }
  addEventListener('hashchange', onHash)
}

void bootstrap()
