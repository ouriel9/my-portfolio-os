/**
 * Bootstrap: locale + theme before paint, persistent storage, first-run seed,
 * onboarding redirect, native chrome (status bar, splash), service worker, render.
 */
import '@/styles/index.css'
import { createRoot } from 'react-dom/client'
import { Capacitor } from '@capacitor/core'
import Dexie from 'dexie'
import { getSettings } from '@/core/repo'
import { applyDocumentLocale, getLocale } from '@/i18n'
import App from '@/app/App'
import { shouldSkipOnboarding } from '@/app/onboardingGate'
import { ensureSeed } from '@/app/seed'
import { applyTheme } from '@/app/settings'
import { shellStrings } from '@/app/strings'
import { toast, toastAction, toastError } from '@/ui/Toaster'
import { initRestTimerSync } from '@/features/timer/sync'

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
  try {
    // IndexedDB can be slow or blocked (private mode); never hold the first paint for long.
    await Promise.race([ensureSeed(), new Promise((r) => setTimeout(r, 1500))])
    const s = await Promise.race([getSettings(), new Promise<null>((r) => setTimeout(() => r(null), 500))])
    const path = '/' + location.hash.replace(/^#?\/?/, '')
    if (s && !s.onboarded && !shouldSkipOnboarding(path)) location.replace('#/onboarding')
  } catch (err) {
    console.error('bootstrap', err)
  }

  createRoot(document.getElementById('root')!).render(<App />)

  if (native) setupNativeChrome()
  else registerServiceWorker()
}

function setupNativeChrome() {
  void import('@capacitor/status-bar').then(({ StatusBar, Style }) => {
    const sync = () => {
      const dark = document.documentElement.dataset.theme !== 'light'
      StatusBar.setStyle({ style: dark ? Style.Dark : Style.Light }).catch(() => undefined)
      StatusBar.setBackgroundColor({ color: dark ? BG_HEX.dark : BG_HEX.light }).catch(() => undefined)
    }
    sync()
    new MutationObserver(sync).observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme'] })
  })
  void import('@capacitor/splash-screen').then(({ SplashScreen }) => {
    requestAnimationFrame(() => SplashScreen.hide({ fadeOutDuration: 160 }).catch(() => undefined))
  })
}

function registerServiceWorker() {
  if (!import.meta.env.PROD || !('serviceWorker' in navigator)) return
  void import('virtual:pwa-register').then(({ registerSW }) => {
    const updateSW = registerSW({
      immediate: true,
      onNeedRefresh() {
        const t = shellStrings[getLocale()]
        toastAction(t.updateAvailable, { label: t.reload, onClick: () => void updateSW(true) }, {
          duration: Number.POSITIVE_INFINITY,
        })
      },
      onOfflineReady() {
        toast(shellStrings[getLocale()].offlineReady)
      },
    })
  })
}

void bootstrap()
