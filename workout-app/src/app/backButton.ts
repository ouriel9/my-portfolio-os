/**
 * Android hardware/gesture back (Capacitor App plugin):
 *   1. close the top-most overlay (sheet, dialog, edit mode — see overlays.ts)
 *   2. else go back in in-app history
 *   3. else on Train → minimise the app; anywhere else (other root tab, deep link) → Train
 * No-op on the web (browser back is left alone); in dev, window.__formaBack() simulates a press.
 */
import { App as CapApp } from '@capacitor/app'
import { Capacitor } from '@capacitor/core'
import { navigate } from 'wouter/use-hash-location'
import { closeTopOverlay } from './overlays'
import { canGoBack } from './navigation'

const currentPath = () => '/' + location.hash.replace(/^#?\/?/, '').split('?')[0]

/** One back press. Returns what it did (used by tests through window.__formaBack in dev). */
export function handleBack(): 'overlay' | 'history' | 'minimize' | 'home' {
  if (closeTopOverlay()) return 'overlay'
  if (canGoBack()) {
    history.back()
    return 'history'
  }
  if (currentPath() === '/') {
    CapApp.minimizeApp().catch(() => undefined)
    return 'minimize'
  }
  navigate('/', { replace: true })
  return 'home'
}

export function initAndroidBack(): () => void {
  if (import.meta.env.DEV) (window as unknown as { __formaBack?: typeof handleBack }).__formaBack = handleBack
  let native = false
  try {
    native = Capacitor.isNativePlatform()
  } catch {
    native = false
  }
  if (!native) return () => undefined

  const handle = CapApp.addListener('backButton', () => void handleBack())
  return () => {
    handle.then((h) => h.remove()).catch(() => undefined)
  }
}
