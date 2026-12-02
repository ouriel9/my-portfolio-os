/**
 * Android hardware/gesture back (Capacitor App plugin):
 *   1. close the top-most overlay (sheet, dialog, edit mode — see overlays.ts)
 *   2. else go back in in-app history
 *   3. else on Train → minimise the app; anywhere else (other root tab, deep link) → Train
 * No-op on the web (browser back is left alone).
 */
import { App as CapApp } from '@capacitor/app'
import { Capacitor } from '@capacitor/core'
import { navigate } from 'wouter/use-hash-location'
import { closeTopOverlay } from './overlays'
import { canGoBack } from './navigation'

const currentPath = () => '/' + location.hash.replace(/^#?\/?/, '').split('?')[0]

export function initAndroidBack(): () => void {
  let native = false
  try {
    native = Capacitor.isNativePlatform()
  } catch {
    native = false
  }
  if (!native) return () => undefined

  const handle = CapApp.addListener('backButton', () => {
    if (closeTopOverlay()) return
    if (canGoBack()) {
      history.back()
      return
    }
    const path = currentPath()
    if (path === '/') {
      CapApp.minimizeApp().catch(() => undefined)
      return
    }
    navigate('/', { replace: true })
  })
  return () => {
    handle.then((h) => h.remove()).catch(() => undefined)
  }
}
