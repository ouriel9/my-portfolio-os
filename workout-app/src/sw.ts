/// <reference lib="webworker" />
import { precacheAndRoute, cleanupOutdatedCaches } from 'workbox-precaching'
declare const self: ServiceWorkerGlobalScope
precacheAndRoute(self.__WB_MANIFEST)
cleanupOutdatedCaches()

// registerType 'prompt': the page's "Reload" action (registerSW → updateSW(true)) asks the
// waiting worker to activate. It then controls every open tab; only the one that asked reloads
// (src/app/updatePrompt.ts), the others offer a reload.
self.addEventListener('message', (event) => {
  if (event.data && event.data.type === 'SKIP_WAITING') void self.skipWaiting()
})

// Tapping the web "Rest over" notification (tag 'forma-rest') returns to the workout.
self.addEventListener('notificationclick', (event) => {
  event.notification.close()
  const target = new URL('./#/workout', self.registration.scope).href
  event.waitUntil(
    (async () => {
      const wins = await self.clients.matchAll({ type: 'window', includeUncontrolled: true })
      for (const w of wins) {
        if ('focus' in w) {
          await w.focus()
          if ('navigate' in w && !w.url.includes('#/workout')) await w.navigate(target).catch(() => undefined)
          return
        }
      }
      await self.clients.openWindow(target)
    })(),
  )
})
