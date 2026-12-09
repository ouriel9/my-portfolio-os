/**
 * The service-worker update prompt (vite-plugin-pwa registerType 'prompt', wired in main.tsx).
 *
 * "Reload" (updateSW(true)) activates the waiting worker, and the new worker takes control of
 * EVERY open Spotter tab and window at once. Without an onNeedReload handler, vite-plugin-pwa
 * reloads all of them, dropping unsaved drafts in the others (a setup note, a set being edited,
 * a custom-exercise form). So only the tab where Reload was tapped reloads; the others say the
 * app was updated and let the user reload when it suits them.
 *
 *   const updateSW = registerSW({ ...updateHandlers({ applyUpdate: () => void updateSW(true), … }) })
 */
export type UpdatePromptKind = 'available' | 'applied'

export function updateHandlers({
  applyUpdate,
  reload,
  prompt,
}: {
  /** Ask the waiting worker to take over (registerSW's updateSW(true)). */
  applyUpdate: () => void
  reload: () => void
  /** Show the pinned prompt; its action calls `onReload`. */
  prompt: (kind: UpdatePromptKind, onReload: () => void) => void
}): { onNeedRefresh: () => void; onNeedReload: () => void } {
  let requested = false
  return {
    onNeedRefresh() {
      prompt('available', () => {
        requested = true
        applyUpdate()
      })
    },
    // The new worker now controls this tab.
    onNeedReload() {
      if (requested) reload()
      // Updated from another tab: this one keeps its state until the user reloads.
      else prompt('applied', reload)
    },
  }
}
