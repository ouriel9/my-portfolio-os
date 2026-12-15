/**
 * The launch moment (3.2, requests §2). The native splash stays up until the first screen has its
 * content (Today marks it once its data is in), so the app opens straight onto Today instead of a
 * frame of skeleton; a launch onto any other screen hides it after `LAUNCH_MAX_MS` at the latest.
 */
export const LAUNCH_MAX_MS = 500

let ready: () => void = () => undefined
const firstScreen = new Promise<void>((resolve) => {
  ready = resolve
})

/** The first screen has drawn its content. Later calls do nothing. */
export function markFirstScreenReady() {
  ready()
}

/** Resolves when the first screen has its content, or after `LAUNCH_MAX_MS`. */
export function firstScreenReady(maxMs = LAUNCH_MAX_MS): Promise<void> {
  return Promise.race([firstScreen, new Promise<void>((resolve) => setTimeout(resolve, maxMs))])
}
