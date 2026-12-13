/**
 * App start: a native workout session (the ongoing notification, the music buttons, the watch)
 * still running although no workout is open is stopped. It happens when a workout ended while
 * the JS was not running: the app was killed mid-workout and the data changed since (Android
 * backup restore, "Delete all data" in another build). Every in-app finish / discard already
 * stops it. A no-op on the web and when nothing runs natively.
 */
import { getActiveSession } from '@/core/repo'
import { getWorkoutSession } from '@/native/workoutSession'

export async function stopStaleWorkoutSession(): Promise<boolean> {
  const bridge = getWorkoutSession()
  if (!bridge.available) return false
  try {
    if (await getActiveSession()) return false
    await bridge.stop()
    return true
  } catch {
    return false
  }
}
