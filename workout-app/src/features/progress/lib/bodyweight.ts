import { dayKey } from '@/core/dates'
import type { BodyweightEntry } from '@/core/types'

/**
 * Synchronous "bodyweight on day t" lookup (same rule as repo.bodyweightAt: the latest
 * entry on or before that day, else the earliest entry, else null). Binary search.
 */
export function makeBodyweightAt(entries: BodyweightEntry[]): (t: number) => number | null {
  const sorted = [...entries].sort((a, b) => (a.day < b.day ? -1 : a.day > b.day ? 1 : 0))
  if (!sorted.length) return () => null
  return (t: number) => {
    const key = dayKey(t)
    let lo = 0
    let hi = sorted.length - 1
    let found = -1
    while (lo <= hi) {
      const mid = (lo + hi) >> 1
      if (sorted[mid].day <= key) {
        found = mid
        lo = mid + 1
      } else hi = mid - 1
    }
    return sorted[found >= 0 ? found : 0].kg
  }
}
