/**
 * What the workout card is shown as right now (V3-WORKOUT-UX §4.2, §4.21): the answer of the last
 * `refreshCard()` / `requestPermissions()` and every `'card'` event, for the Settings rows
 * ("Live Updates: On / Off / Not available"). In memory only; null until native has said.
 */
import { create } from 'zustand'
import type { LiveCard } from '@/native/workoutSession'

interface LiveCardState {
  liveCard: LiveCard | null
  set: (liveCard: LiveCard | null | undefined) => void
}

export const useLiveCard = create<LiveCardState>()((set) => ({
  liveCard: null,
  set: (liveCard) => {
    if (liveCard) set({ liveCard })
  },
}))

export const reportLiveCard = (liveCard: LiveCard | null | undefined) => useLiveCard.getState().set(liveCard)
