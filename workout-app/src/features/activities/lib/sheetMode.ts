/**
 * The "+" sheet's "Log | Start now" choice, remembered on this phone (V3-WORKOUT-UX §3.16): the
 * sheet opens on the last one picked. "Log" when nothing is stored or storage is blocked.
 */
export type SheetMode = 'log' | 'start'

export const SHEET_MODE_KEY = 'spotter.activitySheet.mode'

export const parseSheetMode = (v: unknown): SheetMode => (v === 'start' ? 'start' : 'log')

export function loadSheetMode(): SheetMode {
  try {
    return parseSheetMode(localStorage.getItem(SHEET_MODE_KEY))
  } catch {
    return 'log'
  }
}

export function saveSheetMode(mode: SheetMode): void {
  try {
    localStorage.setItem(SHEET_MODE_KEY, mode)
  } catch {
    /* private mode or blocked storage: the choice lasts for this visit */
  }
}
