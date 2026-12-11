/**
 * Plates in the seven-across cells (the editor's day chips, the Train week strip) at large text
 * sizes. A plate is 1.75rem and grows with the text; the 7 cells across the screen do not. So
 * each cell is a size container (`CELL`), and below 2.25rem of cell width a plate shrinks with it:
 * square, never wider than the cell less 8px, its label one step smaller. At 100% text the cells
 * are 44 px and wider (360 px screen), so the plates keep their size; at 200% they fit their cells.
 * The classes carry a variant, so they come after a plate's own size classes (DayTag) and win.
 */
export const CELL = '@container'

export const NARROW_PLATE =
  '@max-[2.25rem]:aspect-square @max-[2.25rem]:h-auto @max-[2.25rem]:w-[min(1.75rem,calc(100cqi-8px))] @max-[2.25rem]:min-w-0 @max-[2.25rem]:px-0 @max-[2.25rem]:text-caption'

/** The same for an empty square mark (a rest day): `size-7` until the cell is narrow. */
export const NARROW_MARK = '@max-[2.25rem]:size-[min(1.75rem,calc(100cqi-8px))]'

/**
 * A day chip's name at large text: "Wed" no longer fits a 44 px cell from about 150% text, so
 * below 2.1rem of cell width the chip shows the one-letter form instead (as the Train strip does
 * at every size; the button's accessible name keeps the full day). Hebrew names are one letter
 * already. At 100% text the cells are 2.4rem and wider (320 px screen), so this never applies.
 */
export const WIDE_NAME = '@max-[2.1rem]:hidden'
export const NARROW_NAME = 'hidden @max-[2.1rem]:inline'
