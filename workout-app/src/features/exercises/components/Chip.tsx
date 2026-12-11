/**
 * The app's toggle chip moved to `@/ui/Chip` (shared by History, Tools and the exercise screens).
 * This path re-exports it so existing imports keep working.
 */
export { Chip, ChipGroup, CHIP_UNIT, type ChipProps } from '@/ui/Chip'
