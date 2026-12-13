/**
 * The app's curated Phosphor icon set. Import icons from here, not from
 * '@phosphor-icons/react' directly, so the set stays small and consistent.
 *
 * Conventions (design-principles I1–I4)
 *  - weight="regular" beside 400 text, weight="bold" beside 600 text, weight="fill" = active/selected.
 *  - Colour comes from `currentColor` (text-ink / text-ink-2 …); never pass `color`.
 *  - Size: 24 by default (IconContext in App). 20 inside 44-px controls next to label text.
 *  - In RTL, mirror only directional glyphs (back/forward arrows, chevrons, "next", undo-arrows):
 *    wrap them in <DirIcon icon={CaretRightIcon} />. Never mirror clocks, timers, play/pause,
 *    checks, barbells/plates, charts or logos.
 *  - No emoji or Unicode glyphs as icons. Icon-only buttons go through <IconButton label=…>.
 *
 *   <DirIcon icon={CaretRightIcon} size={20} />   // chevron that points "forward" in both directions
 *   <BackIcon />                                  // back chevron: ← in LTR, → in RTL
 */
import { createElement } from 'react'
import { CaretLeftIcon, CaretRightIcon, type Icon, type IconProps } from '@phosphor-icons/react'
import { isRTL, useLocale } from '@/i18n'

export type { Icon, IconProps, IconWeight } from '@phosphor-icons/react'
export { IconContext } from '@phosphor-icons/react'

export {
  // Navigation (directional ones: wrap in DirIcon)
  CaretLeftIcon,
  CaretRightIcon,
  CaretDownIcon,
  CaretUpIcon,
  CaretUpDownIcon,
  ArrowLeftIcon,
  ArrowRightIcon,
  ArrowUpIcon,
  ArrowDownIcon,
  ArrowUpRightIcon,
  ArrowDownRightIcon,
  ArrowSquareOutIcon,
  ArrowCounterClockwiseIcon,
  ArrowClockwiseIcon,
  ArrowsDownUpIcon,
  // Tabs
  BarbellIcon,
  ClockCounterClockwiseIcon,
  ChartLineUpIcon,
  BookOpenTextIcon,
  // Actions
  PlusIcon,
  MinusIcon,
  XIcon,
  CheckIcon,
  CheckCircleIcon,
  CircleIcon,
  TrashIcon,
  PencilSimpleIcon,
  NotePencilIcon,
  NoteIcon,
  CopyIcon,
  ClipboardTextIcon,
  SwapIcon,
  ShuffleIcon,
  DotsThreeIcon,
  DotsThreeVerticalIcon,
  DotsSixVerticalIcon,
  MagnifyingGlassIcon,
  FunnelIcon,
  SortAscendingIcon,
  BackspaceIcon,
  ExportIcon,
  DownloadSimpleIcon,
  UploadSimpleIcon,
  ShareNetworkIcon,
  FloppyDiskIcon,
  LinkIcon,
  // Workout + timer (never mirrored)
  TimerIcon,
  ClockIcon,
  PlayIcon,
  PauseIcon,
  SkipForwardIcon,
  StopCircleIcon,
  RepeatIcon,
  FlagIcon,
  TargetIcon,
  TrophyIcon,
  LightningIcon,
  StackIcon,
  HashIcon,
  CubeIcon,
  PersonSimpleTaiChiIcon,
  // Data
  ChartLineIcon,
  ChartBarIcon,
  TrendUpIcon,
  TrendDownIcon,
  EqualsIcon,
  CalendarBlankIcon,
  ScalesIcon,
  RulerIcon,
  CalculatorIcon,
  // Settings + status
  GearIcon,
  SlidersHorizontalIcon,
  TranslateIcon,
  MoonIcon,
  SunIcon,
  BellIcon,
  WatchIcon,
  SpeakerHighIcon,
  SpeakerSlashIcon,
  VibrateIcon,
  HeadphonesIcon,
  CardsIcon,
  KeyboardIcon,
  InfoIcon,
  WarningCircleIcon,
  CloudCheckIcon,
  WifiSlashIcon,
  ArchiveIcon,
  EyeIcon,
  TagIcon,
  WrenchIcon,
  CircleNotchIcon,
  // v3 activities (features/activities/icons.ts maps the catalog's icon ids to these)
  PersonSimpleRunIcon,
  SneakerMoveIcon,
  TennisBallIcon,
  PersonArmsSpreadIcon,
  PersonSimpleIcon,
  // v3 activity form and Settings › Profile
  HeartbeatIcon,
  GaugeIcon,
  UserCircleIcon,
  // v3 workout screen (V3-WORKOUT-UX §3): heart-rate chip, end of a hold, the GO pill
  HeartIcon,
  StopIcon,
  HourglassMediumIcon,
} from '@phosphor-icons/react'

export interface DirIconProps extends IconProps {
  icon: Icon
}

/** Renders a directional icon mirrored in RTL (via Phosphor's `mirrored`). */
export function DirIcon({ icon, ...props }: DirIconProps) {
  const rtl = isRTL(useLocale())
  return createElement(icon, { ...props, mirrored: rtl })
}

/** "Back" chevron: points left in LTR, right in RTL. */
export function BackIcon(props: IconProps) {
  return createElement(DirIcon, { icon: CaretLeftIcon, ...props })
}

/** "Forward / open" chevron for list rows: points right in LTR, left in RTL. */
export function ForwardIcon(props: IconProps) {
  return createElement(DirIcon, { icon: CaretRightIcon, ...props })
}
