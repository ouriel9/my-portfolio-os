/**
 * v3: the activity catalog's icon ids (`ActivityTypeDef.icon`, src/data/activities.ts) mapped to
 * components from the curated set. An unknown type shows the "other" icon (activityTypeOf).
 */
import type { Activity, ActivityTypeId } from '@/core/types'
import { activityDefOf, type ActivityIconId } from '@/data/activities'
import { PersonArmsSpreadIcon, PersonSimpleIcon, PersonSimpleRunIcon, SneakerMoveIcon, TennisBallIcon, type Icon } from '@/ui/icons'

export const ACTIVITY_ICONS: Readonly<Record<ActivityIconId, Icon>> = {
  PersonSimpleRun: PersonSimpleRunIcon,
  SneakerMove: SneakerMoveIcon,
  TennisBall: TennisBallIcon,
  PersonArmsSpread: PersonArmsSpreadIcon,
  PersonSimple: PersonSimpleIcon,
}

/** The icon component of an activity or a catalog type id. */
export const activityIcon = (a: Pick<Activity, 'type'> | ActivityTypeId): Icon => ACTIVITY_ICONS[activityDefOf(a).icon]
