/**
 * Reserved Android notification ids and PendingIntent request codes (docs/V2-CONTRACTS.md §6).
 * Each owner picks ids AND request codes from its own block only:
 *  - a notification posted with the id of another one replaces it (`notify(id)`);
 *  - two `PendingIntent`s with the same request code and an equal intent (extras are ignored by
 *    `filterEquals`) are ONE intent: one cancels or rewrites the other. The local-notifications
 *    plugin builds a reminder's tap intent with the reminder id as its request code and the same
 *    launcher intent the native notifications use, so the blocks must not share a number at all.
 * `notificationIds.test.ts` reads every Java source and the TS users and fails on a number
 * outside its owner's block.
 */
export interface IdBlock {
  /** First and last number of the block (inclusive). */
  from: number
  to: number
}

export const NOTIFICATION_ID_BLOCKS = {
  /** Rest timer: RestTimerNotifications.java (ids 7301 countdown, 7302 finished; request codes 7310–7318: 7317 resume, 7318 +30 s on the OVER alert) and the iOS fallback (features/timer/sync.ts: 7301). */
  restTimer: { from: 7300, to: 7319 },
  /** Live workout session: WorkoutNotifications / WorkoutCopy / WorkoutSession / LiveActivityNotifications.java (ids 7401 card, 7404 live activity, 7405 its check, 7406 the service's placeholder for a start that raced the save; request codes 7420–7451). */
  workoutSession: { from: 7400, to: 7499 },
  /** Training-day reminders (src/native/reminders.ts): notification ids and the plugin's tap request codes, one per day. */
  reminders: { from: 7600, to: 7631 },
} as const satisfies Record<string, IdBlock>

export type IdBlockName = keyof typeof NOTIFICATION_ID_BLOCKS

export const inBlock = (block: IdBlock, n: number) => n >= block.from && n <= block.to

/** The iOS rest-timer notification (local notifications): the rest timer's countdown id. */
export const IOS_REST_NOTIFICATION_ID = 7301
