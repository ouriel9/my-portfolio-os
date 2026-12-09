/**
 * The reserved Android id blocks (notificationIds.ts, V2-CONTRACTS §6) hold in the code: every
 * notification id / request code literal in the Java sources sits in its owner's block, and the
 * TS users (reminders, the iOS rest timer) use their own.
 */
import { describe, expect, it } from 'vitest'
import { isReminderId, REMINDER_ID_BASE, REMINDER_ID_COUNT, reminderIds } from '@/native/reminders'
import { inBlock, IOS_REST_NOTIFICATION_ID, NOTIFICATION_ID_BLOCKS, type IdBlockName } from './notificationIds'

const JAVA = import.meta.glob<string>('../../android/app/src/main/java/**/*.java', { query: '?raw', import: 'default', eager: true })

/** Whole-number 7xxx literals (not "0.7152"): notification ids and request codes all live in 7000–7999. */
const literals = (text: string) => [...text.matchAll(/(?<![\d.])7\d{3}(?![\d.])/g)].map((m) => Number(m[0]))

/** Which block a Java file draws from: the rest timer's own classes, or the live workout session. */
const ownerOf = (file: string): IdBlockName => (/^RestTimer/.test(file) ? 'restTimer' : 'workoutSession')

describe('reserved notification ids and request codes', () => {
  it('the blocks do not overlap', () => {
    const blocks = Object.values(NOTIFICATION_ID_BLOCKS).sort((a, b) => a.from - b.from)
    for (let i = 1; i < blocks.length; i++) expect(blocks[i].from).toBeGreaterThan(blocks[i - 1].to)
  })

  it('every 7xxx id or request code in the Android sources sits in its owner’s block', () => {
    const files = Object.entries(JAVA).map(([path, text]) => [path.split('/').pop()!, text] as const)
    expect(files.some(([f]) => f === 'RestTimerNotifications.java')).toBe(true)
    expect(files.some(([f]) => f === 'WorkoutNotifications.java')).toBe(true)
    const found = files.flatMap(([file, text]) => literals(text).map((n) => ({ file, n, block: ownerOf(file) })))
    expect(found.length).toBeGreaterThan(10)
    const outside = found.filter(({ n, block }) => !inBlock(NOTIFICATION_ID_BLOCKS[block], n))
    expect(outside).toEqual([])
    // The known anchors.
    expect(found).toContainEqual({ file: 'RestTimerNotifications.java', n: 7302, block: 'restTimer' })
    expect(found).toContainEqual({ file: 'WorkoutNotifications.java', n: 7401, block: 'workoutSession' })
    expect(found).toContainEqual({ file: 'WorkoutNotifications.java', n: 7406, block: 'workoutSession' })
  })

  it('training-day reminders use exactly their block', () => {
    const { from, to } = NOTIFICATION_ID_BLOCKS.reminders
    expect(REMINDER_ID_BASE).toBe(from)
    expect(REMINDER_ID_BASE + REMINDER_ID_COUNT - 1).toBe(to)
    expect(reminderIds().every((id) => inBlock(NOTIFICATION_ID_BLOCKS.reminders, id) && isReminderId(id))).toBe(true)
  })

  it('the iOS rest-timer notification is the rest timer’s countdown id', () => {
    expect(inBlock(NOTIFICATION_ID_BLOCKS.restTimer, IOS_REST_NOTIFICATION_ID)).toBe(true)
    expect(IOS_REST_NOTIFICATION_ID).toBe(7301)
  })
})
