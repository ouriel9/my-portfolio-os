/** 3.2.0 watch fields and rest display (requests §9, §15; DECISIONS D56, D57). */
import { describe, expect, it } from 'vitest'
import { restClock, restDisplayBits } from '@/features/timer/restDisplay'
import { withSettingsDefaults } from './repo'
import { DEFAULT_WATCH_FIELDS, moveWatchField, toggleWatchField, WATCH_FIELD_CODE, watchFieldCodes, watchFieldsOf } from './watchFields'

describe('watch fields', () => {
  it('defaults to the look before 3.2.0 plus the time; a stored list is cleaned', () => {
    expect(withSettingsDefaults({ id: 'app' }).watchFields).toEqual(['time', 'set', 'hr', 'sync'])
    expect(withSettingsDefaults({ id: 'app', watchFields: 'x' as never }).watchFields).toEqual([...DEFAULT_WATCH_FIELDS])
    expect(watchFieldsOf(['kcal', 'nope', 'kcal', 'hr', 3])).toEqual(['kcal', 'hr'])
    expect(watchFieldsOf([])).toEqual([]) // every field off stays off
  })

  it('codes match the watch (Ui.F_* in Ui.mc), in order', () => {
    expect(WATCH_FIELD_CODE).toEqual({ time: 1, hr: 2, zone: 3, set: 4, exercise: 5, elapsed: 6, kcal: 7, prev: 8, sync: 9 })
    expect(watchFieldCodes(['elapsed', 'time', 'hr'])).toEqual([6, 1, 2])
  })

  it('switches a field on at the end and off; moves among the ordered fields only', () => {
    expect(toggleWatchField(['time', 'set'], 'kcal', true)).toEqual(['time', 'set', 'kcal'])
    expect(toggleWatchField(['time', 'set', 'kcal'], 'set', false)).toEqual(['time', 'kcal'])
    // time and sync have places of their own: moving hr up skips over them
    expect(moveWatchField(['time', 'set', 'sync', 'hr'], 'hr', -1)).toEqual(['time', 'hr', 'sync', 'set'])
    expect(moveWatchField(['time', 'set', 'hr'], 'set', -1)).toEqual(['time', 'set', 'hr']) // first already
    expect(moveWatchField(['set', 'hr'], 'hr', 1)).toEqual(['set', 'hr']) // last already
  })
})

describe('rest display', () => {
  it('reads as before by default; settings are booleans', () => {
    const s = withSettingsDefaults({ id: 'app', restCountUp: 1 as never })
    expect([s.restCountUp, s.restShowTotal]).toEqual([false, false])
    expect(restDisplayBits(s)).toBe(0)
    expect(restDisplayBits({ restCountUp: true })).toBe(1)
    expect(restDisplayBits({ restShowTotal: true })).toBe(2)
    expect(restDisplayBits({ restCountUp: true, restShowTotal: true })).toBe(3)
  })

  it('counts down or up, with or without the length; overtime reads +m:ss alone', () => {
    expect(restClock(38, 120, {})).toEqual({ count: '0:38', total: '' })
    expect(restClock(38, 120, { restCountUp: true })).toEqual({ count: '1:22', total: '' })
    expect(restClock(38, 120, { restCountUp: true, restShowTotal: true })).toEqual({ count: '1:22', total: '2:00' })
    expect(restClock(38, 120, { restShowTotal: true })).toEqual({ count: '0:38', total: '2:00' })
    expect(restClock(-26, 120, { restCountUp: true, restShowTotal: true })).toEqual({ count: '+0:26', total: '' })
    expect(restClock(10, 3700, { restShowTotal: true }).total).toBe('1:01:40')
  })
})
