// @vitest-environment jsdom
/**
 * Tennis on the watch on the phone's screens (design §5.7): one `ScoreText` for every score (an LTR
 * isolate with one token per set), the per-set rows only while the score is the watch's own, points
 * won, the format; and the effort from heart rate of a watch match (D35 works unchanged).
 */
import { act } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { afterEach, describe, expect, it } from 'vitest'
import { db } from '@/core/db'
import { updateSettings } from '@/core/repo'
import { formatFromArray, parseSummary, tennisFromSummary } from '@/core/tennisScore'
import { tennisGolden } from '@/core/__fixtures__/tennisGolden'
import type { Activity, TennisSetRow } from '@/core/types'
import { drainWatchMetrics } from '@/features/focus/watchSync'
import type { HrEffortResult } from '@/core/hrEffort'
import { webWatchMetrics, type WatchMetricsBridge, type WatchMetricsRead } from '@/native/watchMetrics'
import { activityStrings } from '../strings'
import { syncTennisWatch } from '../tennisWatchSyncer'
import { useHrEfforts } from '../useHrEffort'
import { ScoreText, setText } from './ScoreText'
import { formatFacts, tennisRows } from './TennisDetail'

;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true

const G = tennisGolden()
const golden = () => tennisFromSummary(parseSummary(G.summary)!)

let root: Root | null = null
async function show(node: React.ReactNode) {
  const host = document.createElement('div')
  document.body.appendChild(host)
  root = createRoot(host)
  await act(async () => {
    root!.render(node)
  })
  return host
}
afterEach(async () => {
  await act(async () => root?.unmount())
  root = null
  document.body.innerHTML = ''
})

describe('ScoreText', () => {
  it('one LTR isolate, a token per set, en dashes', async () => {
    const host = await show(<ScoreText score="6-4 3-6 10-8" />)
    const bdi = host.querySelector('bdi')!
    expect(bdi.getAttribute('dir')).toBe('ltr')
    expect([...bdi.querySelectorAll('[data-score-token]')].map((x) => x.textContent)).toEqual(['6–4', '3–6', '10–8'])
    expect(bdi.textContent).toBe('6–4 3–6 10–8')
  })

  it('a typed score keeps its sets; a tiebreak set reads "7–6 (5)" in its row', async () => {
    const host = await show(<ScoreText score=" 7-6(5)  6 - 3 " />)
    expect([...host.querySelectorAll('[data-score-token]')].map((x) => x.textContent)).toEqual(['7–6(5)', '6–3'])
    expect(setText([7, 6, 7, 5, 1] as TennisSetRow)).toBe('7–6 (5)')
    expect(setText([1, 0, 10, 8, 2] as TennisSetRow)).toBe('10–8')
    expect(setText([3, 2, 0, 0, 3] as TennisSetRow)).toBe('3–2')
  })
})

describe('tennisRows', () => {
  const rowsOf = (tennis: Activity['tennis'], locale: 'en' | 'he') => tennisRows({ tennis }, activityStrings[locale])

  it('en: a row per set (the match tiebreak named), points won, the format', async () => {
    const rows = rowsOf(golden(), 'en')
    expect(rows.map((r) => r.label)).toEqual(['Set 1', 'Set 2', 'Match tiebreak', 'Points won', 'Format'])
    const host = await show(
      <ul>
        {rows.map((r) => (
          <li key={r.label} data-label={r.label}>
            {r.detail}
            {r.description}
          </li>
        ))}
      </ul>,
    )
    const text = (label: string) => host.querySelector(`[data-label="${label}"]`)!.textContent
    expect(text('Set 1')).toBe('6–4')
    expect(text('Match tiebreak')).toBe('10–8')
    expect(text('Points won')).toBe('78 of 143 (55%)')
    expect(formatFacts(formatFromArray(G.fmt)!, activityStrings.en)).toEqual(['Best of 3', 'Ad', 'Tiebreak at 6–6', 'Match tiebreak to 10'])
  })

  it('he: the same rows in Hebrew', () => {
    const rows = rowsOf(golden(), 'he')
    expect(rows.map((r) => r.label)).toEqual(['מערכה 1', 'מערכה 2', 'שובר שוויון מכריע', 'נקודות שזכיתי', 'פורמט'])
    expect(formatFacts(formatFromArray(G.fmt)!, activityStrings.he)).toEqual(['2 מתוך 3', 'יתרון', 'שובר שוויון ב־6–6', 'מכרעת עד 10'])
    expect(formatFacts({ sets: 1, ad: false, tb: false, mtb: false, first: 'me', doubles: false }, activityStrings.he)).toEqual(['מערכה אחת', 'נקודה מכרעת', 'בלי שובר שוויון'])
  })

  it('a retyped score hides the per-set rows; points and format stay', () => {
    const rows = rowsOf({ ...golden(), score: '6-4 3-6 10-7' }, 'en')
    expect(rows.map((r) => r.label)).toEqual(['Points won', 'Format'])
    expect(rowsOf({ result: 'won', score: '6-4' }, 'en')).toEqual([])
  })
})

describe('useHrEfforts on a watch match', () => {
  it('the effort from heart rate comes from the watch segment the drain stored', async () => {
    await updateSettings({ profile: { maxHr: 190, restingHr: 60 } }, db)
    const s = G.summary
    const now = s.b * 1000 + 3600_000
    await syncTennisWatch({
      bridge: {
        available: true,
        list: async () => [{ mid: s.m, v: s.v, json: JSON.stringify(s), bad: false }],
        ack: async () => true,
        addListener: async () => ({ remove: async () => undefined }),
      },
      d: db,
      now,
      drain: async () => undefined,
      reconsider: async () => undefined,
    })
    // An hour and a half at 130 bpm from the watch.
    const anchor = s.a * 1000
    const lines: WatchMetricsRead['lines'] = []
    for (let o = 0, k = 1; o < 5400; o += 60, k++) lines.push({ t: 'hr', n: k, g: 1, o, e: (o + 60) * 1000, at: anchor + (o + 60) * 1000, a: anchor, h: new Array<number>(60).fill(130) })
    const read: WatchMetricsRead = { sid: s.m, lines, segments: [{ g: 1, hn: 5400, anchor }], latest: null, rec: null, upTo: lines.length }
    const bridge: WatchMetricsBridge = { ...webWatchMetrics, available: true, get: async () => read, ack: async () => 0 }
    expect(await drainWatchMetrics(s.m, { bridge, d: db, now })).toBe(lines.length)

    const activity = (await db.activities.get(s.m))!
    let seen: Map<string, HrEffortResult> | undefined
    function Probe() {
      seen = useHrEfforts([activity])
      return null
    }
    await show(<Probe />)
    await act(async () => {
      for (let i = 0; i < 50 && !seen?.size; i++) await new Promise((r) => setTimeout(r, 20))
    })
    const r = seen?.get(s.m)
    expect(r?.status).toBe('ok')
    expect(r?.status === 'ok' && r.effort).toBeGreaterThan(0)
  })
})
