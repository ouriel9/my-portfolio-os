import { beforeAll, describe, expect, it } from 'vitest'
import { loadTennisGolden, type TennisGolden } from './__fixtures__/tennisGolden'
import {
  fitTennis,
  formatFromArray,
  formatFromCode,
  formatScore,
  formatScoreDisplay,
  formatSet,
  mergeFitSets,
  parseSummary,
  pointsShare,
  readWatchSpan,
  scoreTokens,
  tennisFromSummary,
  unpackLog,
  watchSpanKey,
} from './tennisScore'

let golden: TennisGolden
beforeAll(async () => {
  golden = await loadTennisGolden()
})

describe('formatScore', () => {
  it('the golden log reads 6-4 3-6 10-8', () => {
    expect(formatScore(golden.sets)).toBe('6-4 3-6 10-8')
    expect(formatScore(golden.sets)).toBe(golden.score)
    expect(formatScore(golden.summary.g)).toBe(golden.score)
  })

  it('a tiebreak set shows the loser’s points; a match tiebreak its points; owner first', () => {
    expect(formatSet([7, 6, 7, 5, 1])).toBe('7-6(5)')
    expect(formatSet([6, 7, 4, 7, 1])).toBe('6-7(4)')
    expect(formatSet([7, 6, 12, 10, 1])).toBe('7-6(10)')
    expect(formatSet([0, 1, 8, 10, 2])).toBe('8-10')
    expect(formatScore([[6, 4, 0, 0, 0], [6, 7, 5, 7, 1], [1, 0, 12, 10, 2]])).toBe('6-4 6-7(5) 12-10')
  })

  it('an unfinished set is included as it stood', () => {
    expect(formatScore([[6, 4, 0, 0, 0], [3, 2, 0, 0, 3]])).toBe('6-4 3-2')
    // A match tiebreak under way: its points.
    expect(formatScore([[6, 4, 0, 0, 0], [3, 6, 0, 0, 0], [0, 0, 5, 3, 3]])).toBe('6-4 3-6 5-3')
    expect(formatScore([])).toBe('')
  })

  it('the screen form: en dashes, one token per set, left to right', () => {
    expect(formatScoreDisplay('6-4 3-6 10-8')).toBe('6–4 3–6 10–8')
    expect(formatScoreDisplay(' 7-6(5)  6 - 3 ')).toBe('7–6(5) 6–3')
    expect(scoreTokens('6-4 3-6 10-8')).toEqual(['6–4', '3–6', '10–8'])
    expect(scoreTokens('')).toEqual([])
  })
})

describe('the summary', () => {
  it('the golden summary parses to the fixture’s sets, points and log', () => {
    const s = parseSummary(golden.summary)!
    expect(s).not.toBeNull()
    expect(s.sets).toEqual(golden.sets)
    expect(s.result).toBe('won')
    expect(s.format).toEqual({ sets: 3, ad: true, tb: true, mtb: true, first: 'me', doubles: false })
    if (golden.points) expect(s.points).toEqual(golden.points)
    expect(unpackLog(s.pl, s.pn)).toEqual(golden.log)
    // The JSON text the plugin hands over parses the same.
    expect(parseSummary(JSON.stringify(golden.summary))).toEqual(s)
    const t = tennisFromSummary(s)
    expect(t).toMatchObject({ result: 'won', score: '6-4 3-6 10-8', points: [78, 65], watch: { mid: 'tw1765432100', v: 1, from: 'summary', parts: [[1765432100, 1765437900, 1, 1]], n: 143 } })
  })

  it('the summary as the watch sends it (its run’s ws, the transmit time t0) parses the same', () => {
    // garmin/tools/tennis-run.test.mjs: the watch app sends the fixture's summary plus ws and t0.
    const sent = { ...golden.summary, ws: 1765432000, t0: 123456 }
    expect(parseSummary(sent)).toEqual(parseSummary(golden.summary))
    expect(parseSummary(JSON.stringify(sent))).toEqual(parseSummary(golden.summary))
  })

  it('the golden log holds as many points as the points won', () => {
    expect(golden.log.filter((c) => c === 0).length).toBe(golden.summary.pw && (golden.summary.pw as number[])[0])
    expect(golden.log.filter((c) => c === 1).length).toBe((golden.summary.pw as number[])[1])
  })

  it('refuses what WorkoutWatch.parse refuses', () => {
    const ok = golden.summary
    const bad = (patch: Record<string, unknown>) => parseSummary({ ...ok, ...patch })
    expect(bad({ m: 'tw12' })).toBeNull()
    expect(bad({ m: 'xx1765432100' })).toBeNull()
    expect(bad({ v: 0 })).toBeNull()
    expect(bad({ v: 1000 })).toBeNull()
    expect(bad({ b: ok.a })).toBeNull()
    expect(bad({ b: (ok.a as number) + 12 * 3600 + 1, ps: undefined })).toBeNull()
    expect(bad({ b: (ok.a as number) + 7 * 24 * 3600 + 1 })).toBeNull()
    expect(bad({ ps: [[ok.a, (ok.a as number) + 12 * 3600 + 1, 1, 1]] })).toBeNull()
    expect(bad({ g: [[6, 4, 0, 0, 0], [6, 4, 0, 0, 0], [6, 4, 0, 0, 0], [6, 4, 0, 0, 0]] })).toBeNull()
    expect(bad({ g: [[6, 4, 0, 0]] })).toBeNull()
    expect(bad({ r: 3 })).toBeNull()
    expect(bad({ pl: new Array(65).fill(0) })).toBeNull()
    expect(bad({ pn: 151 })).toBeNull()
    expect(bad({ ps: new Array(9).fill([1, 2, 1, 1]) })).toBeNull()
    expect(bad({ pz: new Array(9).fill([1, 2]) })).toBeNull()
    expect(bad({ f: [2, 1, 1, 1, 0, 0] })).toBeNull()
    expect(bad({ t: 'state' })).toBeNull()
    expect(parseSummary('{not json')).toBeNull()
    expect(parseSummary(null)).toBeNull()
    // Unknown keys (ws, t0 from sync v4) are ignored; kcal and heart rate are optional.
    expect(bad({ ws: 3, t0: 99, kc: undefined, ha: undefined, hm: undefined })).not.toBeNull()
  })

  it('a match continued hours after a restore: twelve hours bound each part, not the gap before it', () => {
    // Part 1 from 08:00 to 10:00, then the app closed; "continue" at 20:30 (10.5 h on, under the
    // watch's 12 h, so still its default) until 22:00. From start to end is 14 h.
    const t = golden.summary.a as number
    const ps = [
      [t, t + 7200, 1, 1],
      [t + 45_000, t + 50_400, 2, 1],
    ]
    const continued = (patch: Record<string, unknown> = {}) => parseSummary({ ...golden.summary, a: t, b: t + 50_400, ps, du: 12_480, ...patch })
    const s = continued()
    expect(s).not.toBeNull()
    expect(s!.parts).toEqual(ps)
    expect(s!.du).toBe(12_480)
    expect(tennisFromSummary(s!).watch?.parts).toEqual(ps)
    // Moving time is at most what the parts recorded, never the gap between them.
    expect(continued({ du: 40_000 })?.du).toBe(12_600)
    expect(continued({ du: undefined })?.du).toBe(12_600)
    // A part longer than 12 h is refused; so is a match without parts (one part) over 12 h.
    expect(continued({ ps: [[t, t + 43_201, 1, 1]] })).toBeNull()
    expect(continued({ ps: undefined })).toBeNull()
    expect(parseSummary({ ...golden.summary, a: t, b: t + 43_200, ps: undefined })).not.toBeNull()
    // From start to end, seven days at most.
    const week = 7 * 24 * 3600
    expect(continued({ b: t + week, ps: [ps[0], [t + week - 3600, t + week, 2, 1]] })).not.toBeNull()
    expect(continued({ b: t + week + 1, ps: [ps[0], [t + week - 3600, t + week + 1, 2, 1]] })).toBeNull()
  })

  it('a doubles format where the opponent served first; best of 1 never has a match tiebreak', () => {
    expect(formatFromArray([3, 0, 1, 0, 1, 1])).toEqual({ sets: 3, ad: false, tb: true, mtb: false, first: 'opp', doubles: true })
    expect(formatFromArray([1, 1, 1, 1, 0, 0])).toMatchObject({ sets: 1, mtb: false })
    expect(formatFromCode(3 + 10 + 100 + 1000 + 100000)).toEqual({ sets: 3, ad: true, tb: true, mtb: true, first: 'opp', doubles: false })
    expect(formatFromCode(1 + 10000)).toEqual({ sets: 1, ad: false, tb: false, mtb: false, first: 'me', doubles: true })
    expect(formatFromCode(4)).toBeNull()
  })

  it('points share and the dismissed span key', () => {
    expect(pointsShare([78, 65])).toBe(55)
    expect(pointsShare([0, 0])).toBeNull()
    expect(readWatchSpan(watchSpanKey(1765432100, 1765437900))).toEqual({ start: 1765432100_000, end: 1765437900_000 })
    expect(readWatchSpan('hc:abc')).toBeNull()
  })
})

describe('FIT parts', () => {
  const session = (o: Record<string, number>) => ({ matchId: 1765432100, format: 3 + 10 + 100 + 1000, pointsMe: 40, pointsOpp: 30, ...o })

  it('part 1 alone: the score as it stood, unfinished', () => {
    const p1 = fitTennis(session({ setsMe: 1, setsOpp: 0, result: 0 }), [
      { gm: 6, go: 4, tbm: 0, tbo: 0 },
      { gm: 3, go: 2, tbm: 0, tbo: 0 },
    ])!
    expect(p1).toMatchObject({ mid: 'tw1765432100', offset: 0, result: 'unfinished', points: [40, 30] })
    expect(formatScore(p1.sets)).toBe('6-4 3-2')
    expect(p1.sets[1][4]).toBe(3)
  })

  it('part 2 continues set 2: placed after set 1 of part 1; alone its score cannot be told', () => {
    const p2 = fitTennis(session({ setsMe: 2, setsOpp: 1, result: 1 }), [
      { gm: 3, go: 6, tbm: 0, tbo: 0 },
      { gm: 1, go: 0, tbm: 10, tbo: 8 },
    ])!
    expect(p2.offset).toBe(1)
    expect(p2.sets).toEqual([
      [3, 6, 0, 0, 0],
      [1, 0, 10, 8, 2],
    ])
    const merged = mergeFitSets(
      [
        [6, 4, 0, 0, 0],
        [3, 2, 0, 0, 3],
      ],
      p2,
    )
    expect(formatScore(merged!)).toBe('6-4 3-6 10-8')
    expect(mergeFitSets(undefined, p2)).toBeNull()
  })

  it('a match tiebreak lap written with 0–0 games, a 7–6 set, and a lap left empty', () => {
    const f = fitTennis(session({ setsMe: 2, setsOpp: 1, result: 1 }), [
      { gm: 7, go: 6, tbm: 7, tbo: 5 },
      { gm: 4, go: 6, tbm: 0, tbo: 0 },
      { gm: 0, go: 0, tbm: 10, tbo: 7 },
      { gm: 0, go: 0, tbm: 0, tbo: 0 },
    ])!
    expect(f.offset).toBe(0)
    expect(formatScore(f.sets)).toBe('7-6(5) 4-6 10-7')
    expect(fitTennis({ setsMe: 1 }, [])).toBeNull()
  })
})
