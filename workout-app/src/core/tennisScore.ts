/**
 * Tennis kept on Spotter's watch app, on the phone side (tennis-on-the-watch design §5.2, §5.5): the
 * score as text, the watch's match summary read and checked, and the score the FIT file's developer
 * fields hold. Pure: no Dexie, no plugin.
 *
 * A score is owner first with ASCII hyphens ("6-4 7-6(5) 10-8"); the screen shows it with en dashes,
 * always left to right (`ScoreText`, `<bdi dir="ltr">`), so a Hebrew line never reverses a set or
 * the order of the sets.
 */
import type { ActivityTennis, TennisFormat, TennisSetRow } from './types'

/** A match id: "tw" + the start in epoch seconds (the watch's `mid`, also the HR owner id). */
export const MATCH_ID = /^tw\d{9,11}$/
/** A heart-rate owner id the watch's tennis uses (looser than MATCH_ID: the drain only needs the prefix). */
export const isWatchTennisSid = (sid: string) => /^tw\d+$/.test(sid)
/** The import key a watch match leaves on the activity it lives in. */
export const watchKey = (mid: string) => `watch:${mid}`
/** The dismissed span of a deleted watch match (import cursor `dismissed`). */
export const watchSpanKey = (startSec: number, endSec: number) => `wspan:${Math.round(startSec)}-${Math.round(endSec)}`

/** A dismissed span key read back, or null. */
export function readWatchSpan(key: string): { start: number; end: number } | null {
  const m = /^wspan:(\d+)-(\d+)$/.exec(key)
  if (!m) return null
  const start = Number(m[1]) * 1000
  const end = Number(m[2]) * 1000
  return end > start ? { start, end } : null
}

/** A time span [start, end) in ms. */
export type Span = readonly [number, number]

/**
 * Where a match kept on the watch was played, as spans in ms: its recording parts, or [startMs, endMs)
 * when it lists none. A part continued after a restore may start hours or days after the last one
 * ended, and the time between them is not the match: what lies there is matched to nothing.
 */
export function matchSpans(watch: { parts?: ReadonlyArray<readonly number[]> } | undefined, startMs: number, endMs: number): Span[] {
  const parts = (watch?.parts ?? []).filter((p) => p[1] > p[0]).map((p): Span => [p[0] * 1000, p[1] * 1000])
  return parts.length ? parts : [[startMs, endMs]]
}

/** How much of [startMs, endMs) lies inside the spans, in ms. */
export const overlapSpans = (spans: readonly Span[], startMs: number, endMs: number): number =>
  spans.reduce((n, [a, b]) => n + Math.max(0, Math.min(endMs, b) - Math.max(startMs, a)), 0)

/** The spans' length in ms. */
export const spansMs = (spans: readonly Span[]): number => spans.reduce((n, [a, b]) => n + Math.max(0, b - a), 0)

/**
 * True when [startMs, endMs) lies mostly (≥ 50 % of its own span) inside a dismissed span: a match the
 * lifter deleted. A record, a FIT file or a summary of it then stays out.
 */
export function inDismissedSpan(dismissed: Iterable<string>, startMs: number, endMs: number): boolean {
  return inDismissedSpans(dismissed, [[startMs, endMs]])
}

/** As `inDismissedSpan`, for a match's parts (`matchSpans`): ≥ 50 % of their time inside one dismissed span. */
export function inDismissedSpans(dismissed: Iterable<string>, spans: readonly Span[]): boolean {
  const total = spansMs(spans)
  if (!(total > 0)) return false
  for (const k of dismissed) {
    const w = k.startsWith('wspan:') ? readWatchSpan(k) : null
    if (w && overlapSpans(spans, w.start, w.end) / total >= 0.5) return true
  }
  return false
}

/**
 * The watch-metrics ids a backup restore keeps (`dropWatchMetrics({keepSids})`, design §5.6): every
 * session id and activity id of the file, and the match id of each watch match (a match merged into
 * an import lives under the import's id). Lines of a match whose summary has not arrived yet are
 * native's to keep (any `tw…` id).
 */
export function watchMetricsKeep(sessionIds: readonly string[], activities: ReadonlyArray<{ id: string; tennis?: { watch?: { mid?: unknown } } }>): string[] {
  const keep = new Set(sessionIds)
  for (const a of activities) {
    keep.add(a.id)
    const mid = a.tennis?.watch?.mid
    if (typeof mid === 'string') keep.add(mid)
  }
  return [...keep]
}

/* ───────────────────────── The score as text ───────────────────────── */

/**
 * One set: "6-4"; a set won in a tiebreak with the loser's tiebreak points, "7-6(5)" / "6-7(4)"; a
 * match tiebreak by its points, "10-8"; an unfinished set as it stood ("3-2"; a match tiebreak under
 * way by its points).
 */
export function formatSet([gm, go, tm, to, kind]: TennisSetRow): string {
  if (kind === 2) return `${tm}-${to}`
  if (kind === 1) return `${gm}-${go}(${Math.min(tm, to)})`
  if (kind === 3 && gm === 0 && go === 0 && (tm > 0 || to > 0)) return `${tm}-${to}`
  return `${gm}-${go}`
}

/** The whole score, owner first: "6-4 3-6 10-8". Empty sets list → "". */
export const formatScore = (sets: readonly TennisSetRow[]): string => sets.map(formatSet).join(' ')

/** A hyphen between two digits as an en dash (the screen's form of a score). */
export const enDashes = (text: string) => text.replace(/(\d)\s*-\s*(?=\d)/g, '$1–')

/** The score as the screen shows it: en dashes, for a `<bdi dir="ltr">`. */
export const formatScoreDisplay = (score: string) => enDashes(score.trim().replace(/\s+/g, ' '))

/** The score's set tokens as shown ("6–4", "7–6(5)"), left to right. */
export const scoreTokens = (score: string): string[] => {
  const s = formatScoreDisplay(score)
  return s ? s.split(' ') : []
}

/* ───────────────────────── The score as rows (the phone's score input) ───────────────────────── */

/**
 * One row of the phone's score input (requests §1): a set's games, owner first, with the loser's
 * points when it went to a tiebreak at 7–6; or a deciding match tiebreak by its points. A side not
 * entered yet is null and counts as 0 once the other side of its row is entered.
 */
export interface ScoreRow {
  me: number | null
  opp: number | null
  /** The loser's points in a 7–6 set's tiebreak ("7-6(5)"); null when not given. */
  tb: number | null
  /** The deciding match tiebreak, kept by its points ("10-8"). */
  mtb: boolean
}

/** At most five sets (best of five); a longer text stays text. */
export const MAX_SCORE_ROWS = 5

export const emptyScoreRow = (mtb = false): ScoreRow => ({ me: null, opp: null, tb: null, mtb })

/** 7–6 or 6–7: the set went to a tiebreak. */
export const isTiebreakSet = (me: number | null, opp: number | null) => (me === 7 && opp === 6) || (me === 6 && opp === 7)

const SEP = '[-–—:/]'
const SET_TOKEN = new RegExp(`^(\\d{1,2})${SEP}(\\d{1,2})(?:\\((\\d{1,2})(?:${SEP}(\\d{1,2}))?\\))?$`)

/** Who took a row: 0 me, 1 the opponent, null not over (a set to 6 by 2 or 7–6; a match tiebreak to 10 by 2). */
export function rowWinner(r: ScoreRow): 0 | 1 | null {
  const me = r.me ?? 0
  const opp = r.opp ?? 0
  if (r.mtb) return Math.max(me, opp) >= 10 && Math.abs(me - opp) >= 2 ? (me > opp ? 0 : 1) : null
  if (isTiebreakSet(me, opp)) return me > opp ? 0 : 1
  if (Math.max(me, opp) >= 6 && Math.abs(me - opp) >= 2) return me > opp ? 0 : 1
  return null
}

const entered = (r: ScoreRow) => r.me != null || r.opp != null

/** Sets won by each side, and whether every entered row is over. */
export function setsWon(rows: readonly ScoreRow[]): { me: number; opp: number; over: boolean } {
  let me = 0
  let opp = 0
  let over = true
  for (const r of rows.filter(entered)) {
    const w = rowWinner(r)
    if (w === 0) me++
    else if (w === 1) opp++
    else over = false
  }
  return { me, opp, over }
}

/**
 * A stored score read into rows, or null when it is not a score the rows can hold (it then stays
 * text). Reads what the watch and this input write ("6-4 7-6(5) 10-8") and the usual typed forms:
 * en dashes, colons or slashes between the games, spaces around them, commas between the sets, and
 * a tiebreak as "(5)" or "(7-5)". The last of three or more rows is a match tiebreak when the sets
 * before it are level and over and it holds a number above 7. "" is no rows.
 */
export function parseScore(text: string): ScoreRow[] | null {
  const s = text
    .trim()
    .replace(/\s*([-–—:/])\s*/g, '$1')
    .replace(/\s*\(\s*/g, '(')
    .replace(/\s*\)/g, ')')
  if (!s) return []
  const tokens = s.split(/[\s,;]+/).filter(Boolean)
  if (tokens.length > MAX_SCORE_ROWS) return null
  const rows: ScoreRow[] = []
  for (const token of tokens) {
    const m = SET_TOKEN.exec(token)
    if (!m) return null
    const me = Number(m[1])
    const opp = Number(m[2])
    let tb: number | null = null
    if (m[3] != null) {
      if (!isTiebreakSet(me, opp)) return null
      tb = m[4] != null ? Math.min(Number(m[3]), Number(m[4])) : Number(m[3])
    }
    rows.push({ me, opp, tb, mtb: false })
  }
  const last = rows[rows.length - 1]
  if (rows.length >= 3 && last.tb == null && Math.max(last.me!, last.opp!) > 7) {
    const before = setsWon(rows.slice(0, -1))
    if (before.over && before.me === before.opp) last.mtb = true
  }
  return rows
}

/** The rows as the stored score, owner first: "6-4 7-6(5) 10-8". Rows with nothing entered are left out. */
export function formatScoreRows(rows: readonly ScoreRow[]): string {
  return rows
    .filter(entered)
    .map((r) => {
      const me = r.me ?? 0
      const opp = r.opp ?? 0
      return `${me}-${opp}${!r.mtb && r.tb != null && isTiebreakSet(me, opp) ? `(${r.tb})` : ''}`
    })
    .join(' ')
}

/**
 * The result the score tells: won or lost when every row is over and one side took more sets;
 * unfinished when a row is not over or the sets are level; null with nothing entered.
 */
export function suggestResult(rows: readonly ScoreRow[] | null): NonNullable<ActivityTennis['result']> | null {
  if (!rows?.some(entered)) return null
  const w = setsWon(rows)
  if (!w.over || w.me === w.opp) return 'unfinished'
  return w.me > w.opp ? 'won' : 'lost'
}

/* ───────────────────────── Format ───────────────────────── */

/** The summary's `f`: [sets, ad, tb, mtb, first, dbl]. Null when it is not a format. */
export function formatFromArray(f: unknown): TennisFormat | null {
  if (!Array.isArray(f) || f.length < 6 || !f.slice(0, 6).every((x) => x === 0 || x === 1 || x === 3)) return null
  const [sets, ad, tb, mtb, first, dbl] = f as number[]
  if (sets !== 1 && sets !== 3) return null
  if (![ad, tb, mtb, first, dbl].every((x) => x === 0 || x === 1)) return null
  return { sets, ad: ad === 1, tb: tb === 1, mtb: sets === 3 && mtb === 1, first: first === 1 ? 'opp' : 'me', doubles: dbl === 1 }
}

/** The FIT session field `format` (36): sets + 10·ad + 100·tb + 1000·mtb + 10000·dbl + 100000·first. */
export function formatFromCode(code: unknown): TennisFormat | null {
  if (typeof code !== 'number' || !Number.isInteger(code) || code < 0 || code > 111113) return null
  const digit = (k: number) => Math.floor(code / 10 ** k) % 10
  return formatFromArray([digit(0), digit(1), digit(2), digit(3), digit(5), digit(4)])
}

/** The engine's result number as the activity's. */
export const RESULTS = ['unfinished', 'won', 'lost'] as const
export const resultOf = (r: number): NonNullable<ActivityTennis['result']> => RESULTS[r] ?? 'unfinished'

/* ───────────────────────── The point log ───────────────────────── */

/** The packed log (base 4, 15 points per number, first point lowest) as codes: 0 me, 1 opponent, 2 server swap. */
export function unpackLog(pl: readonly number[], n: number): number[] | null {
  if (!Number.isInteger(n) || n < 0 || n > 15 * pl.length) return null
  const out: number[] = []
  for (let i = 0; i < n; i++) {
    const p = pl[Math.floor(i / 15)]
    if (!Number.isInteger(p) || p < 0) return null
    out.push(Math.floor(p / 4 ** (i % 15)) % 4)
  }
  return out
}

/* ───────────────────────── The summary (watch → phone) ───────────────────────── */

/** The watch's match summary, checked (§5.2, §5.4). Times in epoch seconds. */
export interface TennisSummary {
  mid: string
  v: number
  st: 'end' | 'live'
  a: number
  b: number
  /** Moving seconds: parts minus pauses. */
  du: number
  format: TennisFormat
  sets: TennisSetRow[]
  result: NonNullable<ActivityTennis['result']>
  points: [number, number]
  pl: number[]
  pn: number
  parts: Array<[number, number, number, 0 | 1]>
  pauses: Array<[number, number]>
  kc?: number
  ha?: number
  hm?: number
}

const isRec = (v: unknown): v is Record<string, unknown> => !!v && typeof v === 'object' && !Array.isArray(v)
const int = (v: unknown, min = 0, max = Number.MAX_SAFE_INTEGER): v is number => typeof v === 'number' && Number.isInteger(v) && v >= min && v <= max
const intRow = (v: unknown, len: number, min = 0, max = Number.MAX_SAFE_INTEGER): v is number[] =>
  Array.isArray(v) && v.length === len && v.every((x) => int(x, min, max))

/** Twelve hours: the longest recording part, and the most moving time, the phone accepts (§5.4). */
export const MAX_MATCH_SEC = 12 * 3600
/**
 * Seven days: the longest a match with its parts listed may stretch from start to end. A part
 * continued after a restore may start hours or days after the last one ended; the gap is not the match.
 */
export const MAX_SPAN_SEC = 7 * 24 * 3600

/**
 * A summary as the plugin hands it (`json` text or an object), checked as WorkoutWatch.parse checks
 * it: `m` a match id, `v` 1–999, 0 < b − a ≤ 7 days with parts listed (else ≤ 12 h: the match is one
 * part), each part ≤ 12 h, ≤ 3 sets of 5 small integers, `r` 0–2, ≤ 64 packed numbers, ≤ 8 parts
 * and pauses. Null when it is not a usable summary.
 */
export function parseSummary(raw: unknown): TennisSummary | null {
  let o: unknown = raw
  if (typeof raw === 'string') {
    try {
      o = JSON.parse(raw)
    } catch {
      return null
    }
  }
  if (!isRec(o)) return null
  if (o.t != null && o.t !== 'tennis') return null
  const { m, v, a, b } = o
  if (typeof m !== 'string' || !MATCH_ID.test(m) || !int(v, 1, 999) || !int(a, 1) || !int(b, 1)) return null
  const ps = o.ps == null ? [] : o.ps
  if (!(b > a && b - a <= (Array.isArray(ps) && ps.length ? MAX_SPAN_SEC : MAX_MATCH_SEC))) return null
  const st = o.st === 'live' ? 'live' : o.st === 'end' || o.st == null ? 'end' : null
  if (!st) return null
  const format = formatFromArray(o.f)
  if (!format) return null
  if (!Array.isArray(o.g) || o.g.length > 3 || !o.g.every((row) => intRow(row, 5, 0, 99) && (row[4] as number) <= 3)) return null
  const sets = (o.g as number[][]).map((r) => [r[0], r[1], r[2], r[3], r[4] as 0 | 1 | 2 | 3] as TennisSetRow)
  if (!int(o.r, 0, 2)) return null
  if (!intRow(o.pw, 2, 0, 9999)) return null
  const pl = o.pl == null ? [] : o.pl
  if (!Array.isArray(pl) || pl.length > 64 || !pl.every((x) => int(x, 0, 2 ** 31 - 1))) return null
  const pn = o.pn == null ? 0 : o.pn
  if (!int(pn, 0, 15 * pl.length)) return null
  // A part's segment g counts from 1 (segment 0 is the import's heart rate).
  if (!Array.isArray(ps) || ps.length > 8 || !ps.every((p) => intRow(p, 4) && p[1] >= p[0] && p[1] - p[0] <= MAX_MATCH_SEC && p[2] >= 1 && (p[3] === 0 || p[3] === 1))) return null
  const pz = o.pz == null ? [] : o.pz
  if (!Array.isArray(pz) || pz.length > 8 || !pz.every((p) => intRow(p, 2) && p[1] >= p[0])) return null
  // Moving time never exceeds the time the parts recorded (nor the span, nor twelve hours).
  const recorded = ps.length ? (ps as number[][]).reduce((n, p) => n + p[1] - p[0], 0) : b - a
  const most = Math.min(b - a, recorded, MAX_MATCH_SEC)
  const du = int(o.du, 0, most) ? o.du : most
  const out: TennisSummary = {
    mid: m,
    v,
    st,
    a,
    b,
    du,
    format,
    sets,
    result: resultOf(o.r),
    points: [o.pw[0], o.pw[1]],
    pl: pl as number[],
    pn,
    parts: (ps as number[][]).map((p) => [p[0], p[1], p[2], p[3] as 0 | 1]),
    pauses: (pz as number[][]).map((p) => [p[0], p[1]]),
  }
  if (int(o.kc, 0, 20_000)) out.kc = o.kc
  if (int(o.ha, 25, 250)) out.ha = o.ha
  if (int(o.hm, 25, 250)) out.hm = o.hm
  return out
}

/** The tennis fields a summary gives an activity (the lifter's own result or notes are not here). */
export function tennisFromSummary(s: TennisSummary): ActivityTennis {
  return {
    result: s.result,
    score: formatScore(s.sets) || null,
    sets: s.sets,
    format: s.format,
    points: s.points,
    watch: {
      mid: s.mid,
      v: s.v,
      from: 'summary',
      parts: s.parts.length ? s.parts : [[s.a, s.b, 1, 1]],
      ...(s.pauses.length ? { pauses: s.pauses } : {}),
      ...(s.pl.length ? { log: s.pl, n: s.pn } : {}),
    },
  }
}

/* ───────────────────────── FIT developer fields ───────────────────────── */

/** One lap's tennis fields (lap 20–23): this set's games and tiebreak points. */
export interface FitTennisLap {
  gm: number
  go: number
  tbm: number
  tbo: number
}

/** The session's tennis fields (30–36). */
export interface FitTennisSession {
  setsMe?: number
  setsOpp?: number
  /** 0 unfinished, 1 won, 2 lost. */
  result?: number
  pointsMe?: number
  pointsOpp?: number
  /** Start epoch seconds: the match id without "tw". */
  matchId?: number
  format?: number
}

/** What a Spotter tennis FIT file says about the match, for one recording part. */
export interface FitTennis {
  mid: string
  /** This file's sets, with the index of the first one in the match. */
  sets: TennisSetRow[]
  offset: number
  result: NonNullable<ActivityTennis['result']>
  points: [number, number] | null
  format: TennisFormat | null
}

/** True when a set row is over by the rules (a set to 6 by 2, 7–6 by a tiebreak, a match tiebreak to 10). */
function setOver(gm: number, go: number, tbm: number, tbo: number, deciding: boolean): 0 | 1 | 2 | null {
  const tbWon = Math.max(tbm, tbo) >= 7 && Math.abs(tbm - tbo) >= 2
  // A match tiebreak's lap: games 1–0 / 0–1 (the history row) or 0–0 (the games of the set it replaced).
  if (deciding && gm + go <= 1 && Math.max(tbm, tbo) >= 10 && Math.abs(tbm - tbo) >= 2) return 2
  if (((gm === 7 && go === 6) || (gm === 6 && go === 7)) && tbWon) return 1
  if (Math.max(gm, go) >= 6 && Math.abs(gm - go) >= 2) return 0
  return null
}

/**
 * The score in one FIT part: each lap with tennis fields is a set (the last one may be unfinished).
 * The session's sets won tell where this part's sets sit in the match (a part after a restore starts
 * mid-match). Null without a match id.
 */
export function fitTennis(session: FitTennisSession, laps: readonly FitTennisLap[]): FitTennis | null {
  if (!int(session.matchId, 1)) return null
  const mid = `tw${session.matchId}`
  if (!MATCH_ID.test(mid)) return null
  const format = formatFromCode(session.format)
  const finished = (int(session.setsMe) ? session.setsMe : 0) + (int(session.setsOpp) ? session.setsOpp : 0)
  const rows = laps.map((lap) => ({ lap }))
  // Where the first lap sits: the finished sets of the match minus those this file finishes.
  const classify = (offset: number) =>
    rows.map(({ lap }, i) => setOver(lap.gm, lap.go, lap.tbm, lap.tbo, !!format?.mtb && format.sets === 3 && offset + i === 2))
  // The offset where "sets finished before this part + sets this part finishes" is the match's total
  // (a match tiebreak only counts as one at the third set, so each offset is tried).
  const done = (k: ReturnType<typeof classify>) => k.filter((x) => x != null).length
  let offset = Math.max(0, finished - done(classify(0)))
  let kinds = classify(offset)
  for (let o = 0; o <= Math.min(3, finished); o++) {
    const k = classify(o)
    if (finished - done(k) === o) {
      offset = o
      kinds = k
      break
    }
  }
  const sets: TennisSetRow[] = rows.map(({ lap }, i) => {
    const kind = kinds[i]
    if (kind === 2) return lap.tbm > lap.tbo ? [1, 0, lap.tbm, lap.tbo, 2] : [0, 1, lap.tbm, lap.tbo, 2]
    if (kind === 1) return [lap.gm, lap.go, lap.tbm, lap.tbo, 1]
    if (kind === 0) return [lap.gm, lap.go, 0, 0, 0]
    return [lap.gm, lap.go, lap.tbm, lap.tbo, 3]
  })
  // Trailing laps with nothing in them (a lap written at the first point of a set never played) go.
  while (sets.length && sets[sets.length - 1][4] === 3 && sets[sets.length - 1].slice(0, 4).every((x) => x === 0)) sets.pop()
  const points: [number, number] | null = int(session.pointsMe) && int(session.pointsOpp) ? [session.pointsMe, session.pointsOpp] : null
  return { mid, sets, offset, result: resultOf(int(session.result, 0, 2) ? session.result : 0), points, format }
}

/**
 * A FIT part's sets placed into what is stored: sets before `offset` are kept, the part's sets
 * replace from there. Null when a set before the part is unknown (part 2 alone): the score then
 * cannot be told.
 */
export function mergeFitSets(stored: readonly TennisSetRow[] | undefined, part: Pick<FitTennis, 'sets' | 'offset'>): TennisSetRow[] | null {
  const before = (stored ?? []).filter((s, i) => i < part.offset && s[4] !== 3)
  if (before.length < part.offset) return null
  return [...before, ...part.sets]
}

/** The share of points won, in whole percent (null without points). */
export function pointsShare(points: readonly [number, number] | undefined | null): number | null {
  if (!points) return null
  const total = points[0] + points[1]
  return total > 0 ? Math.round((100 * points[0]) / total) : null
}
