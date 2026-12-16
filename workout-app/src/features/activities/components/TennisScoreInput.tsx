/**
 * The tennis score on the phone (requests §1, D62). A row per set, my games against the opponent's,
 * each picked on a small keypad in one tap (the keypad opens under the row and moves on to the next
 * side by itself); a set at 7–6 asks for the loser's tiebreak points; when the sets are level, a
 * deciding match tiebreak to 10 can follow (picking the loser's points fills the winner's 10).
 * Rows are added and the last one removed.
 *
 * It reads and writes the stored text ("6-4 7-6(5) 10-8", owner first: core/tennisScore), and only
 * writes when a number changes, so an entry opened and saved keeps its text as it was. A score the
 * rows cannot hold ("6-4 2-1 ret.") stays a text field, and the lifter can switch to typing at any
 * time. The score reads left to right in both languages (as ScoreText shows it): me on the left.
 */
import { useEffect, useId, useRef, useState } from 'react'
import { emptyScoreRow, formatScoreRows, isTiebreakSet, MAX_SCORE_ROWS, parseScore, setsWon, type ScoreRow } from '@/core/tennisScore'
import { useL, useStrings } from '@/i18n'
import { select } from '@/native/haptics'
import { Button } from '@/ui/Button'
import { cn } from '@/ui/cn'
import { IconButton } from '@/ui/IconButton'
import { PlusIcon, XIcon } from '@/ui/icons'
import { fieldClass } from '@/ui/TextField'
import { activityStrings } from '../strings'
import { FieldBlock } from './fields'

type Side = 'me' | 'opp' | 'tb'
interface Active {
  row: number
  side: Side
}

interface State {
  /** The text these rows stand for (the value last seen or written). */
  text: string
  rows: ScoreRow[]
  /** Typing: the text field instead of the rows. */
  typed: boolean
  active: Active | null
}

function stateOf(text: string, typed?: boolean): State {
  const rows = parseScore(text)
  return { text, rows: rows?.length ? rows : [emptyScoreRow()], typed: typed ?? rows == null, active: null }
}

const GAMES = Array.from({ length: 8 }, (_, i) => i)
const POINTS = Array.from({ length: 16 }, (_, i) => i)

const entered = (r: ScoreRow) => r.me != null || r.opp != null

/** A row after one side's number: where the keypad goes next (null: it closes). */
function afterPick(r: ScoreRow, side: Side, n: number): { row: ScoreRow; next: Side | null } {
  if (side === 'tb') return { row: { ...r, tb: n }, next: null }
  const row = { ...r, [side]: n }
  const other: Side = side === 'me' ? 'opp' : 'me'
  if (row.mtb) {
    // A match tiebreak is won at 10 by two: the loser's points tell the winner's.
    if (row[other] == null && n <= 9) return { row: { ...row, [other]: n <= 8 ? 10 : 11 }, next: null }
    return { row, next: row[other] == null ? other : null }
  }
  if (!isTiebreakSet(row.me, row.opp)) row.tb = null
  if (row[other] == null) return { row, next: other }
  return { row, next: isTiebreakSet(row.me, row.opp) && row.tb == null ? 'tb' : null }
}

export function TennisScoreInput({ value, onChange }: { value: string; onChange: (score: string) => void }) {
  const t = useStrings(activityStrings)
  const { locale } = useL()
  const labelId = useId()
  const inputId = useId()
  const root = useRef<HTMLDivElement>(null)
  const [st, setSt] = useState(() => stateOf(value))
  // A score changed from outside the input (a reset of the form): read it again.
  if (value !== st.text) setSt(stateOf(value))

  // A tap anywhere outside the score closes its keypad.
  const open = st.active != null
  useEffect(() => {
    if (!open) return
    const onDown = (e: PointerEvent) => {
      if (!root.current?.contains(e.target as Node)) setSt((s) => ({ ...s, active: null }))
    }
    document.addEventListener('pointerdown', onDown)
    return () => document.removeEventListener('pointerdown', onDown)
  }, [open])

  const commit = (rows: ScoreRow[], active: Active | null) => {
    const text = formatScoreRows(rows)
    setSt({ text, rows, typed: false, active })
    if (text !== st.text) onChange(text)
  }

  const rowName = (r: ScoreRow, i: number) => (r.mtb ? t.matchTiebreak : t.setN(i + 1))
  /** The row's own label: the match tiebreak's is short, so the sets stay near their numbers. */
  const rowLabel = (r: ScoreRow, i: number) => (r.mtb ? t.matchTbShort : t.setN(i + 1))

  if (st.typed) {
    const canRows = parseScore(st.text) != null
    return (
      <FieldBlock
        label={t.score}
        htmlFor={inputId}
        trailing={canRows ? <SwitchLink onClick={() => setSt(stateOf(st.text, false))}>{t.scoreBySets}</SwitchLink> : undefined}
      >
        <input
          id={inputId}
          type="text"
          autoComplete="off"
          value={st.text}
          placeholder={t.scorePlaceholder}
          maxLength={40}
          // A score reads left to right in both languages ("6-4 3-6"); the field keeps the page's alignment.
          dir="ltr"
          style={{ textAlign: locale === 'he' ? 'right' : 'left' }}
          className={cn(fieldClass, 'min-h-11 px-3')}
          onChange={(e) => {
            const text = e.target.value
            setSt((s) => ({ ...s, text }))
            onChange(text)
          }}
        />
      </FieldBlock>
    )
  }

  const rows = st.rows
  const last = rows[rows.length - 1]
  const won = setsWon(rows)
  const canAddSet = rows.length < MAX_SCORE_ROWS && !last.mtb && entered(last)
  const canAddMtb = canAddSet && rows.length >= 2 && won.over && won.me === won.opp && !rows.some((r) => r.mtb)
  const canRemove = rows.length > 1 || entered(last)

  const tap = (row: number, side: Side) => {
    const same = st.active?.row === row && st.active.side === side
    setSt({ ...st, active: same ? null : { row, side } })
  }
  const pick = (n: number) => {
    const a = st.active
    if (!a) return
    select()
    const { row, next } = afterPick(rows[a.row], a.side, n)
    commit(
      rows.map((r, i) => (i === a.row ? row : r)),
      next ? { row: a.row, side: next } : null,
    )
  }
  const add = (mtb: boolean) => {
    select()
    commit([...rows, emptyScoreRow(mtb)], { row: rows.length, side: 'me' })
  }
  const remove = () => {
    const left = rows.slice(0, -1)
    commit(left.length ? left : [emptyScoreRow()], null)
  }

  const cell = (r: ScoreRow, i: number, side: Side) => {
    const v = r[side]
    const on = st.active?.row === i && st.active.side === side
    const shown = v ?? (side !== 'tb' && entered(r) ? 0 : null)
    const who = side === 'me' ? t.scoreMe : side === 'opp' ? t.scoreOpp : r.me === 7 ? t.scoreTbOpp : t.scoreTbMine
    return (
      <button
        type="button"
        aria-label={`${rowName(r, i)}, ${who}: ${v ?? t.scoreNone}`}
        aria-expanded={on}
        onClick={() => tap(i, side)}
        className={cn(
          fieldClass,
          'press num inline-flex w-14! shrink-0 items-center justify-center text-title font-normal transition-colors duration-fast select-none',
          side === 'tb' ? 'min-h-11' : 'min-h-14',
          on && 'border-focus ring-1 ring-focus',
          v == null && 'text-ink-3',
        )}
      >
        {shown ?? '–'}
      </button>
    )
  }

  return (
    <FieldBlock label={t.score} labelId={labelId} trailing={<SwitchLink onClick={() => setSt({ ...st, typed: true, active: null })}>{t.scoreTypeIt}</SwitchLink>}>
      <div ref={root} role="group" aria-labelledby={labelId} className="flex flex-col gap-3" data-score-input="">
        <div className="grid grid-cols-[auto_auto_1fr_auto] items-center gap-x-3 gap-y-2">
          {/* The sides, over the first row's numbers (left to right, as the score reads). */}
          <span aria-hidden />
          <div aria-hidden dir="ltr" className="flex items-center gap-1 text-caption text-ink-3">
            <span className="w-14 text-center">{t.scoreMe}</span>
            <span className="w-3" />
            <span className="w-14 text-center">{t.scoreOpp}</span>
          </div>
          <span aria-hidden className="col-span-2" />
          {rows.map((r, i) => {
            const a = st.active?.row === i ? st.active : null
            const tbRow = !r.mtb && isTiebreakSet(r.me, r.opp)
            const keypad = a && (
              <Keypad
                key={`k${i}`}
                label={`${rowName(r, i)}, ${a.side === 'me' ? t.scoreMe : a.side === 'opp' ? t.scoreOpp : r.me === 7 ? t.scoreTbOpp : t.scoreTbMine}`}
                values={a.side === 'tb' || r.mtb ? POINTS : GAMES}
                value={r[a.side]}
                onPick={pick}
              />
            )
            return [
              <span key={`l${i}`} className="text-label whitespace-nowrap text-ink-2">
                {rowLabel(r, i)}
              </span>,
              <div key={`s${i}`} dir="ltr" className="flex items-center gap-1">
                {cell(r, i, 'me')}
                <span aria-hidden className="num w-3 text-center text-title font-normal text-ink-2">
                  –
                </span>
                {cell(r, i, 'opp')}
              </div>,
              <span key={`g${i}`} aria-hidden />,
              <span key={`x${i}`} className="flex w-11 justify-center">
                {i === rows.length - 1 && canRemove && <IconButton label={t.removeScoreRow(rowName(r, i))} icon={<XIcon />} size="sm" onClick={remove} />}
              </span>,
              a && a.side !== 'tb' ? keypad : null,
              // The loser's tiebreak points, under the loser's games ("7-6(5)": 5 under the 6).
              tbRow && <span key={`tl${i}`} className="text-caption whitespace-nowrap text-ink-3">{t.scoreTb}</span>,
              tbRow && (
                <div key={`tc${i}`} dir="ltr" className="flex items-center gap-1">
                  {r.me === 6 ? cell(r, i, 'tb') : <span className="w-14" />}
                  <span className="w-3" />
                  {r.me === 7 ? cell(r, i, 'tb') : <span className="w-14" />}
                </div>
              ),
              tbRow && <span key={`tg${i}`} aria-hidden className="col-span-2" />,
              a?.side === 'tb' ? keypad : null,
            ]
          })}
        </div>
        {(canAddSet || canAddMtb) && (
          <div className="flex flex-wrap gap-2">
            {canAddSet && (
              <Button variant="secondary" icon={<PlusIcon />} aria-label={t.addSetLabel} onClick={() => add(false)}>
                {t.addSet}
              </Button>
            )}
            {canAddMtb && (
              <Button variant="secondary" icon={<PlusIcon />} aria-label={t.addMatchTbLabel} onClick={() => add(true)}>
                {t.matchTiebreak}
              </Button>
            )}
          </div>
        )}
      </div>
    </FieldBlock>
  )
}

/** The numbers of one side, one tap each, in the page's direction (as the effort scale). */
function Keypad({ label, values, value, onPick }: { label: string; values: readonly number[]; value: number | null; onPick: (n: number) => void }) {
  return (
    <div role="radiogroup" aria-label={label} className="col-span-full grid grid-cols-4 gap-2 rounded-lg bg-sunk p-2">
      {values.map((n) => {
        const on = n === value
        return (
          <button
            key={n}
            type="button"
            role="radio"
            aria-checked={on}
            onClick={() => onPick(n)}
            className={cn(
              'press num flex min-h-11 items-center justify-center rounded-md text-label outline-offset-2 transition-colors duration-fast select-none',
              on ? 'bg-primary text-on-primary' : 'bg-tonal text-ink active:bg-press',
            )}
          >
            {n}
          </button>
        )
      })}
    </div>
  )
}

/** A quiet switch in the field's label row: typing ↔ the rows. */
function SwitchLink({ onClick, children }: { onClick: () => void; children: string }) {
  return (
    <button type="button" onClick={onClick} className="hit-44 text-caption text-ink-2 underline decoration-line underline-offset-4 outline-offset-2">
      {children}
    </button>
  )
}
