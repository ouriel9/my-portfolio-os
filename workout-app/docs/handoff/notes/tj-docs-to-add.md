# T-J (tennis on the phone, JS): what the docs need at merge

Branch `tennis-tj` (worktree /home/user/wt-tj), base 15ef699. Nothing here was written into docs/.

## 1. Native contract, JS side (`src/native/tennisWatch.ts`), for T-N to match

Plugin `WorkoutSession` (same plugin as the watch metrics):

| Call | Arguments | Returns | Notes |
|---|---|---|---|
| `getTennisMatches()` | — | `{ matches: [{ mid, v, json, bad? }] }` | `mid` = `tw` + 9–11 digits; `v` integer 0–999; `json` = the summary as received, JSON text or the object; `bad: true` = WorkoutWatch.parse stored a malformed body raw (JS never acknowledges it). |
| `ackTennisMatch({ mid, v })` | `mid`, `v` | `{ ok?: boolean }` | Deletes the file, writes the tombstone `mid → v`. `ok:false` or a throw = not acknowledged (JS retries on the next pass). |
| event `'tennis'` | — | `{ mid, v }` | A summary was stored. JS runs one sync pass (also on app start, App `resume`, and `visibilitychange`). |

- JS acknowledges with the `v` native listed (not the summary's), after the row is written.
- A summary with `st: "live"` is ignored (not acknowledged).
- A summary whose `m` differs from the listed `mid`, or that fails `parseSummary`, is never acknowledged.
- An older native build without these methods reads as "nothing" (every call is caught).
- E2E stand-in: `window.__spotterTennisWatch` with the same three methods (web builds only).

**Restore (`dropWatchMetrics({ keepSids })`).** JS now passes session ids **plus every activity id and every `tennis.watch.mid`** in the file (`watchMetricsKeep`). JS cannot list the lines of a match whose summary has not arrived, so **native `drop` must also keep every `^tw\d+$` sid** (design §5.5 "drop(keepSids) keeps activity ids and tw… ids").

## 2. Golden fixture: two copies to unify

- Phone copy: `workout-app/src/core/__fixtures__/tennis-golden.json` (shape: `about, fmt, log, sets, points, result, score, summary`).
- Shared (engine lane): `workout-app/garmin/tools/fixtures/tennis-golden.json` did not exist on this branch.
- `src/core/__fixtures__/tennisGolden.ts` reads the shared one first (`import.meta.glob`, so a missing file is no match), else the phone copy. The e2e spec does the same with `existsSync`.
- At merge: keep one file (the shared one), check its `summary` packs the same log (`pl`, `pn`, `pw`), then delete the phone copy. The phone tests need `summary.{m,v,a,b,du,f,g,r,pw,pl,pn,ps,pz,kc,ha,hm}`, `sets`, `fmt`, `score`.

## 3. Schema additions (V3-SPEC / types doc)

- `Activity.tennis` gains `sets`, `format`, `points`, `watch {mid, v, from, parts, pauses?, log?, n?}` as in design §5.5, and one key the design does not list:
  - `watchPending?: boolean` — set on a Health Connect tennis record titled "Spotter Tennis" (`/spotter/i`) that has no summary yet; shows the open-on-watch hint. Removed when the summary merges.
- `backupShape.badTennisFields` + `cleanV3Data`: malformed `sets/format/points/watch/watchPending` are dropped and counted (`V3Repairs.droppedTennisFields`, strings `importRepairs.droppedTennisFields` he/en).
- Import cursor `dismissed` now also holds `watch:<mid>` and `wspan:<startSec>-<endSec>` (added by `deleteActivity` for a watch match, removed by `restoreActivity`).
- FIT developer fields read: lap 20–23 (games me/opp, tiebreak me/opp), session 30–36 (sets me/opp, result, points me/opp, match id, format code `sets + 10·ad + 100·tb + 1000·mtb + 10000·dbl + 100000·first`).

## 4. Dedupe order (importDedupe.ts doc comment already updated)

1 (with redirect) → FIT of a match by `match_id` (2w, or `watch-fit` create) → 2w (record's own span ≥ 50 % inside a watch match) → dismissed span → 2 → 3 → live → 4. New decisions: `backfill-activity`, `watch-fit`.

## 5. Strings (D14 wording; differs from the design's text)

| Design text | As built (he / en) | Why |
|---|---|---|
| "פתחו את ספוטר בשעון כדי להוסיף את הניקוד" | "כדי להוסיף את הניקוד, צריך לפתוח את ספוטר בשעון." / "Open Spotter on the watch to add the score." | D14: no second person (imperative plural). |
| "בשעון: START ← טניס, ואז UP אם אתם מגישים או DOWN אם היריב מגיש." | "בשעון: START ← טניס, ואז UP אם ההגשה הראשונה שלי או DOWN אם היא של היריב." / "On the watch: START → Tennis, then UP if you serve first or DOWN if your opponent does." | D14. |
| — | Start option help: "ספוטר בשעון סופר את הניקוד. המשחק נכנס לכאן עם המערכות והנקודות." / "Spotter on the watch keeps the score. The match arrives here with its sets and points." | New. |
| — | Steps sheet title "טניס בשעון" / "Tennis on the watch". | New. |
| Format line | Variants also for 1 set ("מערכה אחת" / "One set"), no-ad ("נקודה מכרעת" / "No-ad"), no tiebreak ("בלי שובר שוויון" / "No tiebreak"), full final set ("מערכה מכרעת מלאה" / "Full final set"). | Design gave only the default format. |

## 6. Deviations from the design (for the decision log)

1. **Upsert step 5 / leftover parts:** the match is created next to a hand-logged or live phone-timer tennis entry, and an absorbed-candidate that holds owner fields stays. **No soft-merge offer is shown** for either (rule 4's offer is for import records, not for a watch summary). Recorded as a follow-up.
2. **`watchPending`** is an extra `tennis` key (above).
3. **Kcal in 2w** is filled only when the row has neither `kcalTotal` nor `kcalActive` (the design says "only where missing").
4. **An earlier FIT part arriving after a later one** does not change a FIT-derived score (`laterFitPart` only moves forward in time).
5. **Editing a watch match** in the form: the time, duration, heart rate and kcal fields are read-only (same note as an import), and the edit keeps `sets/points/format/watch` (`keepTennisDetail`). A retyped score hides the per-set rows.
6. **HR setup check** (V3-SPEC §18.5): the "last tennis" line now also counts a watch match (`source 'watch'` with `tennis.watch`). The other lines are unchanged.
7. **"Waiting for the Garmin import" hint** (design §2.4 S10 mention) was not built: §5.7 lists no such string.
8. The watch's answer to "open Spotter" (start-sheet steps, the hint's footer) reuses the focus strings `watchAskStatus`, capitalised when it stands alone.

## 7. Files touched outside the T-J list (small hunks)

- `src/features/focus/watchSync.ts` (+5): `drainWatchMetrics` hands a non-session id to `tennisWatchDrain.drainWatchActivity` (dynamic import).
- `src/features/focus/WatchMetricsSync.tsx` (+3/−1): the resume drain also lists recent watch matches (`recentWatchTennis`).
- `src/app/AppShell.tsx` (+9): lazy `<TennisWatchSync />` when the tennis bridge is available.
- `src/features/settings/components/DataSection.tsx` (+4/−2): restore keep list + the repair row.
- `src/features/settings/strings.ts` (+6): the repair strings.
- `src/features/imports/apply.ts` (+56/−2): `backfill-activity`, `watch-fit`, `inImportTurn`, the pending flag.
- `src/features/imports/components/TennisHrSetup.tsx` (+2/−1).
- `src/features/activities/ActivityFormPage.tsx` (+4/−3).
- Not touched: `src/native/workoutSession.ts`.

## 8. Review fixes (commit b23a2f0) the docs should state

- **Native `ackTennisMatch({mid, v})`** must delete the stored file only when its `v` ≤ the acknowledged `v` (a newer revision stored between list and ack must survive). JS acknowledges only when the summary's own `v` equals the listed `v`; a mismatch waits for the next pass.
- **Sync pass**: one summary that fails to write is skipped (not acknowledged) and the others still go through. `parseSummary` refuses a part with `g < 1` and clamps `du` to `b − a`.
- **Deleted "Spotter Tennis" entry** (`tennis.watchPending`): delete also writes `wspan:<startSec>-<endSec>`, so the later summary (step 1 checks `wspan:` ≥ 50 % overlap) and the FIT of that match stay out; undo removes it. An ordinary deleted import writes no span.
- **Keep (review "keep both")** of a watch match keeps `watch:<mid>` in `importKeys` (never moved to `externalKey`) and keeps `source: 'watch'`; steps 2–3 and the HR drain find the row by `watch:<mid>` in either field.
- **Absorption**: after a revision (steps 2–3) and after a later FIT part (`backfill-activity` with a new part), imported tennis/generic rows with ≥ 50 % of their own span inside the grown match are absorbed (rows with owner fields stay, as in step 4).
- **Later FIT part** adds its kcal (and `kcalActive` only when both parts have it), takes the higher max HR, weights the average HR by duration, and appends a Garmin part.
- **Dedupe rule 3** (same start ± 60 s): when the match is a watch match, the decision is `backfill-activity`, not `merge`, so time, metrics and source of the match are never overwritten.
- **HR drain** keeps the whole-match `kcalTotal` when it is higher than the stream sum, keeps the summary's `hrAvg`/`hrMax`, and keeps `metrics.modifiedAt` (no re-merge on each Health Connect read). When the stream's per-part kcal sum is below the match total, the parts' `kc` are dropped so the screen shows the total.
- **Backup check**: `tennis.result` must be `won`, `lost` or `unfinished`; otherwise the tennis detail fields are dropped and counted. Repair string reworded: en "The score details of one tennis match are damaged in the file; the match will be imported without them." / "The score details of {n} tennis matches are damaged in the file; they will be imported without them."; he "פרטי התוצאה של משחק טניס אחד פגומים בקובץ; המשחק ייובא בלעדיהם." / "פרטי התוצאה של {n} משחקי טניס פגומים בקובץ; הם ייובאו בלעדיהם."
- **Upgrade test**: `tennisWatch.test.ts` opens a raw v1–v3 (3.0.1) database with old-shape rows, HR and a dismissed cursor, reopens it with the app schema (version 3, no migration) and merges a summary into it.
- **Known gaps (native side / follow-ups)**: the native HR file of a match that never gets a summary row is kept 3 days unacknowledged, then never drained (native should expire it); a bad summary is never acknowledged by design (kept for diagnostics, native should cap or expire it).
