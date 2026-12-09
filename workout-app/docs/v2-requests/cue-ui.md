# Cue UI: requests for the integrator

These come from the rich-cue work (spec: cues, diagrams, setup card, "my numbers"). They cover files
outside the cue-UI role's paths (`src/features/exercises/**`, `src/ui/diagrams/**`,
`e2e/cues.spec.ts`). Item 1 is an accessibility fix. Item 2 is a race worth knowing about. Item 3
is a note. Item 4 is a wording fix for the content roles. Items 5 and 6 come from review round 1:
a one-line change for FOCUS, and a note on the tempo diagram. Items 7 and 8 come from review
round 2: a small change for FOCUS, and a note on a new suggested memo key.

## 1. Styles: keep focused controls clear of the fixed tab bar (accessibility)

**What.** Give the page's scroll container a bottom scroll padding equal to the fixed bottom
chrome, so the browser never scrolls a focused control under the tab bar / active-workout bar.

**Where.** `src/styles/index.css`, in the base layer next to the `--shell-bottom` token:

```css
html {
  scroll-padding-block-end: calc(var(--shell-bottom, 0px) + 0.5rem);
}
```

**Why.**
- `--shell-bottom` is already measured by AppShell; nothing new is needed.
- Today, `scrollIntoView` with `block: 'nearest'` scrolls only far enough to put the element at the
  bottom edge of the viewport. Keyboard focus (Tab, a hardware keyboard on a tablet, switch access)
  does the same. The element then ends up under the fixed tab bar (WCAG 2.2 SC 2.4.11, Focus Not
  Obscured).
- Seen with Playwright on the exercise page. A plain `click()` on the "+ other setting" chip in
  "My numbers" timed out because the tab bar took the tap. `e2e/cues.spec.ts` works around it by
  scrolling targets to mid-screen first.

## 2. Navigation: a hash change right after a reload can be undone (race)

**What.** In 2 of 3 runs on the dev server, `page.goto('./#/exercises/cable-reverse-fly')` right
after `onboard()` (which ends with `setStartMode()` and a reload) ended back on `#/`.

**Where.** `src/app/navigation.ts`. Pushes and replaces made while our own `history.back()` is in
flight are queued (`pendingBack` / `queued`). A plain fragment navigation (`location.hash = …`, a
typed URL, a deep link) is not queued. The trace showed `popstate {"__fd":0} #/` around the
navigation, which points to `ownBack()` landing after the new entry and popping it.

**Proposal.** In the `popstate` handler: when `pendingBack` is set and the new entry has no depth
stamp (`depthOf(e.state) === undefined`, so it is a fresh fragment navigation), drop the pending
back. In other words, call `landed()` without stepping back again. A test can't easily reproduce
it, so `e2e/cues.spec.ts` reaches the exercise through the library instead of a direct URL.

**Why.** Deep links (notification taps, "open exercise" from a share) use the same path. It is
rare on a phone, because people don't type URLs, but the result is silent and confusing.

## 3. Note: "My numbers" replaced the setup rows in the prefs sheet

- `ExercisePrefs.tsx` → `PersonalSection` now shows the personal note only (heading "הערה אישית").
- The machine-setting rows ("גובה פולי · 14", "מושב · 3") are edited in place as chips in
  `SetupCardView` ("המספרים שלי"). They are stored through `useExerciseMemos`, which still mirrors
  them into `ExercisePrefs.setup`, so the workout screen and backups keep working.
- No e2e outside `e2e/cues.spec.ts` referred to the old "ההגדרות שלי" rows. If a later spec
  does, it should use the "המספרים שלי" group and its "עריכת <key>: <value>" buttons.

## 4. Content: two cue details still name the old "My setup" section (wording)

**What.** Two cue details tell the lifter where to save a gym number using the old section name.
The section is now called "המספרים שלי" / "My numbers".

**Where.** These files belong to the content roles. Rebuild `exercises.generated.ts` after the fix.
- `docs/research/cues/face-pull.json`: "…ב'ההגדרות שלי' של התרגיל" / "…under 'My setup' for
  this exercise".
- `docs/research/cues/hip-adduction-machine.json`: the same two phrases.

**Proposal.** Replace `'ההגדרות שלי'` with `'המספרים שלי'`, and `'My setup'` with `'My numbers'`.
The rest of each sentence stays the same.

**Why.** On the exercise page the chips live under the heading "המספרים שלי". The old name no
longer appears there; it survives only as the title of the full prefs sheet.

## 5. FOCUS: no second heading over the setup card in the details screen (fix round 1)

**What.** Pass `heading={false}` to the setup card in the focus details screen.

**Where.** `src/features/focus/FocusDetails.tsx` (a FOCUS path), in the `t.setup` section:

```tsx
<Section title={t.setup} gutter={false}>
  <SetupCardView exerciseId={exercise.exerciseId} heading={false} />
</Section>
```

**Why.** `SetupCardView` titles itself ("כיוון והתמקמות" / "Setup and position"). Inside the
details screen's own section, two headings stacked: "כיוון המכשיר", then "כיוון והתמקמות".
`heading` is a new optional prop (additive to V2-CONTRACTS §4; default `true`). With `false` the
card renders without its h2 and without a section of its own, so the caller's heading names it.
"המספרים שלי" stays as the sub-heading over the chips. For the integrator: V2-CONTRACTS §4's
`SetupCardView` row can list `heading?: boolean (default true)`.

## 6. Note: the tempo diagram is HTML, not SVG (exception to "SVG only")

The brief asks for SVG for every non-pose diagram. `src/ui/diagrams/TempoDiagram.tsx` is HTML:
- The phase names must wrap at spaces and run in the reading direction. SVG text does neither.
- Labels drawn under proportional segments overlapped at 360 px (review round 1). A legend in
  its own grid fixes that, and a grid is plain HTML.
- The diagram keeps the other rules: theme tokens only, no gradients, one `role="img"` whose name
  reads the whole rep.

Layout: a proportional bar on top, then a legend cell per phase in the same order. Each cell has a
swatch of its segment, the seconds and the name. The legend is one row from 18rem wide and two
columns below that, the same breakpoint as the exercise page's tempo block.

## 7. FOCUS: skip the Technique section for an exercise without cues (fix round 2)

**What.** Render the "טכניקה" / "Technique" section in the focus details screen only when the
exercise has cues.

**Where.** `src/features/focus/FocusDetails.tsx` (a FOCUS path):

```tsx
import { hasCues, RichCues } from '@/features/exercises/components/RichCues'
…
{hasCues(exercise.exerciseId) && (
  <Section title={t.technique} gutter={false}>
    <RichCues exerciseId={exercise.exerciseId} compact limit={5} />
  </Section>
)}
```

**Why.** `RichCues` reads cues from the library. It renders nothing for an exercise without
cues, which includes every custom exercise. Inside the section, focus mode then shows a bare
"טכניקה" heading with nothing under it. `hasCues(exerciseId): boolean` is a new export of
`RichCues.tsx`. It is additive to V2-CONTRACTS §4, and the component's props are unchanged.
The exercise page already checks counts before it titles the list.

## 8. Note: a new suggested memo key, "נקודת התחלה" / "Start position" (fix round 2)

`suggestedMemoKeys` (`src/features/exercises/memoKeys.ts`) now reads the setting rows of the
setup card. A lying leg curl no longer offers a seat and a backrest. The same reading added
`'start'` to `MemoKeyId`: the range pin of a pec deck, leg extension, leg curl or preacher
machine. Its strings are in `exStrings.memoKeys`. Nothing outside `features/exercises` uses
`MemoKeyId`. Saved memos are untouched: a row stored as "נקודת התחלה" now counts as that key,
so it is no longer offered again.
