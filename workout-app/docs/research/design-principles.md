## 0. Where this comes from

- **Blocked sites.** In this sandbox, tasteskill.dev, impeccable.style, ui-skills.com, fluidfunctionalism.com and botmonster.com do not resolve. I read the primary sources from raw.githubusercontent.com and from npm tarballs instead.
- **Sources read:**
  - Taste Skill: Leonxlnx/taste-skill (tasteskill 2.5.1 SKILL.md, plus `references/copy.md`, `copy-tells.md`, `copy-voice.md`) and Leonxlnx/taste-skill-classics (v1 and minimalist SKILL.md).
  - Impeccable: pbakaus/impeccable (`.claude/skills/impeccable/SKILL.md` v4.13.0 and 18 reference playbooks). The detector's rule list comes from the npm package `impeccable@3.6.1` (`cli/engine/registry/antipatterns.mjs`, 61 rules; the current README says 62).
  - UI Skills: ibelick/skills (`baseline-ui`, `fixing-accessibility`, `fixing-motion-performance`), the `ui-skills@0.2.4` package, and jakubkrehel/make-interfaces-feel-better, which UI Skills links to.
  - Fluid Functionalism: mickadesign/fluid-functionalism (README, `motion-guidelines.md`, `tone-of-voice.md`, `springs.ts`, `skills/fluid-functionalism/SKILL.md`, `references/custom-motion.md`).
- **Playbook gap.** I could not reach the UI Skills Playbook pages. Its one-line lessons below come from search snippets only.
- **From memory, not fetched:** plate colours, referee lights, and the Hebrew gender-neutral wording convention.
- **Font facts are measured.** I checked every font claim myself with fontTools on google/fonts TTFs and on Fontsource 5.3.0 woff2 subsets.

Tags used in the rules: [IMP] Impeccable, [TASTE] Taste Skill, [UIS] UI Skills / ibelick, [MIFB] make-interfaces-feel-better, [FF] Fluid Functionalism, [OURS] our own rule for this app.

---

## 1. What each resource believes

**Taste Skill (Leon Lin, v2.5.1)**
- It is now a kit for building company **websites**, not app UI. It deals a palette, a font pairing and a hero layout from libraries ("Deal, never choose by taste"), enforces one design system, equal left and right edges, plain copy and real photographs, and gates the finish with a headless-Chrome checker.
- What carries over to us is the classics and the copy layer:
  - the "AI tells" bans: no emoji, no pure black, at most one accent, no Inter, no 3-equal-card rows, no generic names or fake round numbers;
  - "one system": one button pair, one card style, one radius scale;
  - `min-h-[100dvh]`, tinted shadows, skeleton/empty/error states, tactile press;
  - a very detailed list of copy tells: slop words, stock lines, stat strips, two-fragment headings, contrast frames, em dashes, and the "house voice".
- **Violet is banned outright.**
- Its v1 "perpetual micro-animation / bento" advice is for marketing pages. It is wrong for us.

**Impeccable (Paul Bakaus, v4.13)**
- "Design director" skill. A surface is in one of 4 modes; our app is **Operate**: ambition shows as precision and restraint, earned familiarity, and "brand lives in precise details".
- It defines a *craft floor*: contrast, real shadows, rhythm, measure, one authored motion moment, every state, themed browser surfaces (selection, caret, focus, scrollbars, numerals).
- It has a *Refuse* list: card grids, the hero-metric template, kicker labels (an outright ban), gradient text, decorative glass, side-stripe borders, emoji icons, and light/dark "picked by category". Pick light or dark from the **use scene**.
- 24 commands (critique, audit, polish, harden, …) and a deterministic slop detector (`npx impeccable detect <dir|url>`).
- Visual worlds should come from the audience's culture. On Operate surfaces, **not from the tools they operate**, because that becomes a costume.

**UI Skills (ibelick)**
- A registry of design-engineering skills plus a Playbook of one-line lessons.
- The core, `baseline-ui`, is hard MUST/NEVER rules for React + Tailwind + Motion:
  - `h-dvh`, safe-area insets, `tabular-nums`, `text-balance`/`text-pretty`;
  - compositor-only animation, at most 200 ms feedback, no gradients or glows, one accent per view;
  - empty state = one action, AlertDialog for destructive actions, accessible primitives (Radix/Base UI), a fixed z-index scale, never block paste.
- The linked make-interfaces-feel-better adds: concentric radii, optical alignment, `scale(0.96)` press, icon crossfades, 44 px hit areas, icon stroke matched to text weight, outline icons by default with fill for active, and an RTL icon-flip table.

**Fluid Functionalism (Micka Touillaud)**
- A shadcn/ui registry where "every transition exists to make a state change legible".
- 3 spring tiers (fast 0.08 s, moderate 0.16 s, slow 0.24 s with bounce 0.12). Exits are tweens one tier quicker (0.06 / 0.12 / 0.16 s). "The bigger the thing that moves, the slower the spring." Never hand-write a duration.
- One hover highlight per list that glides (switched off on touch).
- Weight changes without reflow (ghost span, plus the `opsz` axis).
- Icon swaps: two glyphs in one cell, cross-fading with opacity, 4 px blur and scale 0.6.
- `MotionConfig reducedMotion="user"`; transform and opacity only; 2 control sizes shared by all controls; 8 elevation surfaces.
- Tone: one line per intro, count first, plain words, numbers stay numeric, **no em dashes**.

---

## 2. Consolidated rulebook (68 rules)

### Typography
- **T1.** One family carries the UI. A second voice is allowed only for a job the first cannot do. For us that is condensed numerals, ideally from the **same family's `wdth` axis**. Never more than 2 families. [IMP]
- **T2.** Every number that changes or sits in a column uses tabular digits: weight, reps, timer, chart ticks, history. [UIS] [MIFB]
  - Use a face whose default digits are already tabular, or one whose served subset keeps `tnum`, and set `font-variant-numeric: tabular-nums` on numeric roles.
  - **Never** put changing numbers in Assistant, Secular One, Karantina, Suez One, Fredoka or Playpen. Their digits are proportional and they have no `tnum` (measured).
- **T3.** Fixed rem role scale, at most 6 text roles, steps at least ×1.2 apart. Nothing fluid except the timer numeral. [IMP] (The detector flags adjacent steps under 1.25.)
- **T4.** Body text and every input at 16 px or more (this also stops iOS zooming into inputs). Meta text at least 13 px. No functional text under 11 px. [IMP: `tiny-text`, `undersized-ui-text`]
- **T5.** Line height: body 1.5 (Hebrew 1.55–1.65), headings 1.15–1.25, numerals 1.0. More space above a heading than below it. [IMP: `heading-rhythm`, `tight-leading`]
- **T6.** `text-wrap: balance` on headings, `pretty` on body. Measure 45–75ch. [UIS] [IMP]
- **T7.** No letter-spacing on Hebrew at all; Latin display text no tighter than -0.02em. No all-caps labels: Hebrew has no case, so caps-based hierarchy collapses in `he`. No italics for emphasis (Hebrew has no true italic). Emphasis comes from weight, size or colour. [UIS] [IMP] [OURS]
- **T8.** When a selected label gets heavier, use the ghost-span pattern so nothing reflows. Otherwise change colour only. [FF]
- **T9.** Theme `::selection`, `caret-color`, `:focus-visible` rings, scrollbars and placeholders from palette tokens. [IMP craft-floor]
- **T10.** Self-host fonts through Fontsource (the app is an offline PWA). Load only the axes and weights in use, with `font-display: swap`. [IMP]

### Color
- **C1.** All colours are OKLCH semantic tokens: bg, surface, raised, line, control-border, text-1/2/3, primary/on-primary, focus, danger, pr, day-A/B/C. Components consume roles, never raw values. [IMP]
- **C2.** No `#000` or `#fff`. Tint neutrals (chroma 0.003–0.015) toward the brand hue. One neutral temperature across the whole app. [TASTE] [IMP]
- **C3.** One accent per view. Colour is used only for the primary action, current selection, live state or meaning, never for decoration. Inactive states are never fully saturated. [UIS] [IMP]
- **C4.** Contrast minimums: text and placeholders 4.5:1; large text 3:1; control borders, icons and focus rings 3:1. Check every state in both themes. [IMP]
- **C5.** Secondary text on a coloured surface takes its tint from that surface, never generic grey. [IMP: `gray-on-color`]
- **C6.** Colour is never the only code. A PR shows colour + mark + the word "PR"; a delta shows its sign + an arrow + colour. [IMP]
- **C7.** The dark theme is composed, not inverted. Elevation comes from lighter surface steps (+0.04 L). Light-on-dark text gets slightly more weight and leading. [IMP]
- **C8.** Choose light or dark from the use scene, ship both, and follow the system setting by default. [IMP]

### Layout & spacing
- **L1.** 4 px base scale: 4/8/12/16/24/32/48/64. No one-off values. [IMP]
- **L2.** Rhythm: 4–8 inside a group, 24–32 between groups. Never one value everywhere. [IMP: `monotonous-spacing`]
- **L3.** Group by proximity and hairline dividers, not boxes. Container depth at most 2. **Never nest cards.** [IMP] [TASTE]
- **L4.** Concentric radii: outer = inner + padding. One 3-step radius scale. [MIFB]
- **L5.** 16 px side gutter. Nothing touches the screen edge. `min-h-dvh`, never `h-screen`. `env(safe-area-inset-*)` on every fixed bar. [UIS] [IMP]
- **L6.** Logical properties only (`ps/pe/ms/me/start/end`, `inset-inline-*`), never `left/right` or `ml/mr`. [OURS]
- **L7.** Fixed z-index scale: 0 base / 10 sticky / 20 timer bar / 30 sheet / 40 toast / 50 modal. Overlays are portaled out of overflow containers. [UIS] [IMP: `clipped-overflow-container`]
- **L8.** Reserve space for the 3D viewport, charts and images with `aspect-ratio` so nothing shifts. [UIS playbook]

### Components
- **K1.** Every control ships these states: default, pressed, focus-visible, disabled (with the reason), loading, error, selected. [IMP] [UIS]
- **K2.** Exactly 2 control heights, shared by buttons, inputs, segmented controls and rows. FF uses 36/28 on desktop; we use **56/44** for touch. [FF]
- **K3.** One primary button per screen, one button family (primary, secondary, ghost, destructive text), the same shape everywhere. [TASTE] [IMP]
- **K4.** Loading uses skeletons shaped like the content. No centred spinners inside content. [IMP] [UIS]
- **K5.** An empty state says what the thing is and offers **one** action. First use, no results and error are different states with different copy. [UIS] [IMP]
- **K6.** Modals are the last resort. Prefer inline editing and bottom sheets. Use an AlertDialog only for irreversible deletes. Deleting a set or an exercise uses an undo snackbar instead of a confirm. [IMP] [UIS]
- **K7.** Use Radix or Base UI through shadcn, but never in the stock state: retoken radius, colour and shadow. A surface gets a border **or** a soft shadow, never a hairline plus a wide shadow. [UIS] [TASTE] [IMP]
- **K8.** Segmented controls (A/B/C switcher, chart metric) use a sliding selected pill on the moderate spring. [FF]
- **K9.** Errors appear inline at the field, with `aria-describedby` and `aria-invalid`. Never block paste. [UIS]

### Motion
- **M1.** One token set:
  - fast 80 ms (press, focus, toggles);
  - moderate 160 ms (pills, drawers, sheets);
  - slow 240 ms with bounce 0.12 (full-screen timer, PR moment).
  - Exits are tweens one tier quicker: 60 / 120 / 160 ms.
  - No hand-written durations. [FF]
- **M2.** Nothing on the logging path makes the user wait. No load choreography, no stagger on routine lists, `initial={false}` on `AnimatePresence`. [IMP] [MIFB]
- **M3.** Animate transform and opacity only, plus blur of 8 px or less for icon swaps. Never animate width, height, top, left or margin. Animate height through grid rows. [UIS] [FF]
- **M4.** `<MotionConfig reducedMotion="user">` at the root. Reduced motion means fewer and gentler animations: keep fades, drop movement. [FF]
- **M5.** Press feedback is CSS `scale(0.96)`, never below 0.95, so it stays interruptible. [MIFB]
- **M6.** Icon swaps (play↔pause, check) cross-fade in one fixed cell: opacity 0→1, blur 4→0 px, scale 0.6→1. Arrive in 80 ms ease-out, leave in 60 ms ease-in. A visually hidden `aria-live` span announces the change. [FF]
- **M7.** No bounce or elastic easing, no pulsing dots, no marquees, no infinite loops. The one exception is the 3D demo, which pauses when off-screen or when the tab is hidden. [IMP] [UIS]
- **M8.** One authored moment per surface; ours is the PR reveal. Motion is never the only feedback: always pair it with a haptic and a static cue. [IMP] [MIFB]

### Copy & microcopy
- **W1.** Buttons are a verb plus an object, 1–4 words. Never "Learn more", "OK" or "Submit". In Hebrew, use verbal nouns so the UI is gender-neutral: "התחלת אימון B", "שמירת סט", "דילוג על המנוחה". [TASTE] [IMP] [OURS]
- **W2.** No hype or slop words:
  - English: elevate, unlock, seamless, supercharge, empower, powerful, robust, next-level, journey, level up, crush it, game-changer.
  - Hebrew equivalents: "חוויה", "מהפכני", "בקליק".
  - Also banned: exclamation marks, emoji, em-dash runs, and aphorisms like "No excuses. Just results." [TASTE] [IMP] [FF]
- **W3.** Numbers stay numeric with units: "4 × 10 · 60 ק״ג". Use the Hebrew marks ״ and ׳, not ASCII quotes. Wrap LTR runs in `<bdi>`. [FF] [OURS]
- **W4.** An error says what failed and how to fix it, with no blame and no codes. A destructive action names the object on both the message and the button ("מחיקת אימון B"). [IMP]
- **W5.** One word per concept, kept in a glossary: Set סט, Rep חזרה, Rest מנוחה, Workout אימון, Program תוכנית, Split חלוקה. [IMP]
- **W6.** Complete translatable strings with ICU plurals ("סט 2 מתוך 4"). No string concatenation. Leave room for 30% expansion in layouts. [IMP]
- **W7.** Routine success is silent or a single line. A PR gets one specific line, for example "שיא חדש: 82.5 ק״ג × 6 בלחיצת חזה". [IMP]

### Iconography
- **I1.** One library. I recommend Phosphor:
  - regular weight beside 400 text, bold beside 600;
  - fill marks the active state.
  - Never mix libraries. [MIFB] [TASTE]
- **I2.** One `currentColor` SVG per icon; states come from CSS colour and opacity. [MIFB]
- **I3.** In RTL, mirror back/forward arrows, chevrons, "next" and list indents. Do **not** mirror checkmarks, clocks and timers, play/pause, dumbbells or plates, or logos. [MIFB] [Material]
- **I4.** No emoji or Unicode glyphs as icons. No rounded icon tile above a heading. Icon-only buttons get an `aria-label` and a 44 px hit area. [IMP] [UIS]
- **I5.** No clip-art built from primitive shapes, such as body or muscle diagrams. Use real renders from the 3D mannequin or nothing. [IMP: `shape-assembled-illustration`]

### Data display
- **D1.** The value is large and the unit small, lighter and on the same baseline ("82.5" with "ק״ג"). Drop a trailing ".0". Format with `Intl.NumberFormat(locale)`. [OURS]
- **D2.** Last session's values appear inline where you type: as the input placeholder or a ghost beside it, at 4.5:1 or more. Tapping the ghost fills it in. [OURS]
- **D3.** No KPI tile strips ("Volume / Workouts / Streak" tiles with icons). That is the hero-metric template and the "strip of figures" tell. Put numbers in the row or sentence they describe. [IMP] [TASTE]
- **D4.** Chart rules: [IMP] [dataviz]
  - one metric per chart (e1RM / max weight / volume switch);
  - a 2 px line with visible points, PR points marked with shape and colour;
  - no gradient area fill;
  - direct labels instead of legends;
  - tabular ticks, with the unit in the axis title.
- **D5.** RTL direction for charts and bars:
  - Charts are **not mirrored**: time runs left to right; only the labels and controls around them are RTL. (Material; Wikimedia Codex allows mirroring only when it does not change how the data reads.)
  - Sequence progress (set 2 of 4) follows the reading direction.
  - The rest-timer bar is time, so it is not mirrored (Codex). Material says ordinary progress bars do follow reading direction, so the sources disagree here. Pick one rule and keep it everywhere.
- **D6.** Be honest with sparse data. One point: show the value plus "log 1 more session". No smoothed curves. If the y-axis does not start at 0, say so.
- **D7.** Deltas carry a sign (+2.5 ק״ג, −1 חזרה) and a direction glyph. Dates are relative within 7 days and absolute after that.

### Mobile & touch
- **X1.** Hit areas at least 44×44 (48 recommended). Set-logging controls are 56. At least 8 px between targets; extend small controls with a pseudo-element. [MIFB] [UIS] [TASTE]
- **X2.** Primary actions (complete set, skip rest, ±15 s) sit in the bottom 40% of the screen; the top is for reading. [OURS]
- **X3.** `inputmode="decimal"` for weight and `numeric` for reps, `enterkeyhint="next"`, select-all on focus. Steppers use the configured increment (2.5 / 1.25 / 5) and repeat on long-press. [OURS]
- **X4.** Nothing depends on hover. FF's fluid hover is off on touch; pressed states replace it. [FF]
- **X5.** Haptics on set complete, timer end and PR, always paired with a visual cue. Keep the screen awake during an active workout. [OURS]
- **X6.** No clipping at 200% OS font scale. Test at 320, 360, 390 and 430 px widths. [IMP harden/adapt]

### Anti-AI-slop (the full list is in section 3)
- **S1.** Run the section-3 list and `npx impeccable detect http://localhost:5173` before any visual sign-off. `impeccable@3.6.1` is pure JS from npm; 4.x downloads a binary. I did not run either.
- **S2.** Every decorative element must answer "what state or meaning does this carry?" If nothing, delete it. [IMP]
- **S3.** No stock shadcn look: default zinc, `0.5rem` radius everywhere, default `shadow-md`. [TASTE]
- **S4.** Real content in every screenshot: the user's actual program (bench press, pull-ups ×8 sets…), never "Exercise 1" or round fake stats. [TASTE]

---

## 3. AI-slop tells to audit at the end (detector ids in brackets)

1. **Purple/violet gradients or cyan-on-dark** [`ai-color-palette`]; **gradient text** [`gradient-text`].
2. **Glow effects:** coloured glow shadows, radial halos, spotlight blobs [`dark-glow`, `radial-halo`, `radial-spotlight-glow`].
3. **Glass/blur as decoration**; a hairline border plus a wide soft shadow [`gpt-thin-border-wide-shadow`].
4. **Side-stripe accent border** on a card, for example a day colour as a left or right bar [`side-tab`, `border-accent-on-rounded`]. Use a dot, chip or full tint instead.
5. **Nested cards** [`nested-cards`]; same-size icon + heading + text card grids; 3 equal cards in a row.
6. **Rounded icon tile above a heading** [`icon-tile-stack`].
7. **Hero-metric KPI strip** (big number, small label) and stat tiles.
8. **Labels as scaffolding:** kicker or eyebrow labels, pill chips [`kicker-above-heading`, `hero-eyebrow-chip`]; "01 / 02" section numbers [`numbered-section-labels`].
9. **Overused fonts** [`overused-font`]: Inter, Roboto, Open Sans, Lato, Montserrat, Arial, Helvetica, Geist, Plus Jakarta Sans, Space Grotesk, Fraunces, Instrument Sans/Serif, Recoleta, Mona Sans. My own judgment for Hebrew: Heebo, Assistant and Rubik are the reflex picks. Also: italic serif display [`italic-serif-display`], oversized long H1 [`oversized-h1`], crushed tracking [`extreme-negative-tracking`].
10. **Cream/beige "tasteful" background** reached for by reflex [`cream-palette`]; pure black or white.
11. **Texture-as-decoration:** decorative grid-line background [`codex-grid-background`], repeating stripe gradients [`repeating-stripes-gradient`], shape-assembled illustrations.
12. **Reflex motion:**
    - bounce/elastic easing [`bounce-easing`];
    - pulsing "live" dots [`pulsing-dot`];
    - fake blinking cursor [`blinking-cursor`];
    - marquee [`marquee`];
    - fade-in on every block, stagger everywhere;
    - image hover zoom [`image-hover-transform`];
    - animating layout properties [`layout-transition`];
    - content invisible until JS runs [`content-hidden-at-rest`].
13. **Emoji** as icons, bullets or in copy; streak flames, confetti, trophy-gold badges.
14. **Copy tics:**
    - buzzwords [`marketing-buzzword`];
    - em-dash saturation [`em-dash-overuse`];
    - aphorisms like "Not X. Y." [`aphoristic-cadence`];
    - "theater" framing [`theater-slop-phrase`];
    - exclamation marks and hype;
    - "Learn more" buttons;
    - lorem ipsum, "John Doe", 99.9% stats.
15. **Mechanical spacing and type:** the same spacing everywhere [`monotonous-spacing`]; type sizes too close together [`flat-type-hierarchy`]; grey text on colour [`gray-on-color`]; all-caps body [`all-caps-body`]; wide tracking [`wide-tracking`].
16. **Generic component habits:** stock shadcn look; centred spinner inside content; modal as the first resort.
17. **Mixed systems:** mismatched icon libraries or stroke weights; two button styles for the same action.

---

## 4. Recommendations for Forma

**Use scene.** This is what decides light vs dark, per Impeccable.
- The phone is at arm's length, on a bench or the floor, or in one sweaty hand.
- The user glances at it for 2–3 s inside a 60–180 s rest.
- Gym lighting runs from glaring fluorescent to dim.
- The screen stays on for 60+ minutes, and the notification shade carries the timer.

So the design needs: huge tabular numerals, 15:1-class text contrast, 56 px targets at the bottom, a dark default (OLED, long screen-on time, dim gyms), and a composed light theme.

### Direction A — "Platform" (recommended)

**World.** Competition lifting: the calibrated plate colour code (IWF: 25 kg red, 20 blue, 15 yellow, 10 green, 5 white; from memory), referee lights (white = good lift), condensed meet-scoreboard numerals, and chalk on black rubber flooring.
- **Borrowed:** the discipline of the plate code and the scoreboard.
- **Not borrowed:** LED/seven-segment fonts, metal or knurling textures, glow.

**Role mapping.**
- **Primary action** = a chalk-white fill ("white light"). Colour is reserved for meaning.
- **Day tags:** A blue, B yellow, C green. They appear as chips or a dot, never as a side bar.
- **Red** is used only for PR marks and destructive text.
- **Focus ring:** yellow.

**Palette, dark (default)**

| Role | OKLCH | Hex | Contrast |
|---|---|---|---|
| bg | 0.165 0.005 30 | #100e0d | |
| surface | 0.205 0.006 30 | #1a1616 | |
| raised | 0.25 0.007 30 | #252020 | |
| line (divider) | 0.33 0.008 30 | #393433 | |
| control-border | 0.50 0.008 30 | #686260 | 3.2:1 |
| text-1 / primary fill | 0.95 0.006 85 | #f0eeea | 16.7:1 |
| text-2 | 0.76 0.008 70 | #b4b0ac | 9.0:1 |
| text-3 | 0.66 0.008 70 | #95918d | 5.2:1 on raised |
| on-primary | 0.20 0.006 30 | #191514 | 15.7:1 |
| day-A blue | 0.64 0.15 255 | #468de5 | 5.7:1 |
| day-B yellow / focus | 0.87 0.165 95 | #f6d236 | 13:1 |
| day-C green | 0.70 0.15 150 | #4cb86a | 7.7:1 |
| PR / danger red | 0.64 0.205 27 | #ef4841 | 5.2:1 (4.8 on surface) |

**Palette, light**

| Role | OKLCH | Hex | Contrast |
|---|---|---|---|
| bg | 0.975 0.003 70 | #f8f6f5 | |
| surface | 0.995 0.002 70 | #fefdfc | |
| sunk | 0.94 0.004 60 | #edeae8 | |
| line | 0.88 0.006 50 | #dbd6d4 | |
| control-border | 0.62 0.01 40 | #8c8482 | 3.4:1 |
| text-1 / primary | 0.21 0.008 30 | #1c1716 | 16.5:1 |
| text-2 | 0.43 0.01 40 | #554e4c | 7.6:1 |
| text-3 | 0.52 0.01 40 | #6e6765 | 5.1:1 |
| blue (also focus) | 0.52 0.15 255 | #1f68bc | 5.2:1 |
| yellow (fill only, ink text) | 0.80 0.16 90 | #e6b816 | ink on it 9.5:1 |
| green | 0.52 0.14 150 | #0a7e3a | 4.8:1 |
| red | 0.56 0.20 27 | #d02c2a | 4.8:1 |

**Type: Noto Sans Hebrew Variable** (`@fontsource-variable/noto-sans-hebrew/standard.css`, axes wght 100–900 and wdth 62.5–100; Hebrew + Latin about 51 KB in total).
- UI text: wdth 100, weights 400 / 550 / 700.
- Numerals and screen titles: wdth 62.5–75, weights 700–800, the "scoreboard" voice.
- Digits stay tabular at every width and weight I measured: 482 units at wdth 62.5 / wght 800, 515 at 75 / 700, 570 at default.
- It covers niqqud and ₪, and it is on no overused-font list.
- **Risk:** its Latin is the Noto/Open Sans design, so English body text looks plain.
- **Optional Latin companion:** Archivo Variable (wdth 62–125; its served subset keeps `tnum`, verified; about 90 KB), stacked first so digits match in both languages. Not the default.

**Scale.**
- Text roles: 13/20 caption, 16/24 body (Hebrew 16/26), 15/20 label at 600, 20/26 title at 650, 26/32 screen title at wdth 75 / 700.
- Numerals: 32 (set inputs), 56 (current weight), timer `clamp(5rem, 28vw, 9rem)` at wdth 62.5 / 800, line-height 1.

**Shape.** Radius 4 / 8 / 12, concentric. Dark theme uses no shadows (elevation comes from surface steps); the light theme uses a single 2-layer shadow on sheets only.

**Signature moments**
1. **Rest timer.** A full-bleed scoreboard countdown with a draining bar.
   - In the last 10 s the bar turns yellow.
   - At 0 there is a single 240 ms chalk-white "white light" flash plus a haptic.
   - The digits do not roll every second.
2. **PR.** The new numeral gets a red underline mark and the word "PR", on the slow spring, once, with a heavy haptic. No confetti.

### Direction B — "Logbook"

**World.** The paper training log and printed program sheet: pencil numbers, a highlighter on today's line, a red-pen circle around a PR.
- Light is the default here, on cool white paper, **not cream** (cream is the `cream-palette` tell).

**Palette, light**

| Role | OKLCH | Hex | Contrast |
|---|---|---|---|
| paper | 0.982 0.004 240 | #f7f9fc | |
| row | 0.955 0.006 240 | #edf1f4 | |
| rule | 0.885 0.008 245 | #d5dade | |
| control-border | 0.64 0.012 250 | #878d93 | 3.2:1 |
| ink (text and primary fill) | 0.235 0.03 262 | #161e2c | 15.9:1 |
| pencil | 0.50 0.012 255 | #5f646a | 5.7:1; 5.3 on row |
| pencil-ghost (paper only) | 0.545 0.01 255 | #6c7076 | 4.7:1 |
| highlighter (fill only) | 0.925 0.185 122 | #d2f95c | ink on it 13.9:1 |
| red-pen PR | 0.55 0.19 25 | #c92f33 | 5.1:1 |
| blue-ink focus/link | 0.47 0.16 262 | #2454b3 | 6.7:1 |
| tab-A | 0.55 0.15 255 | #2971c6 | 4.65:1 |
| tab-B | 0.56 0.16 50 | #bb5000 | 4.7:1 |
| tab-C | 0.53 0.12 165 | #00815a | 4.7:1 |

**Palette, dark**

| Role | OKLCH | Hex | Contrast |
|---|---|---|---|
| paper | 0.185 0.014 262 | #0f1319 | |
| row | 0.225 0.016 262 | #181c23 | |
| rule | 0.31 0.018 262 | #2b303a | |
| control-border | 0.50 0.018 262 | #5e636e | 3.1:1 |
| ink | 0.93 0.008 240 | #e3e9ed | 15.2:1 |
| pencil | 0.72 0.014 250 | #9ea5ad | 7.5:1 |
| ghost | 0.62 0.014 250 | #80878e | 5.1:1 |
| highlighter | 0.89 0.18 122 | #c7ed55 | |
| red-pen | 0.70 0.17 25 | #f66d67 | 6.5:1 |
| blue-ink | 0.72 0.12 255 | #6fa7ee | 7.5:1 |

**Type: IBM Plex Sans Hebrew**, static weights 400 / 500 / 600 / 700 through Fontsource (about 25 KB per weight for Hebrew + Latin).
- Its digits are tabular by default (600 units).
- **Caveat:** the served Google/Fontsource subsets strip `zero` and `ss01–05`; only `frac` and `liga` remain. For a slashed zero, self-host the full TTF subset with `pyftsubset --layout-features='*'`.
- Optional title face: Frank Ruhl Libre Variable, roman, 700–900, for screen titles only. It adds a family, so it needs a real reason.

**Shape.** Radius 6 / 10 / 14. Ruled hairlines between set rows (structural borders are allowed).

**Signature.** Last session's numbers sit as pencil ghosts inside the inputs. Completing a set draws a highlighter stroke across the row: `scaleX` on the moderate tier, starting from inline-start. The highlighter is used for exactly one thing, the active or completed row.

**Risk.** It is weaker in dark gyms, and the lime gets loud if it leaks into other uses.

### Verdict
Ship **A**. Take B's ghost-previous-values mechanic: it is UX, not costume.

### Font facts behind the choices (measured)

| Font | Digits | `tnum` survives in served subset? | Use |
|---|---|---|---|
| Noto Sans Hebrew | tabular at every weight and width | n/a (already tabular) | A: UI and numerals |
| Heebo | tabular | n/a | Works, but generic (Roboto Latin, the most common Hebrew web font) |
| IBM Plex Sans Hebrew | tabular | `zero`/`ss` stripped | B: UI and numerals |
| Rubik | proportional | yes | Safe fallback; must set `tabular-nums` |
| Open Sans | tabular | — | On the overused list |
| Archivo | needs `tnum` | yes | Optional Latin companion |
| Assistant | not tabular (434/472) | no `tnum` | Never for numbers |
| Secular One, Karantina (basic Latin only), Suez One, Fredoka, Playpen | proportional | no `tnum` | Static display text only |

### Platform notes
- Wrap mixed runs such as `60 × 8` in `<bdi dir="ltr">`.
- Keep Latin "A/B/C" day names in Hebrew mode too; it matches Israeli gym usage.
- Motion tokens are FF's: fast 0.08, moderate 0.16, slow 0.24 with bounce 0.12; exits 0.06 / 0.12 / 0.16.

---

## 5. Screenshot audit checklist

Run it on dark and light, Hebrew and English, at 360 and 390 widths, plus one 200%-font-scale capture.

**Glance and hierarchy**
- [ ] At arm's length, within 3 s, the current exercise, set number, target weight × reps and the remaining rest time are readable.
- [ ] Squint test: one primary element per screen, then 2–3 secondary, the rest muted.
- [ ] One primary button per screen, in the bottom 40%. At most one accent colour visible.

**Type**
- [ ] At most 2 families. All numbers in stacked rows line up column by column; compare 2 logged sets with different digits such as 111 and 888.
- [ ] No text under 13 px (inputs at least 16 px). No letter-spaced or italic Hebrew. No all-caps kicker labels.
- [ ] Headings balanced, no orphans, more space above each heading than below.

**Colour**
- [ ] No pure black or white, no gradients, glows or glass.
- [ ] Spot-check contrast: body 4.5:1, placeholders and ghost values 4.5:1, control borders and focus 3:1.
- [ ] No grey text on coloured fills. PRs and deltas readable without colour.
- [ ] The dark theme is composed (surface steps visible), not an inversion.

**Layout and RTL**
- [ ] 16 px gutters, nothing touching edges or tucked under the notch or gesture bar.
- [ ] No nested cards, container depth at most 2, rhythm alternates tight and loose.
- [ ] In `he`, the layout mirrors: back chevron points right, steppers mirror, sequence progress fills from the right.
- [ ] Not mirrored: clock, check, play/pause and chart time axes.
- [ ] Mixed numbers and units render in the right order ("60 ק״ג × 8").
- [ ] A long name ("Romanian deadlift on Smith machine" / "דדליפט רומני במכונת סמית'") does not overflow at 320 px or at 200% font scale.

**Components and states**
- [ ] Captured: empty (first run, no history for an exercise), loading skeleton, error (invalid weight), offline, completed set, skipped set, PR row, undo snackbar after a delete.
- [ ] Control heights are exactly 56 or 44. Hit areas at least 44 px with 8 px or more between them; check with a touch-target overlay.
- [ ] Concentric radii on nested surfaces. A single radius scale throughout.

**Motion** (screen recordings at normal and 10% speed, plus reduced motion)
- [ ] No load choreography or list stagger. Press is `scale(0.96)`.
- [ ] Sheets enter on the moderate tier and exit faster.
- [ ] Icon swaps keep their slot size. Reduced motion keeps fades and drops movement.
- [ ] The 3D demo pauses off-screen.

**Copy**
- [ ] Buttons are verb + object, gender-neutral in Hebrew.
- [ ] No exclamation marks, emoji, hype or slop words, or em-dash runs.
- [ ] Units use ״/׳. Glossary terms are used consistently.

**Data**
- [ ] Previous-session values visible at the input.
- [ ] Charts: one metric each, points visible, PR marked, no gradient fill, time axis not mirrored, tabular ticks, honest 1–2-point state.
- [ ] No KPI tile strip on Home.

**Android**
- [ ] With the app in the background, the notification-shade timer counts down, ends with a haptic, and offers ±15 s and Skip that work.
- [ ] Tapping the notification returns to the active set.

**Slop sweep**
- [ ] Walk section 3 item by item, then run `npx impeccable detect http://localhost:5173`. Every finding is fixed or waived with a written reason.

---

## 6. Where the sources disagree, and the resolution

| Topic | Disagreement | Resolution |
|---|---|---|
| Motion amount | Taste v1 wants perpetual loops and staggers; Impeccable, UIS and FF reject them for app UI | No loops, no stagger (Operate mode wins) |
| Timing | UIS: no custom easing, ≤200 ms. Impeccable: custom `cubic-bezier(0.16,1,0.3,1)`, 150–250 ms | Use FF's spring tokens as the single system |
| Press scale | Taste v1: 0.98. MIFB: 0.96, never below 0.95 | 0.96 |
| Icon crossfade | MIFB: scale 0.25→1. FF: scale 0.6→1 | FF values, to match the token system |
| Type step ratio | Impeccable Operate: 1.125–1.2. Detector: at least 1.25 between adjacent steps | Fewer roles, steps of 1.2 or more, a big jump to the numerals |
| Recommended fonts | Taste v1 recommends Geist / Satoshi / Outfit | None of them has Hebrew, and Geist is on Impeccable's overused list, so ignore |
| Icon library | Taste minimalist bans Lucide; FF defaults to Lucide | Phosphor (regular/bold/fill) settles it |
