# Research: index and key findings

The full reports are in `docs/research/`. They were produced by parallel research agents on 2026-12-02.

| File | Topic |
|---|---|
| `research/competitors.md` | Teardown of Strong, Hevy, JEFIT, Fitbod, Boostcamp, Alpha Progression, Liftosaur, FitNotes, Setgraph, StrongLifts, Gymshark and MacroFactor. Feature matrix, top 25 features, UX patterns to copy, differentiators |
| `research/user-voice.md` | Reviews, forums and changelogs: ranked pain points, what users love, why they switch, the "must not get wrong" checklist |
| `research/design-principles.md` | Taste Skill, Impeccable, UI Skills, Fluid Functionalism. A 68-rule book, the AI-slop tells, two visual directions (A "Platform" chosen) and a screenshot audit checklist |
| `research/component-libs.md` | shadcn/Base UI, Motion, GSAP, Magic UI, Aceternity, React Bits, Uiverse, Rare UI, 21st.dev, sonner, NumberFlow. Measured bundle sizes and patterns |
| `research/android-timer.md` | Background rest timer on Android (chronometer notification, exact alarms, Android 16 Live Updates), plus iOS and PWA limits, plugin code and CI |
| `research/training-science.md` | e1RM, progression, rest periods, warm-up, plates, weekly volume, PR edge cases, bench angles |
| `research/exercises-*.json` | Bilingual coaching content and biomechanics for 44 exercises |

## The findings that shaped the product
- **Nobody combines a serious logger with rotatable 3D demos.** Muscle & Motion has 3D but no log, and Alpha Progression markets "no AI animation" filmed video.
- **None of the tracker apps checked offers Hebrew.** Hevy ships 12 languages without it. Android RTL bugs come up in Trainerize.
- **The top anger points:**
  - paywalls, especially retroactive ones (24% of 1–3★ reviews);
  - a rest timer that dies in the background (Hevy rolled back its Android notification; Fitbod's timer paused when the screen dimmed);
  - data loss.
- **Logging speed is the moat:** 1 tap for "same as last time", previous values shown as ghost text, a custom number pad with steppers.
- **Users want machine settings (seat, pin, pulley height) remembered per exercise.** No app models this well, yet the owner's program is about 70% machines and cables.
- **Design** for the use scene: phone at arm's length, 2–3 s glances, dim or glaring light. That means dark by default, huge tabular numerals, bottom-zone actions and one accent per view.
