# Decision log

| # | Decision | Why |
|---|---|---|
| D1 | The program's second chest exercise is **Decline** barbell bench press (raise the foot end of a flat bench). **Incline** is one tap away as an alternative. **Angle: about 15° (10–20° range).** On a ~120 cm bench, raise the seat end about 31 cm (10° ≈ 21 cm, 20° ≈ 41 cm) on one stable base, with feet anchored. | The request said both "negative slope / plates under the seat" (decline) and "butt lower than upper body" (incline). Two of the three clues point to decline. Research shows no reliable lower-chest advantage of decline over flat, and a 30° incline adds upper-chest stimulus (Lauver 2016; Rodríguez-Ridao 2020). So the exercise notes suggest trying the 30° incline, but the owner's choice stays. |
| D2 | "Roman bench" with elbows on a front pad = **Preacher curl machine** (ספסל כומר). | The described movement is a preacher curl. The Roman chair is the back-extension bench, which the program already includes. |
| D3 | "The reverse machine for hamstrings" = **Seated leg curl**; lying leg curl is offered as an alternative. | Seated is the most common partner to the leg extension machine, and evidence slightly favours it for hypertrophy (Maeo 2021). |
| D4 | Rear delt "pulley a bit above the shoulder, pulling back" = **Face pull**; cable reverse fly is the alternative. | Matches the single-pulley, pull-back description. |
| D5 | Lateral raise "with both low pulleys" = **bilateral cable lateral raise** in a crossover station. | As described. |
| D6 | Rep ranges and rests in the seeded program follow research defaults. Weights are left empty for the first session. | The user didn't specify reps or weights. The first session establishes the baseline and the app remembers it from then on. |
| D7 | Weights are stored in kg. Dumbbells are logged **per hand** and volume counts ×2. | A clear convention avoids the volume-distortion complaint (user-voice P11). |
| D8 | Bodyweight exercises log **added** load (+) or assistance (−). Effective load = bodyweight + added. Assistance never produces a weight PR. | Avoids Hevy's false-PR bug for assisted pull-ups. |
| D9 | Charts keep time running **left → right** in Hebrew too. Only labels and controls are RTL. | Material and Wikimedia Codex guidance; it matches how Israelis read financial and spreadsheet charts. |
| D10 | Hash routing (`#/…`) with path-segment tabs (no query strings). | One build works on GitHub Pages, inside the Capacitor WebView and from file://. |
| D11 | Capacitor **8.3.7**, not 9.0.0. | 9.0.0 was released 2 days before this work started; the plugin ecosystem (keep-awake) targets 8. |
| D12 | UI primitives come from **Base UI** directly (no shadcn CLI: its registry is unreachable from the build sandbox, and its stock look is an AI tell anyway). Icons are Phosphor. Toasts are sonner. Charts are custom SVG + d3-shape. | See research/component-libs.md. |
| D13 | Exercise demos are a **procedural 3D mannequin** (our own geometry). No third-party models, GIFs or videos. | No licensing risk for mass distribution. Lets the user view any angle and highlights the working muscles. |
| D14 | Hebrew UI copy uses **verbal nouns** for actions ("התחלת אימון", "שמירה"). | Gender-neutral and idiomatic for Israeli UIs. |
| D15 | The workout names "A/B/C" stay Latin in Hebrew mode. | Matches Israeli gym usage. |
| D16 | Progression and PR rules follow research/training-science.md: feasibility check on weight jumps, per-set rep targets, break detection, deloads that always reduce, and PRs from ≤ 10 performed reps that are never RPE-adjusted. Assisted sets only earn "less assistance" PRs. Weekly volume is counted per muscle (primary 1, secondary 0.5). | Research found concrete bugs in the first version (no-op deloads, false PRs on assisted pull-ups, RPE-inflated PRs). |
