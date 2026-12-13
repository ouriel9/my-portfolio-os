## UI and motion library decision for Spotter, then called Forma (verified 2026-12-02)

**How this was checked.** These sites are blocked by this session's network, so I couldn't fetch them directly: ui.shadcn.com, motion.dev, gsap.com, magicui.design, reactbits.dev, rareui.com and bundlephobia. Facts come from four places:
- **npm registry:** versions, dates and licenses.
- **GitHub raw files:** changelogs, LICENSE files and READMEs.
- **Installed packages:** the docs bundled in `@base-ui/react`, and type definitions.
- **My own bundle measurements:** esbuild 0.28.2 `--minify`, React externalized, `gzip -9`. Each figure is the package bundled on its own; shared dependencies overlap when combined.

Anything not checked this way is marked (memory) or (search).

### Bottom line: install list
```
motion@14.14.0                 # MIT. Only animation engine (React import path "motion/react", plus "motion/react-m")
@base-ui/react@1.9.0           # MIT. Primitives, pulled in through the shadcn CLI
shadcn@4.23.1 (CLI only)       # npx shadcn@4.23.1 init -t vite --base base --rtl
sonner@2.0.8                   # MIT. Toasts with undo
@number-flow/react@0.6.2       # MIT. Animated digits (timer, counters)
d3-shape@3.2.1                 # ISC. Curve generator only (4.2 KB gz); write your own linear scale
@capacitor/haptics@8.0.2       # Real haptics. Use 9.0.0 only if the app moves to Capacitor 9 (released 2026-11-30, 2 days ago). Current Capacitor 8 line is 8.3.7.
@capacitor/app@8.1.2           # Android hardware back button closes the top sheet
tailwindcss@4.3.5, tw-animate-css@1.4.0, class-variance-authority@0.7.1, cn@0.5.2
```
shadcn 4.21+ generates `export { cn } from "cn"`, which replaces clsx + tailwind-merge.

**Do not install:**
- `vaul`
- `gsap` and `@gsap/react`
- `recharts`, `@visx/*`, `uplot`
- `@dnd-kit/*`
- `react-aria-components`
- `radix-ui`
- `react-swipeable-list`, `@use-gesture/react`
- Any components copied from Magic UI, Aceternity, React Bits, Uiverse, Rare UI or 21st.dev

### Measured bundle sizes (gz)

| Package / combination | gz |
|---|---|
| motion (`motion` + `AnimatePresence`) | 48.7 |
| motion with `Reorder`, `useReducedMotion`, `MotionConfig` | 53.5 |
| motion `LazyMotion` + `m` shell, no features | 5.3 |
| motion `domMin` / `domAnimation` / `domMax` | 28.7 / 31.2 / 46.7 |
| motion hooks only | 27.4 |
| gsap core + `useGSAP` | 27.5 |
| gsap + Draggable + Inertia | 42.2 |
| Base UI Drawer | 37.7 |
| Base UI Drawer + Tabs + ToggleGroup + Switch + NumberField + DirectionProvider | 53.9 |
| same, plus Menu + Dialog (pulls in floating-ui) | 92.0 |
| Base UI Toast | 25.7 |
| radix-ui Dialog + Tabs + ToggleGroup + Switch + DropdownMenu + Direction, plus vaul | 43.9 |
| react-aria-components (12 components) | 58.5 |
| sonner | 9.4 |
| @number-flow/react | 6.1 |
| recharts line chart | **118.4** |
| visx line chart | 20.7 |
| uPlot | 22.5 |
| d3-scale + d3-shape | 16.0 |
| d3-shape only | 4.2 |
| dnd-kit classic (core + sortable) | 14.4 |
| @dnd-kit/react | 37.7 |
| lucide, 10 icons | 2.5 |
| phosphor, 10 icons | 4.8 |

**Rule:** don't use Base UI Menu, Popover or Select. They pull in floating-ui (about +38 KB). On mobile, every picker should be a bottom sheet (Drawer) instead.

### Library by library

**shadcn/ui** (CLI 4.23.1, 2026-11-25). Use it, on Base UI.
- Tailwind v4 and React 19 supported since Feb 2025. `tailwindcss-animate` was replaced by `tw-animate-css` in Mar 2025.
- `--rtl` flag (since 3.8.0, Jan 2026) rewrites classes to logical properties (`ms-`/`pe-`/`start-`).
- `--base base|radix` since 4.0 (Mar 2026). **Base UI became the default in 4.13.0 (Jul 2026).**
- `npx shadcn eject` exists since 4.9.
- Components to add: `drawer`, `dialog`, `alert-dialog`, `toggle-group`, `switch`, `field`, `input`, `sonner`. Add `tabs` only if there is a real tab widget.
- Base-flavour drawer uses `@base-ui/react/drawer`. Radix-flavour drawer still uses vaul, which is one more reason to pick Base UI.
- `sonner.tsx` imports `next-themes`. Swap it for the app's own theme hook (Vite, not Next).
- Restyle everything. Default shadcn styling plus lucide icons is the most recognizable "AI app" look. Prefer Phosphor (bold/fill weights) or custom glyphs.

**Base UI** (`@base-ui/react` 1.9.0). MIT; 1.0 stable since 2025-12-11; Drawer stable since 1.3.0 (Mar 2026). Drawer features, from the bundled docs:
- Swipe-to-dismiss with `swipeDirection`.
- `snapPoints` (fractions, px or rem), plus `snapToSequentialPoints`.
- Nested drawers.
- CSS variables `--drawer-swipe-progress` and `--drawer-swipe-strength`.
- `data-base-ui-swipe-ignore="x"` to opt child elements out of the dismiss swipe.
- **`Drawer.VirtualKeyboardProvider`**, which keeps the focused input visible when the Android keyboard opens. This matters for the weight/reps sheet.

Other parts to use:
- `DirectionProvider` for RTL.
- `NumberField`: `locale`, `format`, `step`/`smallStep`/`largeStep`, `ScrubArea`, and `onValueCommitted`, which writes once per gesture. Use it for the edit-set sheet.
- `ToggleGroup`: `value: string[]`, `onValueChange(groupValue)`, `multiple` defaults to false.

Integrating Motion with Base UI: put `keepMounted` on `Portal` and use `render={<m.div/>}`. Base UI waits for exit animations that include opacity.

**Motion** (`motion` 14.14.0, 2026-11-13, MIT). The only animation library.
- **Majors:** v13 (2026-08-05) only removed the optional `@emotion/is-prop-valid`. v14 (2026-10-02) only removed internal compatibility APIs. The public API from 12.x is unchanged.
- **Imports:** `motion/react`, and `motion/react-m` for LazyMotion. `m.Reorder` is LazyMotion-compatible since 14.7.
- **Features that matter for Forma:**
  - Reorder: RTL support and multi-axis (13.1); keyboard grab-and-move (14.6); Home/End (14.10).
  - **`tap` prop (14.10)**, verified in the typings: `tap={{hold:0.5}}` gives long press; `tap={{repeat:0.1}} onTap={inc}` gives an auto-repeat stepper.
  - Drag `x` automatically sets `touch-action: pan-y` (verified in source), so vertical scroll keeps working.
  - `layoutRoot` scoping for `layoutId` (14.7). Use it inside transformed sheets.
  - Hardware-accelerated transforms (14.2).
  - `useReducedMotion` and `<MotionConfig reducedMotion="user">`.
  - `motion/three` `threeEffect` (13.2, 2 KB) can animate three.js objects and uniforms. Optional; plain r3f `useFrame` is enough for the mannequin.
- AnimateNumber and Ticker are paid Motion+. Not needed, because NumberFlow covers this for free.

**GSAP** (3.15.1; 4.0.0-beta.5 on the `beta` tag, 2026-11-30). Don't use.
- Confirmed free since 2025-04-30, after the Webflow acquisition, including all former Club plugins (SplitText, MorphSVG and the rest) and commercial use.
- The npm license field says "Standard 'no charge' license". It is not OSI open source.
- (Search) The license defines "Competitive Products" as visual no-code animation builders similar to Webflow, and use in those needs Webflow's permission. That doesn't apply to Forma.
- It duplicates Motion (+27.5 to 42 KB), and its imperative timelines fit poorly with React state.

**vaul** (1.1.2). **Avoid.** Its README now says "This repo is unmaintained". Last publish 2024-12-14. Base UI Drawer replaces it.

**sonner** (2.0.8, 2026-08). Use it.
- Verified in typings: `dir: 'rtl'|'ltr'|'auto'`, `swipeDirections`, `mobileOffset`, `position`.
- Undo: `toast(t('setDeleted'), { action: { label: t('undo'), onClick: restore } })`.
- Settings: `position="top-center"` (keeps the bottom thumb zone clear), `offset` = safe-area top, `swipeDirections={['top']}`.
- Base UI Toast (25.7 KB gz) is heavier and lower-level.

**@number-flow/react** (0.6.2). Use it.
- Animates digits with the Web Animations API (custom element).
- Verified in source: it forces `direction:ltr` internally, which is safe inside RTL, and defaults to `respectMotionPreference: true`.
- Exports: `NumberFlowGroup`, `trend`, `digits`, `isolate`, `prefix`/`suffix`, the `continuous` plugin, `willChange`, and `animated`.
- Non-Latin digits are unsupported. That's fine for Hebrew, which uses Western digits.

**Radix** (`radix-ui` 1.8.1). Fine quality, but no longer shadcn's default, and its drawer needs vaul. Skip it, and don't mix it with Base UI.

**react-aria / react-aria-components** (3.54.0 / 1.23.0, Apache-2.0). Best-in-class i18n and press handling. But the set is 58.5 KB gz and duplicates Base UI. Use only its "iOS List View" example (Motion `drag="x"` swipe-to-delete with a keyboard-focus fallback) as the reference pattern.

**Component and inspiration sites (use only for ideas, never as dependencies):**

| Site | License | Verdict |
|---|---|---|
| **Magic UI** | MIT (verified) | NumberTicker is a decorative spring count-up, not for live timers. AnimatedCircularProgressBar is about 30 lines to write ourselves. Particles, Meteors, BorderBeam, ShineBorder, AnimatedGradientText and RetroGrid are the AI-template look. |
| **Aceternity UI** | Per-item, author-held license; no blanket MIT (search). Pro is paid. | Spotlight, aurora, beams, lamp, sparkles and 3D cards are SaaS-landing decoration, and costly on GPU. Avoid. |
| **React Bits** | MIT + Commons Clause (verified): commercial use inside an app is allowed; redistributing the components is not. | Mostly WebGL backgrounds and text effects (often GSAP/ogl). Avoid. |
| **Uiverse** | MIT (verified, galaxy repo) | Hand-made HTML/CSS snippets of uneven quality. Use at most as ideas for checkbox/check micro-animations. |
| **Rare UI** | GitHub repo `Codewithswappy/RareUI` now brands itself **"ShitUI" (shitui.in)**. License is MIT + Commons Clause + **mandatory visible attribution "ShitUI" with a link** (verified). rareui.com itself was unreachable. | That attribution is a brand risk for a consumer app. Avoid. |
| **21st.dev** | Repo MIT; each community component has its own license and author. The "21st MCP" (formerly Magic MCP) needs an API key. | Browse for ideas; don't depend on it. |

### Patterns for one-handed logging mid-workout

**1. Providers**
```tsx
// motion-features.ts
export { domMax as default } from "motion/react";
// App.tsx
const features = () => import("./motion-features").then(r => r.default);
<DirectionProvider direction={dir}>
  <MotionConfig reducedMotion="user" transition={{ type: "spring", visualDuration: 0.28, bounce: 0.12 }}>
    <LazyMotion features={features} strict>{children}</LazyMotion>   {/* strict => use m.* only */}
  </MotionConfig>
</DirectionProvider>
```
This costs 5.3 KB up front; `domMax` (needed for drag and layout) arrives asynchronously.

**2. Sliding segmented control**
For split A/B/C, kg/lb, chart metric (e1RM / Max / Volume) and range (1M / 3M / 1Y / All):
```tsx
<LayoutGroup id={id}>
<ToggleGroup value={[v]} onValueChange={g => g[0] && setV(g[0])} className="grid grid-flow-col auto-cols-fr p-1 rounded-full bg-muted">
  {opts.map(o => <Toggle key={o} value={o} className="relative h-11 active:scale-[.97] transition-transform">
     {v === o && <m.span layoutId="pill" className="absolute inset-0 rounded-full bg-card" />}
     <span className="relative">{label(o)}</span></Toggle>)}
</ToggleGroup></LayoutGroup>
```
The bottom navigation bar is router links with `aria-current` and the same `layoutId` indicator. It is not a Tabs widget.

**3. Bottom sheets**
- Use Base UI Drawer for the set editor, exercise picker, "more" actions and every menu.
- Set editor: `snapPoints={['22rem', 1]}`, wrapped in `Drawer.VirtualKeyboardProvider`.
- Inputs: `inputMode="decimal"`, or a custom keypad with ±2.5/±5 buttons that avoids the OS keyboard altogether.
- Put `layoutRoot` on the popup content if anything inside it uses `layoutId`.
- Android back: `App.addListener('backButton', …)` closes the topmost open sheet, tracked in a global overlay stack. Otherwise it navigates back.

**4. Rest timer: digits and ring**
- Drive everything from a persisted `endAt` timestamp, never from accumulated `setInterval` ticks.
```tsx
<span dir="ltr" className="tabular-nums"><NumberFlowGroup>
  <NumberFlow value={Math.floor(left/60)} trend={-1} />
  <NumberFlow value={left%60} trend={-1} digits={{1:{max:5}}} format={{minimumIntegerDigits:2}} prefix=":" />
</NumberFlowGroup></span>
```
- Pass `animated={document.visibilityState==='visible'}`.
- Ring: `const p = useMotionValue(1)`, then `animate(p, 0, { duration: (endAt-Date.now())/1000, ease: "linear" })` and `<m.circle style={{ pathLength: p }} className="-rotate-90 origin-center"/>`. Re-run the animation on +15s or -15s.
- **Do not mirror the ring in RTL.** Material says circular time (clocks) keeps its direction.

**5. Swipe-to-delete set or exercise row** (custom, about 60 lines, no extra dependency)
- Use the sign `s = isRTL ? 1 : -1`, because the trailing edge flips in RTL.
- Props: `drag="x"`, `dragDirectionLock`, `dragConstraints` limited to the trailing side, and `dragElastic` of 0 on the leading side and 0.5 on the trailing side.
- In `onDragEnd(_, i)`:
  - If `i.offset.x*s > 0.6*width` or `i.velocity.x*s > 900`: delete.
  - Otherwise snap to the revealed width when `offset*s > W/2` or `velocity*s > 300`; else snap to 0.
- Delete is a soft delete in Dexie, then a sonner Undo toast, then purge.
- Exit: `<AnimatePresence initial={false}>` with `exit={{height:0, opacity:0}}`, and `layout` on siblings. That's fine for fewer than about 20 rows.
- Rows inside a Drawer need `data-base-ui-swipe-ignore="x"`.
- Always provide a non-gesture path as well: a "⋯" button or edit mode. Needed for accessibility and keyboard users.

**6. Drag-to-reorder: Motion Reorder, not dnd-kit**
- dnd-kit classic: last release Dec 2024, +14.4 KB.
- `@dnd-kit/react`: still 0.5.3 (pre-1.0), +37.7 KB.
- Motion Reorder adds about 5 KB on top of Motion, and has RTL and keyboard support.
```tsx
<m.Reorder.Group axis="y" values={ids} onReorder={setIds} layoutScroll className="overflow-y-auto">
  {ids.map(id => <Row key={id} id={id}/>)}</m.Reorder.Group>
// Row: const c = useDragControls();
<m.Reorder.Item value={id} dragListener={false} dragControls={c} onDragEnd={persistOrder}>
  … <button className="touch-none size-11" aria-label={t('reorder')} onPointerDown={e => c.start(e)}><Grip/></button>
</m.Reorder.Item>
```
- Write to Dexie once in `onDragEnd`, not on every `onReorder` frame.
- Only use dnd-kit if moving items between lists (between days) is ever needed. Even then, a "Move to day…" sheet is the better UX.

**7. Press feel and haptics**
- Use CSS rather than per-row Motion: `transition-transform duration-100 ease-out active:scale-[.97]`, `-webkit-tap-highlight-color: transparent`, and hover styles only inside `@media (hover:hover)`.
- Stepper buttons: `<m.button tap={{ repeat: 0.08 }} onTap={inc}>`. Test whether the first press fires immediately.
- Long press to edit: `tap={{ hold: 0.4 }}`.
- Haptics (Capacitor):
  - `Haptics.impact({style: ImpactStyle.Light})` when a set is checked.
  - `Haptics.selectionChanged()` on stepper repeats and chart scrub steps (throttled).
  - `Haptics.notification({type: NotificationType.Success})` on a PR.
- PWA fallback: `navigator.vibrate?.(8)`. Android Chrome only; iOS Safari has none (memory).

**8. Progress charts: custom SVG plus `d3-shape`**
- Recharts costs 118 KB gz, needs touch workarounds and has no RTL support (search). visx and uPlot are workable but heavy, and uPlot's canvas makes typography and theming, touch scrubbing and RTL all do-it-yourself.
- Use `line().curve(curveMonotoneX)` and `area()`, with a hand-written linear scale. For RTL, swap the range to `[W-pad, pad]`. Material: linear time is mirrored in RTL, so the newest point is on the left in Hebrew. Keep it as one prop, so it can flip if testing disagrees.
- Scrubbing:
  - SVG with `style={{touchAction:'pan-y'}}`, so vertical page scroll still works and horizontal drags scrub.
  - On `pointerdown`: `setPointerCapture`. On `pointermove`: binary-search the precomputed x positions for the nearest index. When the index changes: set the active point and fire a haptic tick.
  - Show the value in a **fixed readout above the chart** (big value + date, Stocks-app style), not a floating tooltip under the thumb.
  - End on `pointerup`/`pointercancel`.
- Numbers and dates: `Intl.NumberFormat('he-IL')` and `Intl.DateTimeFormat(locale, {day:'numeric', month:'short'})`.
- Accessibility: arrow keys move the active point; `aria-live="polite"` readout; and a hidden table.
- Draw-in animation with `pathLength` only on first mount, skipped under reduced motion.
- If a range has more than about 200 points, downsample with LTTB.
- The same component in miniature works as a sparkline on exercise rows.

### What to avoid
- Animated or mesh gradients, purple–blue glows, aurora, beams, particles, meteors, spotlights, shimmer text, glowing borders.
- `backdrop-filter: blur` on sticky headers or long scrolling lists (costly on low-end Android GPUs). Animating `box-shadow` or `filter`.
- `motion.*` on every row of the history list, and `layout` on lists longer than about 30 items.
- Confetti for PRs. Use a restrained check animation, a NumberFlow delta and a success haptic instead.
- Hover-dependent affordances (useless on touch).
- Bare emoji as icons.
- Stock lucide-plus-shadcn defaults left unstyled.

### Sources
- [Webflow: GSAP becomes free](https://webflow.com/blog/gsap-becomes-free)
- [GSAP README](https://raw.githubusercontent.com/greensock/GSAP/master/README.md)
- [GSAP license DB](https://scancode-licensedb.aboutcode.org/gsap-standard-no-charge-2025.html)
- [Motion CHANGELOG](https://raw.githubusercontent.com/motiondivision/motion/main/CHANGELOG.md)
- [Motion Reorder docs](https://motion.dev/docs/react-reorder) (search snippets)
- [shadcn CLI CHANGELOG](https://raw.githubusercontent.com/shadcn-ui/ui/main/packages/shadcn/CHANGELOG.md)
- [shadcn base drawer](https://raw.githubusercontent.com/shadcn-ui/ui/main/apps/v4/registry/bases/base/ui/drawer.tsx)
- [shadcn Tailwind v4 changelog](https://ui.shadcn.com/docs/changelog/2025-02-tailwind-v4)
- Base UI docs bundled in `@base-ui/react@1.9.0` (`docs/react/components/drawer.md`, `number-field.md`, `toggle-group.md`, `utils/direction-provider.md`)
- [vaul README](https://raw.githubusercontent.com/emilkowalski/vaul/main/README.md)
- [sonner README](https://raw.githubusercontent.com/emilkowalski/sonner/main/README.md)
- [dnd-kit README](https://raw.githubusercontent.com/clauderic/dnd-kit/main/README.md)
- [React Bits LICENSE](https://raw.githubusercontent.com/DavidHDev/react-bits/main/LICENSE.md)
- [Magic UI LICENSE](https://raw.githubusercontent.com/magicuidesign/magicui/main/LICENSE.md)
- [RareUI/ShitUI LICENSE](https://raw.githubusercontent.com/Codewithswappy/RareUI/main/LICENSE)
- [Uiverse galaxy README](https://raw.githubusercontent.com/uiverse-io/galaxy/main/README.md)
- [Aceternity licence](https://ui.aceternity.com/licence)
- [21st MCP](https://21st.dev/mcp.md)
- [React Aria iOS list example](https://react-aria.adobe.com/examples/ios-list)
- [Material bidirectionality](https://m2.material.io/go/design-bidirectionality)
- [Wikimedia Codex bidi](https://doc.wikimedia.org/codex/latest/style-guide/bidirectionality.html)
- [NumberFlow docs (context7)](https://context7.com/websites/number-flow_barvian_me/llms.txt?tokens=10000)
- npm registry for every version, date and license above