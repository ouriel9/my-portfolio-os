# Spotter UI — design system (Direction A "Platform")

Rulebook: `docs/research/design-principles.md`. Live gallery: **`#/dev/ui`** (theme + language switches).
Import components from `@/ui`, icons from `@/ui/icons`, motion from `@/ui/motion`, haptics from `@/native/haptics`.

## 1. Tokens (`src/styles/index.css`)

Tailwind's default palette, font sizes, radii, shadows and easings are **removed**. Only these exist.

| Group | Utilities | Notes |
|---|---|---|
| Surfaces | `bg-bg` `bg-surface` `bg-raised` `bg-sunk` `bg-pill` | Dark: elevation = lighter step, no shadows. `sunk` = recessed tracks/wells |
| Overlays | `bg-tonal` (ink 10 %) · `active:bg-press` (ink 8 %) · `bg-scrim` | Tonal = secondary fills; press = pressed rows |
| Lines | `border-line` (hairlines) · `border-control` (input/control borders, ≥3:1) | |
| Text | `text-ink` · `text-ink-2` · `text-ink-3` | ink-3 is the lowest allowed for text/placeholders (≥4.5:1) |
| Action | `bg-primary` + `text-on-primary` · `outline-focus` / `border-focus` | Primary = chalk white (dark) / ink (light) |
| Meaning | `text-danger` · `text-pr` / `bg-pr` · `text-success` | Red = PR + destructive ONLY. Success = rare confirmations |
| Days | `bg-day-a/b/c` + `text-on-day-a/b/c` | A blue · B yellow · C green (plate code). Chips/dots, never side stripes |
| 3D | `--color-muscle` · `--color-muscle-soft` | Primary / secondary muscle highlight. Read with `getComputedStyle(document.documentElement).getPropertyValue('--color-muscle')` |
| Snackbar | `bg-snackbar` `text-on-snackbar` | Toasts only |

Light theme = `:root[data-theme='light']` (set by `applyTheme()`); variants `dark:` / `light:` follow `data-theme`.
Native APIs that can't parse oklch use the hex mirrors: dark bg `#100e0d`, light bg `#f8f6f5`.

**Type roles** (one family: Noto Sans Hebrew Variable; condensed = same family's `wdth` axis)

| Role | Class | Size / weight |
|---|---|---|
| Caption / meta | `text-caption` | 13/20 |
| Body | `text-body` | 16/24 (Hebrew 16/26) |
| Label (buttons, row labels) | `text-label` | 15/20 · 600 |
| Title (sections, sheets) | `text-title` | 20/26 · 650 |
| Screen title | `text-screen-title font-condensed` | 26/32 · 700 · wdth 75 |
| Numerals | `text-num` 32 · `text-num-lg` 56 · `text-num-timer` clamp(80–144) | line-height 1 |

Numeral utilities: `num` (tabular), `num-condensed` (wdth 75), `num-compressed` (wdth 62.5, timer). Prefer `<Num>`.

**Shape** `rounded-sm` 4 · `rounded-md` 8 · `rounded-lg` 12 · `rounded-full`. Concentric: outer = inner + padding (12 = 8 + 4).
**Spacing** 4-px scale, use 1/2/3/4/6/8/12/16 (4…64 px). 4–8 inside a group, 24–32 between groups. 16-px side gutter (`px-4`).
**Control heights** exactly two: **56** (`h-14`, logging path, sheet footers) and **44** (`h-11`). Text controls use them as minimums (`min-h-14` / `min-h-11`) so large text wraps and grows instead of clipping; `Button` already does.
**Text fields** one height per context: **44** (`TextField` default `size="md"`, `TextArea`) in every form and sheet (names, notes, setup values, search); **56** (`size="lg"`) only on the logging path, beside 56-px logging controls. Use `@/ui` `TextField`/`TextArea`/`fieldClass`, never a local copy.
**Motion** `duration-fast|moderate|slow` (+ `-exit`), `ease-spring`, `ease-spring-bounce`, `ease-exit`, `press` (scale .96). JS: `spring.fast|moderate|slow`, `exit.*`, `iconSwap` from `@/ui/motion`.
**Layers** `z-sticky` 10 · `z-timer` 20 · `z-sheet` 30 · `z-toast` 40 · `z-modal` 50.
**Safe area** `pt-safe` `pb-safe` `mb-safe`, vars `--safe-top` `--safe-bottom`; `pb-shell` clears the tab bar (`--shell-bottom`, measured).
**Bottom insets** (published on `<html>`, read by bottom toasts): `--shell-bottom` (tab bar + workout bar), `--rest-dock-h`, `--pad-dock-h`, `--sticky-action-h` (a screen's pinned bottom action: call `useStickyActionInset(ref)` on it; a sticky one is also cleared while it still sits in the page flow near the bottom).
**Misc** `hit-44` (extends a small control's hit area to 44 px), `sr-only-live`.

## 2. Components

```ts
Button({ variant?: 'primary'|'secondary'|'ghost'|'destructive', size?: 'lg'|'md', block?, loading?, icon?, iconEnd?, ...button })
buttonClass({ variant, size, block, className })      // style a <Link> like a button
IconButton({ label: string /*required*/, icon, variant?: 'ghost'|'secondary'|'primary', size?: 'sm'|'md'|'lg', pressed? })  // sm = fixed 44 px
Sheet({ open?, defaultOpen?, onOpenChange?, onOpenChangeComplete?, trigger?, title, description?, hideTitle?,
        showClose? = true, headerEnd?, footer?, snapPoints?, snapPoint?, defaultSnapPoint?, onSnapPointChange?,
        keyboardAware?, dismissible? = true, fullHeight?, initialFocus?, className?, contentClassName?, children })
SheetClose                                             // Base UI Drawer.Close; render={<Button …/>}
ConfirmDialog({ open?, defaultOpen?, onOpenChange?, trigger?, title, description?, confirmLabel, cancelLabel?,
                onConfirm, destructive? = true })
SegmentedControl<V>({ value, onValueChange, options: {value, label, icon?, ariaLabel?, disabled?}[], label,
                      size?: 'md'|'lg', block? = true, disabled? })
Switch({ checked, onCheckedChange, label?, disabled?, id? })
Chip({ selected, onToggle, children, leading?, disabled?, locked?, block?, role?: 'radio'|'checkbox' })   // 44 px toggle chip
ChipGroup({ label, single?, scroll?, children })      // wraps; scroll = one sideways-scrolling line
CHIP_UNIT                                              // unitClassName for a <Num> inside a chip
Stepper({ value: number, onValueChange, label, step? = 1, min? = 0, max?, unit?, format?, size?: 'lg'|'md',
          onValueClick?, disabled? })
TextField({ label, value, onValueChange?, onChange?, hint?, error?, hideLabel?, size?: 'md'|'lg', ...input })   // 44 (default) / 56 (logging path)
TextArea({ label, value, onValueChange?, onChange?, hint?, error?, hideLabel?, rows? = 3, ...textarea })
fieldClass                                             // look of a text control, for custom inputs
NumberPad({ value: string, onValueChange, allowDecimal? = true, maxDecimals? = 2, maxIntegerDigits? = 4, step?,
            min? = 0, max?, onNext?, onDone?, nextLabel?, doneLabel?, decimalKey?: '.'|',', editKey?,
            captureKeyboard?, disabled?, compact? })   // keys capped at 56 px; compact: 44–56 px
NumberPadDisplay({ value: string, placeholder?, unit?, label, active?, invalid?, error?, onClick?, size?: 'num'|'md' })
ListGroup({ title?, footer?, action?, insetDividers? = true, bare?, children })   // bare: no hairlines above/below (inside a Collapsible)
ListRow({ label, description?, detail?, icon?, onClick?, href?, chevron?, switch?: {checked, onCheckedChange},
          trailing?, selected?, destructive?, disabled?, size?: 'lg'|'md' })
PageHeader({ title, compactTitle?, compactTitleShort?, back?: boolean|string|(() => void), backLabel?, actions?, subtitle?, leading?, compact? })
                                                       // compactTitleShort ("A") replaces the compact title when it would be cut
                                                       // compact title never overlaps actions; the bar row gets
                                                       // data-tight (actions may wrap) when even back + actions don't fit:
                                                       // hide secondary actions there with `[[data-tight]_&]:hidden`
Section({ title?, description?, action?, gutter? = true, children })
Collapsible({ title, summary?, meta?, leading?, open?, defaultOpen?, onOpenChange?, lazy? = true, level?, id?, panelClassName?, children })
                                                       // accordion row: 56 px header, summary while closed, animated height;
                                                       // children mount on first open. CollapsibleGroup = hairline above the first row
DayTag({ index, label, size?: 'sm'|'md'|'lg', variant?: 'chip'|'dot' })  · dayTone(i) · dayColorVar(i)
SetKindBadge({ kind: SetKind, number?, done? })
PRMark({ children?, animate?, hideLabel? })
Num({ value: number|string|null, unit?, size?: 'inherit'|'num'|'num-lg'|'timer', condensed?: boolean|'compressed',
      maxDecimals? = 2, sign?, placeholder? })         · formatNum(value, maxDecimals, sign)
Weight({ kg, showUnit? = true, sign?, size?, condensed? })   // canonical kg → user's units + localized unit
Duration({ seconds, format?: 'clock'|'minutes'|'seconds', size?, condensed? })   · formatClock(sec)
EmptyState({ title, description?, icon?, action?: {label, onClick, variant?, icon?}, fill? })
Skeleton({ className }) · SkeletonText({ lines? }) · SkeletonRow({ leading? }) · SkeletonGroup({ label?, children })
Toaster() (mounted in App) · toast(msg, opts) (top) · toastUndo(msg, onUndo, opts?) / toastAction(msg, {label, onClick}, opts?) (bottom, above the tab bar / rest timer / keypad / sticky action;
  TOP while any layer from app/overlays is open, behind a sheet too tall to leave room) · toastError(msg, opts?) (top; placed like Undo when it has an action)
  · toastPinned(msg, {label, onClick}) (top, never times out, "Not now" closes it: the update prompt)
useStickyActionInset(ref)                              // a screen's pinned bottom action: bottom toasts sit above it
useUnits() · useUnitLabel() · useWeightFormatter()       // (kg, withUnit?) => "82.5 ק״ג" for plain strings
useAutoRepeat(action, { delay?, interval?, fastInterval?, accelerateAfter?, disabled? })  // spread on a <button>
```

Icons (`@/ui/icons`): curated Phosphor `XxxIcon` exports + `DirIcon({ icon, ...props })`, `BackIcon`, `ForwardIcon`.
Motion (`@/ui/motion`): `m`, `AnimatePresence`, `LayoutGroup`, `spring`, `exit`, `iconSwap`, `MotionProvider` (mounted).
Haptics (`@/native/haptics`): `tap()` `select()` `success()` `warning()` `heavy()` (+ `haptics` object, `setHapticsEnabled`).
Shell (`@/app/*`): `useOverlay(open, close)` / `pushOverlay(close)` (overlays.ts), `goBack(fallback)` / `canGoBack()` (navigation.ts),
`ActiveWorkoutBar` (ActiveWorkoutBar.tsx — the workout module replaces the placeholder; contract in its header comment).

## 3. Rules for feature code

**Screens**
- Every screen starts with `<PageHeader>` (it owns the top safe area). `<main>` already clears the bottom bar; don't add your own bottom padding for it.
- Tab bar is hidden on `/workout*`, `/onboarding`, `/dev/*`. Those screens handle `pb-safe` themselves.
- One primary `Button` per screen, in the bottom 40 %. Everything else is secondary/ghost.
- Group with `Section` + `ListGroup` + hairlines. **No cards, no nested boxes, no KPI tile strips, no icon tiles above headings.**

**Pickers, menus, editors**
- **Use `<Sheet>` for every picker, menu, "more" action and editor.** Never Base UI Menu/Popover/Select (they pull floating-ui).
- Lists in sheets have one geometry: put the `ListGroup` directly in the sheet and it runs edge to edge (rows pad 16, labels line up with the sheet title). No `-mx-4`, no wrapper. `contentClassName="px-0"` only for sheets whose children all bring their own `px-4`.
- `<ConfirmDialog>` only for irreversible deletes (program, workout, all data). Deleting a set/exercise → soft delete + `toastUndo`.
- Anything else that behaves like a layer (an inline NumberPad dock, edit mode) registers with `useOverlay(open, close)` so Android back closes it first.

**Numbers**
- **Every number goes through `Num` / `Weight` / `Duration`** (tabular, `<bdi dir="ltr">`, unit small on the baseline). Never interpolate `"80 × 8"` into Hebrew text without `<Num value="80 × 8" />` — bare, it renders as "8 × 80".
- Weights are kg in storage; display with `<Weight kg>` / `useWeightFormatter()`. Never convert by hand.
- Weight/reps entry uses `<NumberPad>` + `<NumberPadDisplay>` (ghost placeholder = last session). Steps from `stepFor()` / exercise increment.
- Deltas: `sign` prop (+2.5 / −1). PRs: `<PRMark>` (mark + word + colour), plus `haptics.heavy()` once.
- A minus is always U+2212 via `Num`/`formatNum`; `Num` draws it at the width and height of "+" (`.num-minus`), because the font's own minus is hyphen-sized. Don't type "-" before a number.

**Colour**
- **No new colours, no raw hex/oklch in components, no gradients, glows, glass or `backdrop-blur`.** Opacity modifiers on tokens (`bg-control/70`) are fine.
- One accent per view. Day colours mean A/B/C; red means PR or destructive; nothing else is coloured.
- Plate colours (`--color-plate-25 … -0_5`, kg IWF, identical in both themes) appear ONLY in the plate-calculator
  bar diagram and plate swatches, always with the number printed on the plate. Never as chips, tags, dots or accents.

**RTL**
- Logical properties only: `ms/me/ps/pe/start/end/inset-inline`, `text-start/end`. Never `ml/mr/pl/pr/left/right`.
- Mirror directional icons with `DirIcon`/`BackIcon`/`ForwardIcon`. Never mirror clocks, play/pause, checks, barbells, charts.
- Charts keep time left → right in Hebrew (D9). Number pads stay LTR.

**Motion**
- `m.*` components only (LazyMotion), tiers from `spring`/`exit`, `initial={false}` on `AnimatePresence` in lists, no stagger, no loops, transform/opacity only. CSS: `press`, `duration-*`, `ease-spring`.

**Touch**
- Hit areas ≥ 44 px (logging controls 56), ≥ 8 px apart; small controls get `hit-44`. No hover-only affordances.
- Haptics always paired with a visual change: `tap` (set ticked, key), `select` (steps, segment), `success` (timer end, saved), `heavy` (PR).

**Copy**
- Buttons are verb + object, 1–4 words. Hebrew uses verbal nouns, gender-neutral: "התחלת אימון B", "שמירת סט", "מחיקת התוכנית", "דילוג על המנוחה".
  Exception: the NumberPad action key is one short word ("Save" / "שמירה", "Next" / "הבא"); the sheet title names the object.
- Shared concepts use the word from `@/i18n/common` (glossary at its top): set kinds (`setKinds`, `setKindsCompact` for segmented controls), `technique`, `bodyweight`.
- No exclamation marks, emoji, hype words, em-dash runs. Units with ״/׳ (ק״ג, דק׳). Glossary: סט, חזרה, מנוחה, אימון, תוכנית.
- Destructive actions name the object in the title and the button. Errors say what failed and how to fix it.
- Strings live in each feature's `strings.ts` via `defineStrings`; shared words in `@/i18n/common`.

**Testing / tooling**
- First run redirects to `/onboarding` until `settings.onboarded`. Tests and screenshot scripts can bypass it with `localStorage.setItem('forma.dev.skipOnboarding', '1')`. `/dev/*` is never redirected.
- Before sign-off, check your screen in he/en × dark/light at 360 and 390 px and at 200 % text (`document.documentElement.style.fontSize = '200%'`): no horizontal scroll.
