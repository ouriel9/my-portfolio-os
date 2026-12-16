package app.forma.training;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * Everything the workout card says and offers, per display state (docs/V3-WORKOUT-UX.md §4.6,
 * §4.7, §4.10, owner directive). Plain Java: the strings come through {@link Strings} (Android
 * resources at run time, the XML files in WorkoutBidiTest / WorkoutCopyTest), so every title,
 * text, label and action is unit-tested in both locales, and the Android builder only lays them
 * out.
 */
final class WorkoutCopy {

    /** String resources by name (keys of §4.20). */
    interface Strings {
        String get(String key, Object... args);

        String plural(String key, int quantity, Object... args);
    }

    // ---- request codes (§4.1; the block test assigns 7400–7499 to this file's owner) ----------

    static final int REQ_PLUS = 7424;
    static final int REQ_SKIP = 7425;
    static final int REQ_UNDO = 7426;
    /** Stretch auto pace: Pause / Resume (the command name in the data URI tells them apart). */
    static final int REQ_PAUSE = 7427;
    static final int REQ_ALERT_PLUS = 7428;
    static final int REQ_LOG = 7432;
    static final int REQ_REPS = 7433;
    static final int REQ_PILL = 7434;
    static final int REQ_LOG_FEWER = 7435;
    static final int REQ_HOLD_END = 7436;
    static final int REQ_W_DOWN = 7437;
    static final int REQ_W_UP = 7438;
    static final int REQ_ALERT_DISMISS = 7439;
    static final int REQ_DONE_SAVE = 7450;
    static final int REQ_DONE_DISMISSED = 7451;
    /** 3.0.1: "▶ Start set 3" ({@code start {id}}; the pill shares {@link #REQ_PILL}, its data URI tells them apart). */
    static final int REQ_START = 7452;

    /** The receiver's own command for DONE's [Save] (the native save, §4.12): never queued for JS. */
    static final String C_SAVE = "save";

    /** +30 s (§4.7 "more"). */
    static final int MORE_SEC = 30;
    /** Collapsed title / text are cut by the layout; the copy keeps the changing fact first. */
    static final int MAX_ACTIONS = 3;
    static final double LB_PER_KG = 2.2046226218;

    // ---- model ---------------------------------------------------------------------------------

    /** Action kinds (icons, styles). */
    /** 3.0.1: "▶ Start set 3" outside a set (REST, every GO); the card's second tap is {@link #K_LOG}. */
    static final String K_START = "start";
    static final String K_LOG = "log";
    static final String K_FEWER = "fewer";
    static final String K_MORE = "more";
    static final String K_REPS = "reps";
    static final String K_W_DOWN = "wdown";
    static final String K_W_UP = "wup";
    static final String K_HOLD_START = "holdStart";
    static final String K_HOLD_END = "holdEnd";
    static final String K_SAVE = "save";
    static final String K_UNDO_LAST = "undoLast";
    /** Stretch auto pace (V3-CONTRACTS §14.4). */
    static final String K_PAUSE = "pause";
    static final String K_RESUME = "resume";
    static final String K_SKIP = "skip";

    /** One button: a broadcast to WorkoutSessionReceiver with the set-bound data URI (§4.1). */
    static final class Action {
        final String kind;
        final String label;
        final int req;
        /** The command (WorkoutMirror.C_*), or WorkoutSessionReceiver's special ones (save). */
        final String c;
        /** The set the action belongs to ("" when none). */
        final String id;
        final Double v;
        final Double r;
        final Double w;
        final boolean hasW;

        Action(String kind, String label, int req, String c, String id, Double v, Double r, Double w, boolean hasW) {
            this.kind = kind;
            this.label = label;
            this.req = req;
            this.c = c;
            this.id = id != null ? id : "";
            this.v = v;
            this.r = r;
            this.w = w;
            this.hasW = hasW;
        }

        /** The label for a screen reader: the glyphs ✓ ↶ ▶ ■ are decoration. */
        String spoken() {
            return label.replace("✓", "").replace("↶", "").replace("▶", "").replace("■", "").trim();
        }
    }

    /** Small icon / tracker / colour of a state. */
    static final String TONE_REST = "rest";
    static final String TONE_GO = "go";
    static final String TONE_HOLD = "hold";
    static final String TONE_PAUSE = "pause";
    static final String TONE_DONE = "done";

    /** The card of one display state. */
    static final class Card {
        String tone = TONE_DONE;
        /** Expanded title and text (LIVE and CLASSIC). */
        String title = "";
        String text = "";
        /** CLASSIC text line: a count-up chronometer from this time, then {@link #textAfter}; null = plain {@link #text}. */
        Long textChronoFrom;
        String textAfter = "";
        /** Collapsed title / text (the row draws the title only, under the hero: §4.4, s21), and the text's chronometer. */
        String cTitle = "";
        String cText = "";
        Long cTextChronoFrom;
        String cTextAfter = "";
        /**
         * The exercise the CLASSIC expanded text line may drop from its end ({@link #viewText}): set
         * only where the card's exercise is the one just logged or under way, so the name is known.
         */
        String trailingName;
        String sub = "";
        /** Hero: a chronometer (REST, hold, the overtime after a rest) or a text (GO load). */
        Long heroChronoAt;
        boolean heroCountDown;
        /**
         * The hero chronometer's format: null for the system's own digits, {@link #OVER_FORMAT}
         * ("+00:26") for the overtime after a rest (requests §16, D63).
         */
        String heroFormat;
        /**
         * CLASSIC expanded only: the rest's length under the count ("/ 02:00", requests §9, D57,
         * D63); "" = not shown.
         */
        String heroTotal = "";
        String heroText = "";
        /** Hero: the check (DONE) instead of a time or a text. */
        boolean heroCheck;
        /** The pill (collapsed) and its action. */
        Action pill;
        /** Up to three, in the §4.6 order; the first is the primary button. */
        List<Action> actions = new ArrayList<>();
        /** LIVE chip text (setShortCriticalText); null: the chronometer is the chip. */
        String chip;
        /** LIVE header chronometer: when, and whether it counts down; null = none. */
        Long whenAt;
        boolean whenCountDown;
        /** LIVE ProgressStyle: segment length and progress, seconds; 0 / 0 = full. */
        int progressMax;
        int progress;

        /**
         * The hero is a running chronometer: a time that is not frozen by a pause (the paused
         * time is the chip), or the overtime count, which keeps the LIVE chip "סט 3".
         */
        boolean heroTicks() {
            return !heroCheck && heroChronoAt != null && (chip == null || heroFormat != null);
        }
    }

    private final Strings s;
    /**
     * Garmin 2b: the watch's live bpm for the subtext ("♥ 128 · …", §4.6), set by the caller from
     * WatchMetrics.liveBpm (a sample at most 15 s old); null = none.
     */
    Integer heartRate;
    private final String l;
    private final boolean rtl;

    /** @param locale 'he' | 'en' | 'fr' (anything else is English); only Hebrew is right to left (B1) */
    WorkoutCopy(Strings s, String locale) {
        this.s = s;
        this.l = WorkoutMirror.language(locale, WorkoutMirror.LANG_EN);
        this.rtl = WorkoutMirror.rtl(this.l);
    }

    boolean rtl() {
        return rtl;
    }

    // ---- formatting ----------------------------------------------------------------------------

    /** "80", "82.5", "1.25": up to two decimals, no trailing zeros, '.' as the separator. */
    static String num(double v) {
        double r = Math.round(v * 100.0) / 100.0;
        if (r == Math.rint(r)) return String.valueOf((long) r);
        String t = String.format(Locale.ROOT, "%.2f", r);
        while (t.endsWith("0")) t = t.substring(0, t.length() - 1);
        return t;
    }

    /** "0:45", "1:23", "12:00", "1:05:00". */
    static String clock(long seconds) {
        long sec = Math.max(0L, seconds);
        long h = sec / 3600;
        long m = (sec % 3600) / 60;
        long r = sec % 60;
        if (h > 0) return String.format(Locale.ROOT, "%d:%02d:%02d", h, m, r);
        return String.format(Locale.ROOT, "%d:%02d", m, r);
    }

    /**
     * The digits a system chronometer draws (DateUtils.formatElapsedTime): "02:00", "1:05:00".
     * Text drawn beside a chronometer uses it, so both read alike.
     */
    static String chronoClock(long seconds) {
        long sec = Math.max(0L, seconds);
        long h = sec / 3600;
        long m = (sec % 3600) / 60;
        long r = sec % 60;
        if (h > 0) return String.format(Locale.ROOT, "%d:%02d:%02d", h, m, r);
        return String.format(Locale.ROOT, "%02d:%02d", m, r);
    }

    // ---- the rest display (requests §9 and §16, D57, D63) --------------------------------------

    /** The watch's {@code rd} bits (src/features/timer/restDisplay.ts): 1 counts up, 2 shows the total. */
    static final int RD_UP = 1;
    static final int RD_TOTAL = 2;
    /**
     * The overtime chronometer's format: the system draws "+00:26" (its own MM:SS), counting up from
     * the rest's end without a repost.
     */
    static final String OVER_FORMAT = "+%s";

    /** The rest counts up (the time since it began) instead of down (the time left). */
    static boolean restCountsUp(int rd) {
        return (rd & RD_UP) != 0;
    }

    /**
     * Where the rest's chronometer counts from (epoch ms): the end, counting down (the default); or,
     * counting up, the moment the shown time was 0:00, so it reads {@code total − left} as the app's
     * restClock does and reaches the total at the end. Never later than {@code now}.
     */
    static long restChronoAt(long endsAt, int totalSec, int rd, long now) {
        if (!restCountsUp(rd)) return endsAt;
        return Math.min(now, endsAt - Math.max(0, totalSec) * 1000L);
    }

    /** "/ 02:00" after the count when the owner shows the rest's length; "" otherwise. */
    static String restTotalText(int totalSec, int rd) {
        return (rd & RD_TOTAL) != 0 && totalSec > 0 ? "/ " + chronoClock(totalSec) : "";
    }

    /** "3/4". */
    static String frac(int a, int b) {
        return a + "/" + b;
    }

    private String exercise(WorkoutMirror.Step st) {
        return WorkoutBidi.strip(st.exercise.get(l));
    }

    private String exercise(WorkoutMirror.Logged lg) {
        return WorkoutBidi.strip(lg.exercise.get(l));
    }

    private boolean lb(WorkoutMirror.Plan p) {
        return p != null && "lb".equals(p.units);
    }

    /** A weight in the plan's units, number only ("80", "176.4"; French "82,5", as JS's labels). */
    String weightNum(WorkoutMirror.Plan p, double kg) {
        String n = lb(p) ? num(Math.round(kg * LB_PER_KG * 10.0) / 10.0) : num(kg);
        return decimal(n, l);
    }

    /** {@link #num}'s text in a language: French writes a decimal comma ("82,5"), Hebrew and English a point. */
    static String decimal(String n, String language) {
        return WorkoutMirror.LANG_FR.equals(language) ? n.replace('.', ',') : n;
    }

    /**
     * The load's weight part: the step's label when the weight is its planned one (it carries
     * "/hand" and the bodyweight sign), else the number in the plan's units. "" = bodyweight / none.
     */
    String weightPart(WorkoutMirror.Plan p, WorkoutMirror.Step st, Double kg) {
        String label = WorkoutBidi.nbspUnits(WorkoutBidi.strip(st.weightLabel.get(l)));
        boolean bodyweight = signedLabel(label);
        boolean planned = kg == null || (st.weightKg != null && Math.abs(st.weightKg - kg) < 1e-6);
        if (planned) return bodyweight && st.weightKg != null && st.weightKg != 0 ? signedWeight(p, st.weightKg) : label;
        if (kg < 0 || (kg > 0 && bodyweight)) return signedWeight(p, kg);
        if (kg == 0 && (label.isEmpty() || bodyweight)) return "";
        return weightNum(p, kg) + WorkoutBidi.NBSP + s.get(lb(p) ? "ws_unit_lb" : "ws_unit_kg");
    }

    /**
     * A bodyweight exercise's load: assistance below 0, added load above. Hebrew says it in words
     * ("סיוע 10 ק״ג", "תוספת 5 ק״ג", B3); English keeps the sign ("−10 kg", "+5 kg") as JS does.
     */
    String signedWeight(WorkoutMirror.Plan p, double kg) {
        String w = weightNum(p, Math.abs(kg)) + WorkoutBidi.NBSP + s.get(lb(p) ? "ws_unit_lb" : "ws_unit_kg");
        return s.get(kg < 0 ? "ws_load_assist" : "ws_load_added", w);
    }

    /** JS signs a bodyweight exercise's load label ("+5 kg", "−10 kg"); a weight exercise's never. */
    static boolean signedLabel(String label) {
        if (label == null || label.length() < 2) return false;
        char c = label.charAt(0);
        return (c == '+' || c == '\u2212' || c == '-') && Character.isDigit(label.charAt(1));
    }

    /** The plan step a logged set belongs to (its own exercise, not the current step's). */
    static WorkoutMirror.Step stepOf(WorkoutMirror.Plan p, String setId) {
        if (p == null || setId == null) return null;
        for (WorkoutMirror.Step st : p.steps) if (setId.equals(st.setId)) return st;
        return null;
    }

    /** "80 ק״ג × 8", "משקל גוף × 12", "0:45" (timed), "80 ק״ג" (no reps). */
    String load(WorkoutMirror.Plan p, WorkoutMirror.Step st, Integer reps, Double kg) {
        if (st.timed()) return clock(st.durationSec);
        String w = weightPart(p, st, kg);
        if (w.isEmpty()) w = s.get("ws_bodyweight");
        if (reps == null) return w;
        return s.get("ws_load", w, String.valueOf(reps));
    }

    String load(WorkoutMirror.Plan p, WorkoutMirror.Step st, WorkoutMirror.Values g) {
        return load(p, st, g != null ? g.reps : st.reps, g != null ? g.weightKg : st.weightKg);
    }

    /** The logged set's load ("82.5 ק״ג × 8"), from its own values. */
    String loggedLoad(WorkoutMirror.Plan p, WorkoutMirror.Step like, WorkoutMirror.Logged lg, WorkoutMirror.Snapshot snap) {
        Integer reps = lg.reps != null ? lg.reps : snap.pendingReps;
        Double kg = lg.weightKg != null ? lg.weightKg : snap.pendingWeightKg;
        WorkoutMirror.Step own = stepOf(p, lg.setId);
        boolean bodyweight = signedLabel(WorkoutBidi.strip((own != null ? own : like).weightLabel.get(l)));
        String w;
        if (kg == null || kg == 0) w = "";
        else if (kg < 0 || bodyweight) w = signedWeight(p, kg);
        else w = weightNum(p, kg) + WorkoutBidi.NBSP + s.get(lb(p) ? "ws_unit_lb" : "ws_unit_kg");
        if (w.isEmpty()) w = s.get("ws_bodyweight");
        return reps == null ? w : s.get("ws_load", w, String.valueOf(reps));
    }

    /** The CLASSIC GO hero: the compact load "80×8" (no spaces, no unit), "×12" for bodyweight, "0:45" for a hold. */
    String compactLoad(WorkoutMirror.Plan p, WorkoutMirror.Step st, WorkoutMirror.Values g) {
        if (st.timed()) return clock(st.durationSec);
        Integer reps = g != null ? g.reps : st.reps;
        Double kg = g != null ? g.weightKg : st.weightKg;
        String w = kg != null && kg > 0 ? weightNum(p, kg) : "";
        String r = reps != null ? String.valueOf(reps) : "";
        if (w.isEmpty()) return r.isEmpty() ? "" : "×" + r;
        return r.isEmpty() ? w : w + "×" + r;
    }

    /** Glyphs of a hero text (every char counts, the "×" and the "." too). */
    static int glyphs(String hero) {
        return hero == null ? 0 : hero.codePointCount(0, hero.length());
    }

    /** AC-U7 with the owner directive's 28 dp collapsed hero: ≤ 4 glyphs → 28, 5–6 → 22, 7+ → 18. */
    static int collapsedHeroDp(String hero) {
        int n = glyphs(hero);
        if (n <= 4) return 28;
        if (n <= 6) return 22;
        return 18;
    }

    /** The expanded hero: 56 dp, smaller for long GO loads so it never pushes the title out. */
    static int expandedHeroDp(String hero) {
        int n = glyphs(hero);
        if (n <= 4) return 56;
        if (n == 5) return 48;
        if (n == 6) return 42;
        if (n == 7) return 36;
        return 32;
    }

    // ---- the CLASSIC expanded view: width rules and the view-only strings (s21, §4.4) ----------

    /**
     * The screen width minus the shade's side margins, the icon column and the card's padding: the
     * expanded custom view's content (API 36 emulator, s21: 360 → 228 dp, 384 → 252, 411 → 279).
     */
    static final int EXPANDED_MARGINS_DP = 132;
    /** Between the hero and the title column (notif_workout_expanded.xml, ws_hero_box marginEnd). */
    static final int HERO_GAP_DP = 14;
    /** Bold tabular digits average 0.51 em a glyph ("01:13" at 56 dp measured 142 dp wide on API 36). */
    static final float HERO_EM = 0.52f;
    /** Title text averages 0.48 em a character ("הבא: סט 3/4" at 18 dp measured about 95 dp). */
    static final float TITLE_EM = 0.48f;
    /** The hero yields to at most this much title; a longer first line wraps instead. */
    static final int TITLE_YIELD_MAX_DP = 130;
    /** The hero never shrinks below this for the title (still twice the title's size). */
    static final int HERO_FLOOR_DP = 36;

    /**
     * The expanded hero's size on this screen (owner directive 1: 56 dp). It is the glyph size
     * ({@code base}) wherever the title's first line still fits beside it, which is every phone at
     * 384 dp and wider at font scale 1.0. On a narrower screen or with a larger font the hero gives
     * up just enough width for that first line ("הבא: סט 3/4"), never below {@link #HERO_FLOOR_DP}:
     * at 360 dp the 56 dp countdown left 72 dp and cut the title to "סט …/2" (run 48377454917).
     *
     * @param shown         what the hero shows ("01:23" for a chronometer under an hour)
     * @param base          the size without the width rule (56, or {@link #expandedHeroDp(String)})
     * @param screenWidthDp the configuration's screen width; 0 or less = unknown (base)
     * @param title         the card's title (its first line counts, see {@link #viewTitle})
     * @param titleDp       the title's text size in dp (18 × the capped font scale)
     */
    static int expandedHeroDp(String shown, int base, int screenWidthDp, String title, float titleDp) {
        if (screenWidthDp <= 0) return base;
        int n = Math.max(1, glyphs(shown));
        String first = viewTitle(title);
        int nl = first.indexOf('\n');
        if (nl >= 0) first = first.substring(0, nl);
        int titleMin = Math.min(TITLE_YIELD_MAX_DP, (int) Math.ceil(glyphs(first) * TITLE_EM * titleDp));
        int room = screenWidthDp - EXPANDED_MARGINS_DP - HERO_GAP_DP - titleMin;
        int fit = (int) Math.floor(room / (n * HERO_EM));
        return Math.max(Math.min(base, HERO_FLOOR_DP), Math.min(base, fit));
    }

    /** " · ", the separator of every card string (§4.20). */
    static final String SEP = " · ";

    /**
     * The CLASSIC expanded title as the custom view shows it: two lines, broken at the first " · "
     * outside an isolate ("הבא: סט 3/4" / "80 ק״ג × 8"). A free wrap could end a line right after
     * the separator, and in Hebrew that dot showed at the line's left end ("· 3/4 הבא: סט", run
     * 48377454917). The system title (setContentTitle: the watch, LIVE, accessibility) keeps the
     * one-line string.
     */
    static String viewTitle(String title) {
        if (title == null) return "";
        int open = 0;
        for (int k = 0; k < title.length(); k++) {
            char ch = title.charAt(k);
            if (ch == WorkoutBidi.LRI || ch == WorkoutBidi.RLI || ch == WorkoutBidi.FSI) open++;
            else if (ch == WorkoutBidi.PDI && open > 0) open--;
            else if (open == 0 && k > 0 && title.startsWith(SEP, k) && k + SEP.length() < title.length()) {
                return title.substring(0, k) + "\n" + title.substring(k + SEP.length());
            }
        }
        return title;
    }

    /**
     * The CLASSIC expanded text line: the card's text without its trailing " · {exercise}" when
     * that exercise is the one just logged or under way ({@link Card#trailingName}). Beside the 56 dp
     * hero the line has about 120 dp, so the name was cut to a letter ("נרשמו 8 חזרות · ל…", run
     * 48377454917); the fact stays whole. LIVE and the system text keep the name (§4.6).
     */
    static String viewText(String text, String name) {
        if (text == null) return "";
        if (name == null || name.isEmpty()) return text;
        String tail = SEP + name;
        return text.length() > tail.length() && text.endsWith(tail) ? text.substring(0, text.length() - tail.length()) : text;
    }

    // ---- the card ------------------------------------------------------------------------------

    /**
     * @param live       LIVE wording (no chronometer view inside the text)
     * @param noRecording the watch should record and has not said hello (§4.6 subtext)
     */
    Card card(WorkoutLiveView v, boolean live, boolean noRecording) {
        Card c = new Card();
        WorkoutMirror.Plan p = v.plan;
        WorkoutMirror.Snapshot snap = v.snap;
        if (v.done() || v.step == null) return c; // DONE has its own builder (doneTitle / doneText)
        WorkoutMirror.Step st = v.step;
        String ex = exercise(st);
        String set = frac(st.setNo, st.setCount);
        String memo = WorkoutBidi.isolate(st.memo);
        c.sub = sub(v, noRecording);
        if (v.auto && (v.working() || v.rest())) return autoCard(c, v, st, ex);

        if (v.working()) {
            c.tone = v.paused ? TONE_PAUSE : TONE_HOLD;
            String target = st.durationSec != null ? clock(st.durationSec) : "";
            c.title = s.get("ws_title_hold", set, ex);
            c.text = target.isEmpty() ? "" : s.get("ws_text_hold", target);
            c.cTitle = c.title;
            c.cText = c.text;
            long start = snap.phaseStartedAt;
            if (st.durationSec != null) {
                c.heroChronoAt = start + st.durationSec * 1000L;
                c.heroCountDown = true;
            } else {
                c.heroChronoAt = start;
                c.heroCountDown = false;
            }
            c.whenAt = c.heroChronoAt;
            c.whenCountDown = c.heroCountDown;
            if (v.paused) {
                long held = Math.max(0L, (snap.pausedAt != null ? snap.pausedAt : v.now) - start) / 1000L;
                c.chip = clock(st.durationSec != null ? Math.max(0L, st.durationSec - held) : held);
                c.whenAt = null;
            }
            c.progressMax = st.durationSec != null ? Math.max(1, st.durationSec) : 0;
            c.progress = st.durationSec != null ? (int) Math.min(st.durationSec, Math.max(0L, (v.now - start) / 1000L)) : 0;
            Action end = new Action(K_HOLD_END, s.get("ws_action_hold_end"), REQ_HOLD_END, WorkoutMirror.C_LOG, st.setId, null, null, null, false);
            c.actions.add(end);
            c.pill = new Action(K_HOLD_END, s.get("ws_pill_hold_end"), REQ_PILL, WorkoutMirror.C_LOG, st.setId, null, null, null, false);
            return c;
        }

        WorkoutMirror.Values g = v.go;
        String load = load(p, st, g);

        if (v.started) {
            // In set (3.0.1, §4.6 GO · started): a reps set under way since the card's (or the app's)
            // "▶ Start set", or the watch's LAP. The set clock counts up; "✓ Set 3 done" ends it.
            c.tone = TONE_HOLD;
            c.heroChronoAt = v.goAt != null ? v.goAt : snap.phaseStartedAt;
            c.heroCountDown = false;
            c.whenAt = c.heroChronoAt;
            c.whenCountDown = false;
            c.progressMax = 1;
            c.progress = 1;
            c.title = s.get(v.lastSet ? "ws_title_in_set_last" : "ws_title_in_set", set, load);
            c.text = s.get("ws_text_go_started_live", ex);
            c.trailingName = ex;
            c.cTitle = s.get("ws_c_in_set", set);
            c.cText = load;
            actions(c, v, p, st, g);
            return c;
        }

        if (v.rest()) {
            c.tone = TONE_REST;
            long ends = snap.restEndsAt != null ? snap.restEndsAt : v.now;
            int restSec = snap.restSec != null ? Math.max(1, snap.restSec) : 1;
            // The owner's rest display (§9, D57): down or up, and the length under it (CLASSIC expanded).
            int rd = p.restDisplay;
            c.heroChronoAt = restChronoAt(ends, restSec, rd, v.now);
            c.heroCountDown = !restCountsUp(rd);
            if (!live) c.heroTotal = restTotalText(restSec, rd);
            c.whenAt = c.heroChronoAt;
            c.whenCountDown = c.heroCountDown;
            c.progressMax = restSec;
            c.progress = (int) Math.max(0L, Math.min(restSec, restSec - (v.restLeftMs != null ? (v.restLeftMs + 999L) / 1000L : 0L)));
            if (v.nextExercise) {
                c.title = s.get("ws_title_rest_new", ex);
                c.text = appendMemo(s.get("ws_text_rest_new", load, set), memo);
                c.cTitle = ex;
                c.cText = memo.isEmpty() ? s.get("ws_text_rest_new", load, set) : memo;
            } else {
                c.title = st.timed() ? s.get("ws_title_hold_next", set, clock(st.durationSec)) : s.get("ws_title_rest", set, load);
                c.text = restText(v, p, st);
                c.trailingName = v.logged != null ? exercise(v.logged) : null;
                c.cTitle = s.get("ws_c_rest_title", st.timed() ? clock(st.durationSec) : load, set);
                c.cText = restCollapsedText(v, p, st);
            }
            // The collapsed row is the hero over one title line (no text line, s21): the hint takes the title.
            if (noRecording && snap.setsDone <= 2) {
                c.cTitle = s.get("ws_c_norec");
                c.cText = c.cTitle;
            }
        } else {
            // GO
            c.tone = TONE_GO;
            c.heroText = compactLoad(p, st, g);
            c.progressMax = 1;
            c.progress = 1;
            boolean fromReady = WorkoutMirror.READY.equals(snap.phase);
            if (v.goAt != null && !(fromReady && v.intro)) {
                c.whenAt = v.goAt;
                c.whenCountDown = false;
            }
            c.chip = st.timed() ? s.get("ws_chip_hold", st.setNo) : s.get("ws_chip_go", st.setNo);
            if (v.afterRest() && v.goAt != null) {
                // §16 (D63): past the rest's end the hero counts the overtime up from it, "+00:26",
                // drawn by the system (no repost each second); the GO colour and the buttons stay.
                c.heroChronoAt = v.goAt;
                c.heroCountDown = false;
                c.heroFormat = OVER_FORMAT;
            }
            if (v.intro) {
                c.title = s.get("ws_title_go_new", ex);
                String text = s.get("ws_text_intro", load, set);
                if (Boolean.TRUE.equals(st.superset)) text = s.get("ws_superset_prefix", text);
                c.text = appendMemo(text, memo);
                c.cTitle = ex;
                c.cText = memo.isEmpty() ? s.get("ws_c_set", set) : memo;
            } else {
                if (st.timed()) c.title = s.get("ws_title_hold_go", set, clock(st.durationSec));
                else c.title = s.get(v.lastSet ? "ws_title_go_last" : "ws_title_go", set, load);
                c.cTitle = s.get("ws_c_go_title", set);
                // the same exercise as the set before (a superset switches exercise: its name stays)
                c.trailingName = v.superset ? null : ex;
                if (v.superset) {
                    c.text = s.get("ws_text_go_superset", set, ex);
                    c.cText = s.get("ws_c_superset");
                } else if (v.drop) {
                    c.text = s.get("ws_text_go_drop", ex);
                    c.cText = s.get("ws_c_drop");
                } else if (v.afterRest()) {
                    // The hero counts the overtime (CLASSIC; LIVE: the header), so the line says what happened.
                    c.text = s.get("ws_text_go_late", ex);
                    c.cTextChronoFrom = v.goAt;
                    c.cTextAfter = s.get("ws_c_go_since");
                    c.cText = c.cTextAfter;
                } else {
                    // GO from ready on an exercise already under way (after an undo or a skip)
                    c.text = ex;
                    c.cText = load;
                }
            }
        }
        actions(c, v, p, st, g);
        return c;
    }

    // ---- stretch auto pace (V3-CONTRACTS §14.4) ------------------------------------------------

    /** "ימין" / "Right"; "" for a hold with no side. */
    String sideWord(String side) {
        if ("left".equals(side)) return s.get("ws_side_left");
        if ("right".equals(side)) return s.get("ws_side_right");
        return "";
    }

    /** "מותח כופף ירך · ימין"; with no side "… · 1/2" for an item of several holds, else the item. */
    private String autoTitle(WorkoutMirror.Step st, String ex) {
        String side = sideWord(st.side);
        if (!side.isEmpty()) return s.get("ws_auto_title", ex, side);
        return st.setCount > 1 ? s.get("ws_auto_title", ex, frac(st.setNo, st.setCount)) : ex;
    }

    /** The first open step after the cursor in this derived state (the hold after this one), or null. */
    static WorkoutMirror.Step nextOpen(WorkoutLiveView v) {
        WorkoutMirror.Plan p = v.plan;
        for (int j = v.snap.stepIndex + 1; j < p.steps.size(); j++) if (!v.snap.closed(j)) return p.steps.get(j);
        return null;
    }

    /**
     * The auto-paced hold and its quiet countdown: the item, the side and the time left, with
     * [Pause] (or [Resume]) as the big primary button and [Skip] below it. No +30 s, no reps.
     */
    private Card autoCard(Card c, WorkoutLiveView v, WorkoutMirror.Step st, String ex) {
        WorkoutMirror.Snapshot snap = v.snap;
        String text;
        if (v.working()) {
            c.tone = v.paused ? TONE_PAUSE : TONE_HOLD;
            Integer t = WorkoutMirror.holdTarget(snap, st);
            int target = t != null ? Math.max(1, t) : 1;
            long start = snap.phaseStartedAt;
            c.title = autoTitle(st, ex);
            WorkoutMirror.Step next = nextOpen(v);
            if (next == null) text = s.get("ws_auto_last");
            else if (next.exerciseIndex != st.exerciseIndex) text = s.get("ws_title_rest_new", exercise(next));
            else if (next.side != null) text = s.get("ws_title_rest_new", sideWord(next.side));
            else text = s.get("ws_auto_next_hold", frac(next.setNo, next.setCount));
            c.heroChronoAt = start + target * 1000L;
            c.heroCountDown = true;
            long at = v.paused && snap.pausedAt != null ? Math.min(v.now, snap.pausedAt) : v.now;
            long held = Math.max(0L, at - start) / 1000L;
            if (v.paused) c.chip = clock(Math.max(0L, target - held));
            c.progressMax = target;
            c.progress = (int) Math.min(target, held);
        } else {
            c.tone = v.paused ? TONE_PAUSE : TONE_REST;
            String side = sideWord(st.side);
            Integer t = st.durationSec;
            String len = t != null ? clock(t) : "";
            boolean sameItem = v.logged != null && WorkoutLiveView.sameExercise(v.logged, st);
            if (sameItem) {
                c.title = !side.isEmpty() ? s.get("ws_auto_switch", side) : s.get("ws_auto_next_hold", frac(st.setNo, st.setCount));
                text = len.isEmpty() ? ex : s.get("ws_auto_title", ex, len);
            } else {
                c.title = s.get("ws_title_rest_new", ex);
                text = side.isEmpty() ? s.get("ws_auto_len", len) : s.get("ws_auto_title", side, len);
            }
            long ends = snap.restEndsAt != null ? snap.restEndsAt : v.now;
            c.heroChronoAt = ends;
            c.heroCountDown = true;
            long leftSec = v.restLeftMs != null ? (v.restLeftMs + 999L) / 1000L : 0L;
            if (v.paused) c.chip = clock(leftSec);
            int restSec = snap.restSec != null ? Math.max(1, snap.restSec) : 1;
            c.progressMax = restSec;
            c.progress = (int) Math.max(0L, Math.min(restSec, restSec - leftSec));
        }
        c.text = v.paused ? s.get("ws_auto_paused", text) : text;
        // Collapsed, the title is cut at about 120 dp: in a hold the side goes first so it survives.
        String side = sideWord(st.side);
        c.cTitle = v.working() && !side.isEmpty() ? s.get("ws_auto_title", side, ex) : c.title;
        c.cText = c.text;
        c.whenAt = v.paused ? null : c.heroChronoAt;
        c.whenCountDown = true;
        Action primary = v.paused
            ? new Action(K_RESUME, s.get("ws_action_resume"), REQ_PAUSE, WorkoutMirror.C_RESUME, st.setId, null, null, null, false)
            : new Action(K_PAUSE, s.get("ws_action_pause"), REQ_PAUSE, WorkoutMirror.C_PAUSE, st.setId, null, null, null, false);
        c.actions.add(primary);
        // Skip = LOG of the cursor set: ends the hold now (the time held is logged) or starts the next hold now.
        c.actions.add(new Action(K_SKIP, s.get("ws_action_skip"), REQ_SKIP, WorkoutMirror.C_LOG, st.setId, null, null, null, false));
        c.pill = new Action(primary.kind, primary.label, REQ_PILL, primary.c, st.setId, null, null, null, false);
        return c;
    }

    private static String appendMemo(String text, String memo) {
        return memo.isEmpty() ? text : text + " · " + memo;
    }

    /**
     * "תרגיל 3/8 · 11/32 סטים", prefixed "♥ 128 · " with a live heart rate (phase 2b), and "השעון לא
     * מקליט · " while the watch should record and does not.
     */
    String sub(WorkoutLiveView v, boolean noRecording) {
        WorkoutMirror.Snapshot snap = v.snap;
        int exNo = v.step != null ? v.step.exerciseNo : snap.exerciseNo;
        int exCount = Math.max(v.plan.exerciseCount, exNo);
        String key = "stretch".equals(v.plan.activityKind) ? "ws_sub_progress_stretch" : "ws_sub_progress";
        String sub = s.get(key, frac(exNo, exCount), frac(snap.setsDone, Math.max(snap.setsTotal, snap.setsDone)));
        Integer bpm = heartRate;
        if (bpm != null && bpm > 0) sub = s.get("ws_sub_hr", bpm, sub);
        return noRecording ? s.get("ws_sub_norec", sub) : sub;
    }

    /** REST text (same exercise): the logged set and how it went. */
    private String restText(WorkoutLiveView v, WorkoutMirror.Plan p, WorkoutMirror.Step st) {
        WorkoutMirror.Logged lg = v.logged;
        if (lg == null) return exercise(st);
        String ex = exercise(lg);
        if (lg.pr) return s.get("ws_text_pr", loggedLoad(p, st, lg, v.snap), ex);
        if ("moreReps".equals(lg.moment) && lg.momentValue != null && lg.momentValue >= 1) {
            int n = (int) Math.round(lg.momentValue);
            return s.plural("ws_text_more_reps", n, n, ex);
        }
        if ("moreKg".equals(lg.moment) && lg.momentValue != null && lg.momentValue > 0) {
            return s.get("ws_text_more_kg", weightNum(p, lg.momentValue), ex);
        }
        if (lg.durationSec != null) return s.get("ws_text_logged_time", clock(lg.durationSec), ex);
        Integer reps = loggedReps(v);
        if (reps == null) return ex;
        return s.plural("ws_text_logged", reps, reps, ex);
    }

    private String restCollapsedText(WorkoutLiveView v, WorkoutMirror.Plan p, WorkoutMirror.Step st) {
        WorkoutMirror.Logged lg = v.logged;
        if (lg == null) return s.get("ws_c_set", frac(st.setNo, st.setCount));
        if (lg.pr) return s.get("ws_c_logged_pr", lg.setNo);
        if ("moreReps".equals(lg.moment) && lg.momentValue != null && lg.momentValue >= 1) {
            int n = (int) Math.round(lg.momentValue);
            return s.plural("ws_c_logged_more", n, lg.setNo, n);
        }
        if ("moreKg".equals(lg.moment) && lg.momentValue != null && lg.momentValue > 0) {
            return s.get("ws_c_logged_kg", lg.setNo, weightNum(p, lg.momentValue));
        }
        if (lg.durationSec != null) return s.get("ws_c_logged_time", lg.setNo, clock(lg.durationSec));
        Integer reps = loggedReps(v);
        if (reps == null) return s.get("ws_c_set", frac(st.setNo, st.setCount));
        return reps == 1 ? s.get("ws_c_logged_one", lg.setNo) : s.get("ws_c_logged", lg.setNo, reps);
    }

    /** The logged set's reps: its own field, else (in rest) the pending reps, which are its values. */
    static Integer loggedReps(WorkoutLiveView v) {
        if (v.logged == null) return null;
        if (v.logged.reps != null) return v.logged.reps;
        return v.snap.pendingReps;
    }

    /**
     * The §4.6 / §4.7 actions, at most three; the first is the primary button. Also the pill.
     * 3.0.1: two taps per set, start then done. Outside a set the first action starts it
     * ({@code start {id}}); in a set it logs it ({@code log {id}}). Undo is never the first action
     * (the app's utility row, DONE's "undo last set" and the watch keep it).
     */
    private void actions(Card c, WorkoutLiveView v, WorkoutMirror.Plan p, WorkoutMirror.Step st, WorkoutMirror.Values g) {
        List<Action> out = c.actions;
        // 1. start, done (in a set) or the hold's start
        Action first;
        Action pill;
        if (st.timed()) {
            first = new Action(K_HOLD_START, s.get("ws_action_hold_start", st.setNo), REQ_LOG, WorkoutMirror.C_LOG, st.setId, null, null, null, false);
            pill = new Action(K_HOLD_START, s.get("ws_pill_hold_start", st.setNo), REQ_PILL, WorkoutMirror.C_LOG, st.setId, null, null, null, false);
        } else if (v.started) {
            first = new Action(K_LOG, s.get("ws_action_log", st.setNo), REQ_LOG, WorkoutMirror.C_LOG, st.setId, null, null, null, false);
            pill = new Action(K_LOG, s.get("ws_pill_log", st.setNo), REQ_PILL, WorkoutMirror.C_LOG, st.setId, null, null, null, false);
        } else {
            first = new Action(K_START, s.get("ws_action_start_set", st.setNo), REQ_START, WorkoutMirror.C_START, st.setId, null, null, null, false);
            pill = new Action(K_START, s.get("ws_pill_start", st.setNo), REQ_PILL, WorkoutMirror.C_START, st.setId, null, null, null, false);
        }
        out.add(first);
        c.pill = pill;

        if (v.started) {
            // In set: log fewer (target ≥ 2), also on the exercise's first set
            Integer target = g != null && g.reps != null ? g.reps : st.target();
            if (target != null && target >= 2) {
                int n = target - 1;
                out.add(new Action(K_FEWER, s.plural("ws_action_log_fewer", n, n), REQ_LOG_FEWER, WorkoutMirror.C_LOG, st.setId, null, (double) n, null, false));
            }
        } else if (v.rest()) {
            out.add(more(st));
            // the reps correction of the logged set, never from a card about the next exercise
            Integer reps = loggedReps(v);
            if (!v.nextExercise && v.logged != null && WorkoutLiveView.sameExercise(v.logged, v.step) && v.logged.durationSec == null && reps != null && reps >= 2) {
                out.add(new Action(K_REPS, s.get("ws_action_reps", v.logged.setNo, reps - 1), REQ_REPS, WorkoutMirror.C_REPS, v.logged.setId, (double) (reps - 1), null, null, false));
            }
        } else if (v.intro) {
            // GO · intro: the weight steps (resulting loads), never +30 or the reps action
            Double kg = g != null ? g.weightKg : st.weightKg;
            Double inc = st.incrementKg;
            if (!st.timed() && kg != null && kg > 0 && inc != null && inc > 0) {
                double down = Math.round((kg - inc) * 1000.0) / 1000.0;
                double up = Math.round((kg + inc) * 1000.0) / 1000.0;
                String key = lb(p) ? "ws_action_weight_lb" : "ws_action_weight";
                if (down > 0) out.add(new Action(K_W_DOWN, s.get(key, weightNum(p, down)), REQ_W_DOWN, WorkoutMirror.C_NEXT, st.setId, null, null, down, true));
                out.add(new Action(K_W_UP, s.get(key, weightNum(p, up)), REQ_W_UP, WorkoutMirror.C_NEXT, st.setId, null, null, up, true));
            }
        } else {
            // GO: +30 s when late after a counted rest (log fewer is in the set, 3.0.1)
            if (v.late && v.restPhase() && !v.superset && !v.drop) out.add(more(st));
        }
        while (out.size() > MAX_ACTIONS) out.remove(out.size() - 1);
    }

    private Action more(WorkoutMirror.Step st) {
        return new Action(K_MORE, s.get("ws_action_more"), REQ_PLUS, WorkoutMirror.C_ADJUST_REST, st.setId, (double) MORE_SEC, null, null, false);
    }

    // ---- DONE and SAVED ------------------------------------------------------------------------

    /** "האימון הושלם · 32 סטים · 2 שיאים", or "האימון נגמר · 6 מתוך 32 סטים" when sets were left. */
    String doneTitle(WorkoutMirror.Plan p, WorkoutMirror.Snapshot snap) {
        int done = snap.setsDone;
        int total = Math.max(p.setsTotal, snap.setsTotal);
        if (done < total) return s.get("ws_title_done_skips", done, total);
        if (snap.prCount == 1) return s.get("ws_title_done_pr1", done);
        if (snap.prCount > 1) return s.get("ws_title_done_prn", done, snap.prCount);
        return s.get("ws_title_done", done);
    }

    /** "אימון שלישי השבוע · 58 דק׳" (no week number: the minutes alone). */
    String doneText(WorkoutMirror.Plan p, WorkoutMirror.Snapshot snap, long now) {
        long end = WorkoutMirror.DONE.equals(snap.phase) && snap.phaseStartedAt > 0 ? snap.phaseStartedAt : now;
        long min = p.startedAt > 0 ? Math.max(0L, Math.round((end - p.startedAt) / 60_000.0)) : 0L;
        String m = String.valueOf(min);
        if (p.weekNo >= 1 && p.weekNo <= 7) return s.get("ws_text_done_week", s.get("ws_ord_" + p.weekNo), m);
        if (p.weekNo >= 8) return s.get("ws_text_done_week_n", p.weekNo, m);
        return s.get("ws_text_done_time", m);
    }

    String doneBig(WorkoutMirror.Plan p, WorkoutMirror.Snapshot snap, long now) {
        return doneText(p, snap, now) + "\n" + s.get("ws_big_done");
    }

    /**
     * The DONE card in CLASSIC's big-button views (§4.6, owner directive 1): the check as the hero,
     * the summary, [שמירה] as the primary button and the collapsed pill, "undo last set" beside it.
     */
    Card doneCard(WorkoutLiveView v) {
        Card c = new Card();
        c.tone = TONE_DONE;
        c.heroCheck = true;
        c.title = doneTitle(v.plan, v.snap);
        c.cTitle = c.title;
        c.text = doneText(v.plan, v.snap, v.now);
        c.cText = c.text;
        c.actions = doneActions(v.plan, v.snap, v.canUndo, v.undoSetId != null ? v.undoSetId : "");
        c.pill = c.actions.get(0);
        return c;
    }

    /** DONE actions: Save, then "undo last set" while a native undo exists (§4.6). */
    List<Action> doneActions(WorkoutMirror.Plan p, WorkoutMirror.Snapshot snap, boolean canUndo, String undoSetId) {
        List<Action> out = new ArrayList<>();
        out.add(new Action(K_SAVE, s.get("ws_action_save"), REQ_DONE_SAVE, C_SAVE, "done", null, null, null, false));
        if (canUndo && !snap.ended) out.add(new Action(K_UNDO_LAST, s.get("ws_action_undo_last"), REQ_UNDO, WorkoutMirror.C_UNDO, undoSetId, null, null, null, false));
        return out;
    }

    String savedTitle(WorkoutMirror.Snapshot snap) {
        String sets;
        if (snap.prCount == 1) sets = s.get("ws_saved_sets_pr1", snap.setsDone);
        else if (snap.prCount > 1) sets = s.get("ws_saved_sets_prn", snap.setsDone, snap.prCount);
        else sets = s.get("ws_saved_sets", snap.setsDone);
        return s.get("ws_title_saved", sets);
    }

    String savedText() {
        return s.get("ws_text_saved");
    }

    // ---- the rest-end alert (ID_ALERT; B6: no bidi controls anywhere) -------------------------

    String alertTitle(WorkoutLiveView v) {
        WorkoutMirror.Step st = v.step;
        if (st == null) return "";
        if (v.intro || v.nextExercise) return WorkoutBidi.strip(s.get("ws_title_go_new", exercise(st)));
        if (st.timed()) return WorkoutBidi.strip(s.get("ws_title_hold_go", frac(st.setNo, st.setCount), clock(st.durationSec)));
        return WorkoutBidi.strip(s.get(v.lastSet ? "ws_title_go_last" : "ws_title_go", frac(st.setNo, st.setCount), load(v.plan, st, v.go)));
    }

    String alertText(WorkoutLiveView v) {
        WorkoutMirror.Step st = v.step;
        if (st == null) return "";
        if (v.intro || v.nextExercise) {
            String t = load(v.plan, st, v.go);
            String memo = WorkoutBidi.memoForAlert(st.memo);
            return WorkoutBidi.strip(memo.isEmpty() ? t : t + " · " + memo);
        }
        return WorkoutBidi.strip(s.get("ws_alert_text", exercise(st)));
    }

    String alertAction() {
        return WorkoutBidi.strip(s.get("ws_action_more"));
    }

    // ---- the music controls (WorkoutMedia; the watch's language, no resources, no bidi controls) --

    /** The media title once every set is logged. */
    static String mediaAllLogged(String language) {
        switch (WorkoutMirror.language(language, WorkoutMirror.LANG_EN)) {
            case WorkoutMirror.LANG_HE:
                return "כל הסטים נרשמו";
            case WorkoutMirror.LANG_FR:
                return "Toutes les séries enregistrées";
            default:
                return "All sets logged";
        }
    }

    /** The media subtitle: "Set 2/4" / "סט 2/4" / "Série 2/4" (a warm-up: "Warm-up 2/4" …). */
    static String mediaSetLabel(WorkoutMirror.Step st, String language) {
        String n = frac(st.setNo, st.setCount);
        switch (WorkoutMirror.language(language, WorkoutMirror.LANG_EN)) {
            case WorkoutMirror.LANG_HE:
                return (st.isWarmup() ? "חימום " : "סט ") + n;
            case WorkoutMirror.LANG_FR:
                return (st.isWarmup() ? "Échauffement " : "Série ") + n;
            default:
                return (st.isWarmup() ? "Warm-up " : "Set ") + n;
        }
    }

    static List<Action> none() {
        return Collections.emptyList();
    }
}
