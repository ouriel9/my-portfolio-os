package app.forma.training;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.TreeSet;

/**
 * Native mirror of the focus-mode state machine (src/features/focus/machine.ts), contract
 * docs/V2-CONTRACTS.md §6 "Native mirror". Plain Java, no Android types: unit-tested on the JVM
 * (src/test/java/app/forma/training/WorkoutMirrorTest.java).
 *
 * <p>JS is the source of truth. It sends a {@link Plan} (the remaining sets in walking order,
 * starting with the cursor set) and a {@link Snapshot} (the cursor). While JS may be paused, the
 * notification buttons, the music buttons and the watch press {@link #press}: the command is
 * queued with an increasing {@code seq} (above the snapshot's {@code nativeSeq}) and applied here
 * so the notification shows the result right away. JS drains the queue and replays it through the
 * real reducer; its next snapshot acknowledges the commands ({@code nativeSeq}).
 *
 * <p>The state shown natively is always derived: the last JS snapshot plus every queued command
 * JS has not acknowledged yet, replayed in seq order ({@link #rebuild}). So a JS snapshot that
 * arrives before JS drained the queue does not undo the presses on screen, and the native undo
 * stack only covers presses since that snapshot (JS keeps its own undo history).
 *
 * <p>Semantics (per command, each at its own time {@code at}):
 * <ul>
 *   <li>{@code finish} (working only): logs steps[i] with the pending values; rest before the next
 *       open step ({@code restEndsAt = at + rest}), or done after the last one.</li>
 *   <li>{@code start} (ready / rest): working of the cursor step; from rest its targets are the
 *       pending values, from ready the pending values stay.</li>
 *   <li>{@code reps} / {@code weight}: absolute values (rest: the logged set; else the cursor set).</li>
 *   <li>{@code adjustRest v} (rest): from max(restEndsAt, at); {@code endRest}: the countdown ends now.</li>
 *   <li>{@code skipSet}, {@code skipExercise}: ready / working go to ready on the next open step,
 *       rest keeps running and only the cursor moves; nothing left: done.</li>
 *   <li>{@code undo}: reverts the last transition made here (start / finish / log / skip).</li>
 *   <li>{@code end}: done (the JS controller finishes the workout when it drains it).</li>
 *   <li>v3 (docs/V3-WORKOUT-UX.md §2.5–2.7): {@code log {id, r}} starts and logs in one step (the
 *       LOG table), {@code next {id, r, w}} edits the upcoming set's target ({@code cursor.next} in
 *       rest), {@code reps} / {@code adjustRest} / {@code undo} carry an optional set id, and both
 *       2 s guards ({@link #LOG_GUARD_MS}, {@link #UNDO_GUARD_MS}) apply.</li>
 *   <li>3.0.1 (§2.6): the card works in two taps, {@code start {id}} then {@code log {id}}. From the
 *       card ({@link #SRC_NOTIFICATION}) a start within {@link #START_GUARD_MS} of the last log, and
 *       an end ({@code log} or {@code finish}) within {@link #SET_GUARD_MS} of the set's start, do
 *       nothing; the watch and the music buttons are exempt, and an auto-paced hold's Skip keeps
 *       {@link #LOG_GUARD_MS} ({@link #endGuardMs}). {@code start} / {@code finish} with an
 *       id are no-ops on another set (machine.ts tapEvent).</li>
 *   <li>Stretch auto pace (docs/V3-CONTRACTS.md §14.2, only when {@link #auto} holds):
 *       {@code pause} / {@code resume} (the phase moves by the pause), {@code setHold {v, id}}
 *       (absolute), {@code autoEnd {id}} / {@code autoStart {id}} (idempotent edges at their due
 *       time).</li>
 * </ul>
 * Not thread-safe: the caller (WorkoutSession) serialises access.
 */
final class WorkoutMirror {

    static final String READY = "ready";
    static final String WORKING = "working";
    static final String REST = "rest";
    static final String DONE = "done";

    static final String C_START = "start";
    static final String C_FINISH = "finish";
    static final String C_UNDO = "undo";
    static final String C_REPS = "reps";
    static final String C_WEIGHT = "weight";
    static final String C_ADJUST_REST = "adjustRest";
    static final String C_END_REST = "endRest";
    static final String C_SKIP_SET = "skipSet";
    static final String C_SKIP_EXERCISE = "skipExercise";
    static final String C_END = "end";
    /** v3: start and log the cursor set in one step ({@code id}, optional {@code r}). */
    static final String C_LOG = "log";
    /** v3: the upcoming set's target ({@code id}, {@code r} and / or {@code w}, absolute). */
    static final String C_NEXT = "next";
    /** Stretch auto pace (V3-CONTRACTS §14.2): freeze the hold or countdown ({@code at}). */
    static final String C_PAUSE = "pause";
    /** {@code setHold}'s phase key {@code ph} (the watch's hold command): the hold, or the countdown before it. */
    static final String PH_HOLD = "w";
    static final String PH_COUNTDOWN = "r";
    /** Auto pace: go on, the hold or countdown moved by the pause. */
    static final String C_RESUME = "resume";
    /** Auto pace: the hold's (or countdown's) new total in seconds ({@code v}, absolute), for set {@code id}. */
    static final String C_SET_HOLD = "setHold";
    /** Auto pace: the hold of set {@code id} reached its target (the watch's {@code ae}). */
    static final String C_AUTO_END = "autoEnd";
    /** Auto pace: the countdown before set {@code id} reached 0 (the watch's {@code as}). */
    static final String C_AUTO_START = "autoStart";

    /**
     * D38, sync v4: {@code undo {id, uk: "start"}} undoes the START of set id (the watch's "Cancel
     * set N"), only when the newest entry started that set and logged nothing.
     */
    static final String UK_START = "start";

    static final String SRC_NOTIFICATION = "notification";
    static final String SRC_MEDIA = "media";
    static final String SRC_WATCH = "watch";

    /** Same cap as the JS reducer (UNDO_LIMIT). */
    static final int UNDO_LIMIT = 30;
    /** A LOG this soon after the last one is the bounce of a double tap (§2.5 row 3). */
    static final long LOG_GUARD_MS = 2_000L;
    /** An undo {id} this soon after its LOG is the second tap of a double tap (§2.6). */
    static final long UNDO_GUARD_MS = 2_000L;
    /** 3.0.1: a start from the card this soon after the last log is the bounce of the "done" tap (§2.6). */
    static final long START_GUARD_MS = 2_000L;
    /** 3.0.1: a set the card started less than this long ago is not ended by the card (§2.6). */
    static final long SET_GUARD_MS = 3_000L;
    /** setStartAt (§2.7): a LOG in GO began at most this long ago (SET_WINDOW_MAX_SEC). */
    static final long SET_WINDOW_MAX_MS = 90_000L;
    /** setStartAt (§2.7): a rest cut short by a LOG: a typical set (EARLY_SET_EST_SEC). */
    static final long EARLY_SET_EST_MS = 45_000L;
    /** {@code setHold}: the target stays within 1 s … 1 h. */
    static final int HOLD_MAX_SEC = 3600;

    static boolean isCommand(String c) {
        if (c == null) return false;
        switch (c) {
            case C_START:
            case C_FINISH:
            case C_UNDO:
            case C_REPS:
            case C_WEIGHT:
            case C_ADJUST_REST:
            case C_END_REST:
            case C_SKIP_SET:
            case C_SKIP_EXERCISE:
            case C_END:
            case C_LOG:
            case C_NEXT:
            case C_PAUSE:
            case C_RESUME:
            case C_SET_HOLD:
            case C_AUTO_END:
            case C_AUTO_START:
                return true;
            default:
                return false;
        }
    }

    static boolean isSource(String s) {
        return SRC_NOTIFICATION.equals(s) || SRC_MEDIA.equals(s) || SRC_WATCH.equals(s);
    }

    // =========================================================================================
    // Model (field names follow SessionPlan / SessionSnapshot in src/native/workoutSession.ts)
    // =========================================================================================

    // ---- languages (Locale in src/i18n/index.ts) ------------------------------------------------

    /** Hebrew: the default, the only right-to-left one. */
    static final String LANG_HE = "he";
    static final String LANG_EN = "en";
    /** 3.2.0: French (left to right). */
    static final String LANG_FR = "fr";

    /**
     * "he" | "en" | "fr" for a language code (any region, any case; "iw" is Android's old code for
     * Hebrew), else {@code fallback}.
     */
    static String language(String code, String fallback) {
        if (code == null) return fallback;
        String t = code.trim().toLowerCase(java.util.Locale.ROOT);
        if (t.equals(LANG_HE) || t.startsWith("he-") || t.startsWith("he_") || t.equals("iw") || t.startsWith("iw-") || t.startsWith("iw_")) return LANG_HE;
        if (t.equals(LANG_FR) || t.startsWith("fr-") || t.startsWith("fr_")) return LANG_FR;
        if (t.equals(LANG_EN) || t.startsWith("en-") || t.startsWith("en_")) return LANG_EN;
        return fallback;
    }

    /** Only Hebrew reads right to left (B1); English and French are left to right. */
    static boolean rtl(String language) {
        return LANG_HE.equals(language);
    }

    /** LocalizedText: {@code fr} is optional (an older JS build sends he / en only) and falls back to {@code en}. */
    static final class Text {
        final String he;
        final String en;
        final String fr;

        Text(String he, String en) {
            this(he, en, "");
        }

        Text(String he, String en, String fr) {
            this.he = he != null ? he : "";
            this.en = en != null ? en : "";
            this.fr = fr != null ? fr : "";
        }

        String get(String locale) {
            if (LANG_HE.equals(locale)) return he;
            if (LANG_FR.equals(locale)) return fr.isEmpty() ? en : fr;
            return en;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Text && ((Text) o).he.equals(he) && ((Text) o).en.equals(en) && ((Text) o).fr.equals(fr);
        }

        @Override
        public int hashCode() {
            return (he.hashCode() * 31 + en.hashCode()) * 31 + fr.hashCode();
        }
    }

    static final Text EMPTY = new Text("", "", "");

    /** SessionPlanStep. */
    static final class Step {
        String setId = "";
        int exerciseIndex;
        int setIndex;
        String exerciseId = "";
        Text exercise = EMPTY;
        int exerciseNo;
        int exerciseCount;
        int setNo;
        int setCount;
        /** warmup | normal | drop | failure */
        String kind = "normal";
        Double weightKg;
        Text weightLabel = EMPTY;
        Integer reps;
        Integer durationSec;
        int restAfterSec;
        /** v3 (optional): the owner's station memo, ≤ 40 chars, user text (B9). */
        String memo = "";
        /**
         * v3: the transition INTO this step is 0 s inside a superset group; false: an exercise whose
         * own rest is 0 s; null (v2 plans): unknown, a 0 s transition counts as a superset.
         */
        Boolean superset;
        /** v3: target reps for "✓ רק 7 חזרות" (null: falls back to {@link #reps}). */
        Integer targetReps;
        /** v3: the weight step of GO · intro (null / 0: no weight actions). */
        Double incrementKg;
        /** Stretch (§14.1): 'left' | 'right' | null, the side of this hold. */
        String side;
        /** Stretch: 'auto' | 'manual' | null (null: the snapshot's pace). */
        String pace;
        /** Stretch: sub-cue offsets inside the hold, seconds (PNF: [5]); null = none. */
        int[] cueAt;
        /** 3.2.0 (D71): the movement class the watch counts this set's reps by (garmin RepCount.mc); 0 = not counted. */
        int mv;

        boolean isWarmup() {
            return "warmup".equals(kind);
        }

        boolean timed() {
            return durationSec != null;
        }

        /** The reps "✓ רק N" counts down from. */
        Integer target() {
            return targetReps != null ? targetReps : reps;
        }
    }

    /** Optional per-exercise counts (SessionPlan.exerciseSets, additive request): not-skipped sets / logged sets. */
    static final class ExerciseSets {
        final int total;
        final int done;

        ExerciseSets(int total, int done) {
            this.total = Math.max(0, total);
            this.done = Math.max(0, Math.min(done, this.total));
        }
    }

    /** SessionPlan. */
    static final class Plan {
        String sessionId = "";
        String title = "";
        long startedAt;
        String units = "kg";
        /** 'he' | 'en' | 'fr' ({@link #language}): the card's language. */
        String locale = "en";
        /** 'he' | 'en' | 'fr': the watch's (names, load labels, the media title); the watch's {@code lg}. */
        String watchLanguage = "en";
        List<Step> steps = new ArrayList<>();
        int setsTotal;
        int exerciseCount;
        boolean mediaControl;
        boolean garmin = true;
        /** Null when JS does not send it. */
        List<ExerciseSets> exerciseSets;
        /** v3: 'auto' | 'card' | 'live' (§4.2). */
        String notificationStyle = "auto";
        /** v3: hidden developer setting (§4.2, s25). */
        boolean debugForceLive;
        /** v3: the watch should record (V3 §7): drives "השעון לא מקליט". */
        boolean garminRecord;
        /** v3: the route-NONE chime in earbuds (§4.10). */
        boolean earbudChime = true;
        /** v3: this workout's number in the week (DONE text); 0 = unknown. */
        int weekNo;
        /** Garmin 2b: Settings.watchHeartRate; false sends the watch {@code hs: 0} (V3-SPEC §5.2). */
        boolean watchHeartRate = true;
        /** Garmin 2b: Settings.openWatchApp, the one open request per session (V3-SPEC §7.9). */
        boolean openWatchApp = true;
        /** Garmin 2b: the watch's activity kind ({@code ak}): 'strength' | 'stretch'. */
        String activityKind = "strength";
        /** 3.2.0 (D57): the rest display, the watch's {@code rd} bits (1 counts up, 2 shows the total); 0 = not sent. */
        int restDisplay;
        /** 3.2.0 (D56): the watch fields' codes in order, the watch's {@code wf}; null = not sent (an empty list is sent). */
        int[] watchFields;
    }

    /** SessionSnapshot.logged. */
    static final class Logged {
        String setId = "";
        Text exercise = EMPTY;
        int setNo;
        int setCount;
        /** A timed set: the seconds it was held (watch {@code k:'time'} / {@code d}); null for a reps set or unknown. */
        Integer durationSec;
        /** v3 (optional fields; -1 / null when JS does not send them). */
        int exerciseIndex = -1;
        Integer reps;
        Double weightKg;
        boolean pr;
        /** 'pr' | 'moreReps' | 'moreKg' | null. */
        String moment;
        Double momentValue;
        String source;
        /** Native only: setStartAt (§2.7) when the mirror logged it. */
        Long startedAt;

        Logged copy() {
            Logged l = new Logged();
            l.setId = setId;
            l.exercise = exercise;
            l.setNo = setNo;
            l.setCount = setCount;
            l.durationSec = durationSec;
            l.exerciseIndex = exerciseIndex;
            l.reps = reps;
            l.weightKg = weightKg;
            l.pr = pr;
            l.moment = moment;
            l.momentValue = momentValue;
            l.source = source;
            l.startedAt = startedAt;
            return l;
        }
    }

    /** v3 cursor.next (§2.5): the lifter's change to the upcoming set's target, rest only. */
    static final class Next {
        boolean hasReps;
        Integer reps;
        boolean hasWeight;
        Double weightKg;

        Next copy() {
            Next n = new Next();
            n.hasReps = hasReps;
            n.reps = reps;
            n.hasWeight = hasWeight;
            n.weightKg = weightKg;
            return n;
        }
    }

    /** goValues (§2.5): what a LOG logs now and what the GO screen shows. */
    static final class Values {
        final Integer reps;
        final Double weightKg;

        Values(Integer reps, Double weightKg) {
            this.reps = reps;
            this.weightKg = weightKg;
        }
    }

    /** SessionSnapshot, plus the bookkeeping the mirror adds while walking natively. */
    static final class Snapshot {
        long rev;
        long nativeSeq;
        String phase = READY;
        int stepIndex;
        long phaseStartedAt;
        Long restEndsAt;
        Integer restSec;
        Integer pendingReps;
        Double pendingWeightKg;
        Logged logged;
        int setsDone;
        int setsTotal;
        int exerciseNo;
        long updatedAt;
        /** v3: when the last LOG logged a set (the log, start and undo guards; 3.0.1 has no undo window). */
        Long lastLogAt;
        /** v3: rest only, the upcoming set's override (§2.5). */
        Next next;
        /** v3: records in this session (DONE title). */
        int prCount;
        /** v3 / phase 4 (optional): auto pace and its pause. */
        Long pausedAt;
        String pace;
        /** Stretch auto pace: the current hold's target in seconds, +10 s included (null: the step's durationSec). */
        Integer holdSec;
        /** Native only: steps logged / skipped here since the JS snapshot. */
        final TreeSet<Integer> done = new TreeSet<>();
        final TreeSet<Integer> skipped = new TreeSet<>();
        /** Native only: closed with the {@code end} command (not by logging the last set). */
        boolean ended;

        Snapshot copy() {
            Snapshot s = new Snapshot();
            s.rev = rev;
            s.nativeSeq = nativeSeq;
            s.phase = phase;
            s.stepIndex = stepIndex;
            s.phaseStartedAt = phaseStartedAt;
            s.restEndsAt = restEndsAt;
            s.restSec = restSec;
            s.pendingReps = pendingReps;
            s.pendingWeightKg = pendingWeightKg;
            s.logged = logged; // immutable once created
            s.setsDone = setsDone;
            s.setsTotal = setsTotal;
            s.exerciseNo = exerciseNo;
            s.updatedAt = updatedAt;
            s.lastLogAt = lastLogAt;
            s.next = next != null ? next.copy() : null;
            s.prCount = prCount;
            s.pausedAt = pausedAt;
            s.pace = pace;
            s.holdSec = holdSec;
            s.done.addAll(done);
            s.skipped.addAll(skipped);
            s.ended = ended;
            return s;
        }

        boolean closed(int i) {
            return done.contains(i) || skipped.contains(i);
        }
    }

    /** NativeCommand. */
    static final class Command {
        final String c;
        /** Null when the command carries no value. */
        final Double v;
        final long at;
        final long seq;
        final String source;
        /** v3: the set the press was made for (null: any). */
        final String id;
        /** v3: reps ({@code log}, {@code next}); null when absent. */
        final Double r;
        /** v3: weight ({@code next}); meaningful only when {@link #hasW} (null = bodyweight). */
        final Double w;
        final boolean hasW;
        /**
         * {@code setHold} from the watch: the phase the +10 s was meant for ({@link #PH_HOLD} or
         * {@link #PH_COUNTDOWN}); null applies it to either (V3-CONTRACTS §14.2).
         */
        final String ph;
        /**
         * D38, sync v4 ({@code wg: 1}): the watch enforced the 3 s / 2 s guards on its own screen, so
         * the start, end, log and undo guards are skipped here; the set binding and the phase checks stay.
         */
        final boolean wg;
        /** D38: {@link #UK_START} on an undo, else null. */
        final String uk;

        Command(String c, Double v, long at, long seq, String source) {
            this(c, v, null, null, null, false, at, seq, source);
        }

        Command(String c, Double v, String id, Double r, Double w, boolean hasW, long at, long seq, String source) {
            this(c, v, id, r, w, hasW, at, seq, source, null);
        }

        Command(String c, Double v, String id, Double r, Double w, boolean hasW, long at, long seq, String source, String ph) {
            this(c, v, id, r, w, hasW, at, seq, source, ph, false, null);
        }

        Command(String c, Double v, String id, Double r, Double w, boolean hasW, long at, long seq, String source, String ph, boolean wg, String uk) {
            this.ph = PH_HOLD.equals(ph) || PH_COUNTDOWN.equals(ph) ? ph : null;
            this.wg = wg;
            this.uk = C_UNDO.equals(c) && UK_START.equals(uk) ? UK_START : null;
            this.c = c;
            this.v = v;
            this.id = id != null && !id.isEmpty() ? id : null;
            this.r = r;
            this.w = hasW ? w : null;
            this.hasW = hasW;
            this.at = at;
            this.seq = seq;
            this.source = source;
        }
    }

    /**
     * One undo entry: the cursor before a transition, the set that transition logged (if a LOG)
     * and the set it started (a TAP from READY / REST; D38's {@code uk: "start"}).
     */
    private static final class UndoEntry {
        final Snapshot before;
        final String loggedSetId;
        final String startedSetId;
        final long at;

        UndoEntry(Snapshot before, String loggedSetId, String startedSetId, long at) {
            this.before = before;
            this.loggedSetId = loggedSetId;
            this.startedSetId = startedSetId;
            this.at = at;
        }
    }

    // =========================================================================================
    // State
    // =========================================================================================

    private Plan plan;
    /** The last snapshot JS sent (never mutated). */
    private Snapshot js;
    /** The state shown natively: js + unacknowledged commands. */
    private Snapshot cur;
    private final Deque<UndoEntry> undo = new ArrayDeque<>();
    /** Commands JS has not acknowledged (seq > js.nativeSeq), oldest first. */
    private final List<Command> log = new ArrayList<>();
    private long lastSeq;
    /** Highest seq returned by drain() in this process / JS context (not persisted). */
    private long deliveredSeq;

    boolean active() {
        return plan != null && cur != null;
    }

    Plan plan() {
        return plan;
    }

    /** The JS snapshot as received (for persistence). */
    Snapshot jsSnapshot() {
        return js;
    }

    /** The derived state (do not mutate). */
    Snapshot state() {
        return cur;
    }

    /** Unacknowledged commands, oldest first (for persistence). */
    List<Command> log() {
        return Collections.unmodifiableList(log);
    }

    long lastSeq() {
        return lastSeq;
    }

    boolean canUndo() {
        return !undo.isEmpty();
    }

    /**
     * The newest undo entry logged a set (§2.2 {@code topUndoIsLog}). With no native entry since
     * the JS snapshot, a snapshot that carries a logged set and {@code lastLogAt} counts as one
     * (docs/V3-CONTRACTS.md §10.2): JS's own {@code UNDO {id}} rule keeps a stale offer harmless.
     */
    boolean topUndoIsLog() {
        UndoEntry top = undo.peekLast();
        if (top != null) return top.loggedSetId != null;
        return cur != null && cur.logged != null && cur.lastLogAt != null;
    }

    /** The set an undo would undo (the DONE card, the watch): the newest native LOG's set, else the snapshot's logged set. */
    String undoSetId() {
        UndoEntry top = undo.peekLast();
        if (top != null) return top.loggedSetId;
        return cur != null && cur.logged != null ? cur.logged.setId : null;
    }

    /** The cursor step (in rest: the upcoming one), or null when done. */
    Step currentStep() {
        return cur == null ? null : stepAt(cur.stepIndex);
    }

    Step stepAt(int i) {
        if (plan == null || i < 0 || i >= plan.steps.size()) return null;
        return plan.steps.get(i);
    }

    /** The open step after the cursor if the cursor step is completed now (working / ready: "next up"). */
    Step upcomingAfterCurrent() {
        if (cur == null || cur.stepIndex < 0) return null;
        int j = nextOpen(cur, cur.stepIndex);
        return j < 0 ? null : plan.steps.get(j);
    }

    // =========================================================================================
    // JS → native
    // =========================================================================================

    /**
     * start(plan, snapshot): (re)starts the session or replaces the plan. Returns false when the
     * snapshot is older than the one held for the same session (out-of-order delivery).
     */
    boolean start(Plan p, Snapshot s) {
        if (p == null || s == null) return false;
        boolean sameSession = plan != null && plan.sessionId.equals(p.sessionId);
        if (sameSession && isOlder(s)) return false;
        if (!sameSession) {
            log.clear();
            lastSeq = s.nativeSeq;
            deliveredSeq = s.nativeSeq;
        }
        plan = p;
        accept(s);
        return true;
    }

    /** update(snapshot) along the current plan. False when ignored (no session / older rev). */
    boolean update(Snapshot s) {
        if (plan == null || s == null || isOlder(s)) return false;
        accept(s);
        return true;
    }

    /** Restores a persisted session (process start). */
    void restore(Plan p, Snapshot s, List<Command> pending, long seq) {
        plan = p;
        log.clear();
        if (pending != null) log.addAll(pending);
        lastSeq = Math.max(seq, s.nativeSeq);
        deliveredSeq = s.nativeSeq;
        accept(s);
    }

    void clear() {
        plan = null;
        js = null;
        cur = null;
        undo.clear();
        log.clear();
        lastSeq = 0;
        deliveredSeq = 0;
    }

    /**
     * "Older" = a lower rev that is not newer in time either. A state reset on the JS side (rev
     * back to 0 after a backup import) carries a newer updatedAt and is accepted.
     */
    private boolean isOlder(Snapshot s) {
        return js != null && s.rev < js.rev && s.updatedAt <= js.updatedAt;
    }

    private void accept(Snapshot s) {
        Snapshot clean = s.copy();
        clean.done.clear();
        clean.skipped.clear();
        clean.ended = false;
        js = clean;
        // Commands JS has applied (seq <= nativeSeq) are acknowledged.
        for (int k = log.size() - 1; k >= 0; k--) if (log.get(k).seq <= clean.nativeSeq) log.remove(k);
        if (lastSeq < clean.nativeSeq) lastSeq = clean.nativeSeq;
        if (deliveredSeq < clean.nativeSeq) deliveredSeq = clean.nativeSeq;
        rebuild();
    }

    /** cur = js + the unacknowledged commands, replayed in seq order. */
    private void rebuild() {
        cur = js.copy();
        undo.clear();
        for (Command c : log) apply(c);
    }

    /** Returns the queued commands JS has not been given yet and marks them delivered. */
    List<Command> drain() {
        List<Command> out = new ArrayList<>();
        for (Command c : log) if (c.seq > deliveredSeq) out.add(c);
        if (!out.isEmpty()) deliveredSeq = out.get(out.size() - 1).seq;
        return out;
    }

    /** A new JS context (app restart, activity recreated): the next drain returns every unacknowledged command again. */
    void resetDelivery() {
        deliveredSeq = js != null ? js.nativeSeq : 0;
    }

    // =========================================================================================
    // Presses (notification, music buttons, watch)
    // =========================================================================================

    /**
     * Queues and applies a press. Every press is queued, also one that changes nothing here: JS
     * decides with the real reducer (its state may differ, e.g. a carried load). Returns null
     * when no session is active or the command name is unknown.
     */
    Command press(String c, Double v, long at, String source) {
        return press(c, v, null, null, null, false, at, source);
    }

    /** v3: a press with the set id and the {@code r} / {@code w} fields of NativeCommand. */
    Command press(String c, Double v, String id, Double r, Double w, boolean hasW, long at, String source) {
        return press(c, v, id, r, w, hasW, at, source, null);
    }

    /** {@code ph}: the phase a watch {@code setHold} was meant for (see {@link Command#ph}). */
    Command press(String c, Double v, String id, Double r, Double w, boolean hasW, long at, String source, String ph) {
        return press(c, v, id, r, w, hasW, at, source, ph, false, null);
    }

    /** D38, sync v4: {@code wg} and {@code uk} (see {@link Command#wg}, {@link Command#uk}). */
    Command press(String c, Double v, String id, Double r, Double w, boolean hasW, long at, String source, String ph, boolean wg, String uk) {
        if (!active() || !isCommand(c)) return null;
        // An auto edge counts at its due time, so JS's AUTO {at} logs exactly the target (§14.2).
        Long due = C_AUTO_END.equals(c) || C_AUTO_START.equals(c) ? autoDue(c, id) : null;
        if (due != null && due < at) at = due;
        long seq = Math.max(lastSeq, js.nativeSeq) + 1;
        lastSeq = seq;
        Command cmd = new Command(c, v, id, r, w, hasW, at, seq, isSource(source) ? source : SRC_NOTIFICATION, ph, wg, uk);
        log.add(cmd);
        apply(cmd);
        return cmd;
    }

    /** Applies one command to {@code cur}. Returns true when the state changed. */
    boolean apply(Command cmd) {
        if (cur == null || plan == null) return false;
        boolean changed;
        switch (cmd.c) {
            case C_START:
                changed = tapAllowed(cmd) && start(cmd.at);
                break;
            case C_FINISH:
                changed = tapAllowed(cmd) && finish(cmd.at, null, null);
                break;
            case C_LOG:
                changed = logSet(cmd);
                break;
            case C_NEXT:
                changed = setNext(cmd);
                break;
            case C_UNDO:
                changed = undo(cmd);
                break;
            case C_REPS:
                changed = cmd.v != null && (cmd.id == null || (cur.logged != null && cmd.id.equals(cur.logged.setId))) && setReps(cmd.v);
                break;
            case C_WEIGHT:
                changed = cmd.v != null && setWeight(cmd.v);
                break;
            case C_ADJUST_REST:
                changed = cmd.v != null && (cmd.id == null || cursorIs(cmd.id)) && adjustRest(cmd.v, cmd.at);
                break;
            case C_END_REST:
                // D38: with an id (the watch's skip), only while the cursor is that set.
                changed = (cmd.id == null || cursorIs(cmd.id)) && endRest(cmd.at);
                break;
            case C_SKIP_SET:
                changed = skip(false, cmd.at);
                break;
            case C_SKIP_EXERCISE:
                changed = skip(true, cmd.at);
                break;
            case C_END:
                changed = end(cmd.at);
                break;
            case C_PAUSE:
                changed = pause(cmd.at);
                break;
            case C_RESUME:
                changed = resume(cmd.at);
                break;
            case C_SET_HOLD:
                changed = cmd.v != null && cmd.id != null && setHold(cmd.id, cmd.v, cmd.ph);
                break;
            case C_AUTO_END:
            case C_AUTO_START: {
                Long due = cmd.id != null ? autoDue(cmd.c, cmd.id) : null;
                if (due == null) changed = false;
                else if (C_AUTO_END.equals(cmd.c)) changed = finish(Math.min(cmd.at, due), null, null);
                else changed = start(Math.min(cmd.at, due));
                break;
            }
            default:
                changed = false;
        }
        if (changed) {
            cur.rev++;
            cur.updatedAt = Math.max(cur.updatedAt, cmd.at);
        }
        return changed;
    }

    private void pushUndo(long at) {
        pushUndo(null, null, at);
    }

    private void pushUndo(String loggedSetId, long at) {
        pushUndo(loggedSetId, null, at);
    }

    private void pushUndo(String loggedSetId, String startedSetId, long at) {
        undo.addLast(new UndoEntry(cur.copy(), loggedSetId, startedSetId, at));
        while (undo.size() > UNDO_LIMIT) undo.removeFirst();
    }

    /** The card's two taps (3.0.1, §2.6): the card or the app; the watch and the music buttons are exempt. */
    static boolean isTapSource(String source) {
        return SRC_NOTIFICATION.equals(source);
    }

    /**
     * machine.ts endGuardMs (3.0.1, §2.6): a set or hold that started less than this long ago is not
     * ended by a press from {@code source}. The card puts "done" where "start" was: {@link #SET_GUARD_MS};
     * the watch, the music buttons and an auto-paced hold's Skip keep {@link #LOG_GUARD_MS}.
     */
    private long endGuardMs(Step step, String source) {
        return isTapSource(source) && !auto(cur, step) ? SET_GUARD_MS : LOG_GUARD_MS;
    }

    /**
     * {@code start} / {@code finish} (machine.ts tapEvent): another set's id → nothing; from the card,
     * a start within {@link #START_GUARD_MS} of the last log and an end within {@link #SET_GUARD_MS}
     * of the set's start → nothing. {@code wg} (D38): the watch enforced the guards; the binding stays.
     */
    private boolean tapAllowed(Command cmd) {
        if (cmd.id != null && !cursorIs(cmd.id)) return false;
        if (!isTapSource(cmd.source) || cmd.wg) return true;
        if ((READY.equals(cur.phase) || REST.equals(cur.phase)) && cur.lastLogAt != null && cmd.at - cur.lastLogAt < START_GUARD_MS) return false;
        return !(WORKING.equals(cur.phase) && cmd.at - cur.phaseStartedAt < endGuardMs(currentStep(), cmd.source));
    }

    private boolean cursorIs(String setId) {
        Step step = currentStep();
        return step != null && setId.equals(step.setId);
    }

    /** First step after i that is not closed, or -1. */
    private int nextOpen(Snapshot s, int i) {
        return nextOpen(plan, s, i);
    }

    /** First step of {@code plan} after i that is not closed in {@code s}, or -1. */
    static int nextOpen(Plan plan, Snapshot s, int i) {
        for (int j = i + 1; j < plan.steps.size(); j++) if (!s.closed(j)) return j;
        return -1;
    }

    /**
     * Rest between step i and the next open step j. Straight on: steps[i].restAfterSec (the JS
     * walk's value). When steps between them were skipped here, the longest rest in between
     * (e.g. a superset partner skipped: the round's rest); never before a drop set.
     */
    int restBetween(int i, int j) {
        return restBetween(plan, i, j);
    }

    static int restBetween(Plan plan, int i, int j) {
        Step to = plan.steps.get(j);
        if ("drop".equals(to.kind)) return 0;
        int r = 0;
        for (int k = i; k < j; k++) r = Math.max(r, plan.steps.get(k).restAfterSec);
        return Math.max(0, r);
    }

    private boolean start(long at) {
        Step step = currentStep();
        if (step == null || !(READY.equals(cur.phase) || REST.equals(cur.phase))) return false;
        pushUndo(null, step.setId, at);
        startOn(cur, step, at);
        return true;
    }

    /** TAP from READY / REST on {@code s} (start() after its undo entry). */
    private static void startOn(Snapshot s, Step step, long at) {
        if (REST.equals(s.phase)) {
            // TAP from rest starts with goValues (§2.5), so a GO edit survives a start from LAP.
            Values g = goValues(s, step);
            s.pendingReps = g.reps;
            s.pendingWeightKg = g.weightKg;
        }
        s.next = null;
        s.phase = WORKING;
        s.phaseStartedAt = at;
        s.restEndsAt = null;
        s.restSec = null;
        s.logged = null;
        s.exerciseNo = step.exerciseNo;
        s.pausedAt = null;
        s.holdSec = null;
    }

    /**
     * The state after the cursor set is done at {@code at}, on a copy of {@code snap}: TAP when it
     * is not running (READY / REST), then TAP (design §5.3, the watch's {@code nn}). The same code
     * as start() and finish() without their guards and undo entries. Null in DONE, with no
     * cursor, or when {@code plan} or {@code snap} is null.
     */
    static Snapshot afterDone(Plan plan, Snapshot snap, long at) {
        if (plan == null || snap == null || DONE.equals(snap.phase)) return null;
        if (snap.stepIndex < 0 || snap.stepIndex >= plan.steps.size()) return null;
        Step step = plan.steps.get(snap.stepIndex);
        Snapshot s = snap.copy();
        if (READY.equals(s.phase) || REST.equals(s.phase)) startOn(s, step, at);
        if (!WORKING.equals(s.phase)) return null;
        finishLogged(plan, s, step, at, null, s.phaseStartedAt);
        return s;
    }

    /**
     * Logs the working cursor set with the pending values. {@code loggedBy}: the LOG that did it,
     * null for a TAP finish; {@code startedAt}: setStartAt when a LOG started and logged in one
     * step, else the working phase's start. Either way the undo entry names the set and
     * {@code lastLogAt} is set, as machine.ts logNow() does for TAP too: the card's undo pill
     * ({@code undo {id}}) then undoes a finish from the music buttons, the watch or an auto edge,
     * and the 2 s LOG guard covers a bouncy second press after it.
     */
    private boolean finish(long at, Command loggedBy, Long startedAt) {
        Step step = currentStep();
        if (step == null || !WORKING.equals(cur.phase)) return false;
        if (loggedBy == null) pushUndo(step.setId, at);
        return finishLogged(step, at, loggedBy, startedAt != null ? startedAt : cur.phaseStartedAt);
    }

    /** The part of finish() after the undo entry. */
    private boolean finishLogged(Step step, long at, Command loggedBy, long startedAt) {
        finishLogged(plan, cur, step, at, loggedBy != null ? loggedBy.source : null, startedAt);
        return true;
    }

    /**
     * Logs the working cursor set of {@code cur} with the pending values: REST before the next
     * open step, or DONE. {@code source}: the LOG's source, null for a TAP finish. Shared by
     * finish(), the LOG paths and afterDone().
     */
    private static void finishLogged(Plan plan, Snapshot cur, Step step, long at, String source, long startedAt) {
        cur.next = null;
        cur.lastLogAt = at;
        int i = cur.stepIndex;
        cur.done.add(i);
        cur.setsDone++;
        int j = nextOpen(plan, cur, i);
        if (j < 0) {
            toDone(plan, cur, at);
            return;
        }
        Step next = plan.steps.get(j);
        int rest = restBetween(plan, i, j);
        Logged lg = new Logged();
        lg.setId = step.setId;
        lg.exercise = step.exercise;
        lg.setNo = step.setNo;
        lg.setCount = step.setCount;
        lg.exerciseIndex = step.exerciseIndex;
        lg.reps = cur.pendingReps;
        lg.weightKg = cur.pendingWeightKg;
        lg.source = source;
        lg.startedAt = startedAt;
        // A timed step (it has a target in seconds) logs the time held, as logValues() in machine.ts.
        // A hold ended while paused counts up to the pause, never the paused time (§14.2).
        long heldTo = cur.pausedAt != null ? Math.min(at, cur.pausedAt) : at;
        if (step.durationSec != null) lg.durationSec = (int) Math.max(0L, Math.round((heldTo - cur.phaseStartedAt) / 1000.0));
        cur.pausedAt = null;
        cur.holdSec = null;
        cur.phase = REST;
        cur.stepIndex = j;
        cur.phaseStartedAt = at;
        cur.restSec = rest;
        cur.restEndsAt = at + rest * 1000L;
        // pendingReps / pendingWeightKg stay: in rest they are the logged set's values.
        cur.logged = lg;
        cur.exerciseNo = next.exerciseNo;
    }

    private void toDone(long at) {
        toDone(plan, cur, at);
    }

    private static void toDone(Plan plan, Snapshot cur, long at) {
        cur.phase = DONE;
        cur.stepIndex = -1;
        cur.phaseStartedAt = at;
        cur.restEndsAt = null;
        cur.restSec = null;
        cur.logged = null;
        cur.pendingReps = null;
        cur.pendingWeightKg = null;
        cur.next = null;
        cur.exerciseNo = plan.exerciseCount;
        cur.pausedAt = null;
        cur.holdSec = null;
    }

    /**
     * Reverts the newest native transition. The before-cursor comes back whole, so a rest resumes
     * with its old end (§2.6; past: GO · late) and {@code lastLogAt} returns with it. With an id:
     * a no-op unless the newest entry logged that set, and within {@link #UNDO_GUARD_MS} of it.
     * D38: with {@code uk: "start"}, a no-op unless the newest entry started that set and logged
     * nothing (an id-less one is a no-op); {@code wg} skips the guard.
     */
    private boolean undo(Command cmd) {
        UndoEntry top = undo.peekLast();
        if (top == null) return false;
        boolean ofStart = UK_START.equals(cmd.uk);
        if (cmd.id != null) {
            boolean match = ofStart ? cmd.id.equals(top.startedSetId) && top.loggedSetId == null : cmd.id.equals(top.loggedSetId);
            if (!match) return false;
            if (!cmd.wg && cmd.at - top.at < UNDO_GUARD_MS) return false;
        } else if (ofStart) return false;
        undo.pollLast();
        Snapshot before = top.before;
        // Auto pace (machine.ts UNDO): back where it was, PAUSED at the moment the step happened,
        // so the hold or countdown does not run out at once; Resume goes on from there.
        if ((WORKING.equals(before.phase) || REST.equals(before.phase)) && auto(before, stepAt(before.stepIndex))) {
            long when = before.pausedAt != null ? before.pausedAt : (top.at > 0 ? top.at : cmd.at);
            before.pausedAt = Math.min(when, cmd.at);
        }
        long rev = cur.rev;
        long updatedAt = cur.updatedAt;
        cur = before;
        cur.rev = rev;
        cur.updatedAt = updatedAt;
        return true;
    }

    private boolean setReps(double v) {
        if (DONE.equals(cur.phase)) return false;
        int reps = (int) Math.max(0L, Math.round(v));
        if (cur.pendingReps != null && cur.pendingReps == reps) return false;
        cur.pendingReps = reps;
        if (REST.equals(cur.phase) && cur.logged != null) {
            // In rest the pending values are the logged set's: keep the logged ref in step.
            Logged l = cur.logged.copy();
            l.reps = reps;
            cur.logged = l;
        }
        return true;
    }

    private boolean setWeight(double v) {
        if (DONE.equals(cur.phase)) return false;
        if (cur.pendingWeightKg != null && cur.pendingWeightKg == v) return false;
        cur.pendingWeightKg = v;
        if (REST.equals(cur.phase) && cur.logged != null) {
            Logged l = cur.logged.copy();
            l.weightKg = v;
            cur.logged = l;
        }
        return true;
    }

    private boolean adjustRest(double deltaSec, long at) {
        if (!REST.equals(cur.phase) || deltaSec == 0) return false;
        long base = Math.max(cur.restEndsAt != null ? cur.restEndsAt : at, at);
        cur.restEndsAt = Math.max(at, base + Math.round(deltaSec * 1000));
        cur.restSec = (int) Math.max(0L, Math.round((cur.restSec != null ? cur.restSec : 0) + deltaSec));
        return true;
    }

    private boolean endRest(long at) {
        if (!REST.equals(cur.phase) || (cur.restEndsAt != null ? cur.restEndsAt : 0L) <= at) return false;
        cur.restEndsAt = at;
        return true;
    }

    private boolean skip(boolean wholeExercise, long at) {
        Step step = currentStep();
        if (step == null || DONE.equals(cur.phase)) return false;
        pushUndo(at);
        cur.next = null; // skip in rest spreads the old cursor in JS: next must go explicitly (§2.5)
        int i = cur.stepIndex;
        int closed = 0;
        if (wholeExercise) {
            for (int k = 0; k < plan.steps.size(); k++) {
                if (!cur.closed(k) && plan.steps.get(k).exerciseIndex == step.exerciseIndex) {
                    cur.skipped.add(k);
                    closed++;
                }
            }
        } else {
            cur.skipped.add(i);
            closed = 1;
        }
        cur.setsTotal = Math.max(cur.setsDone, cur.setsTotal - closed);
        int j = nextOpen(cur, i);
        if (j < 0) {
            toDone(at);
            return true;
        }
        Step next = plan.steps.get(j);
        cur.stepIndex = j;
        cur.exerciseNo = next.exerciseNo;
        cur.pausedAt = null;
        cur.holdSec = null;
        if (!REST.equals(cur.phase)) {
            cur.phase = READY;
            cur.phaseStartedAt = at;
            cur.pendingReps = next.reps;
            cur.pendingWeightKg = next.weightKg;
            cur.restEndsAt = null;
            cur.restSec = null;
            cur.logged = null;
        }
        return true;
    }

    /**
     * LOG (§2.5), the first matching row wins: done → nothing; another set's id → nothing (a stale
     * surface); within {@link #LOG_GUARD_MS} of the last LOG → nothing; working → TAP's finish
     * ({@code r} overrides); a timed set in ready / rest → TAP's start; a reps set in ready / rest
     * → start and log in one step with goValues and setStartAt. One undo entry.
     */
    private boolean logSet(Command cmd) {
        Step step = currentStep();
        if (step == null || DONE.equals(cur.phase)) return false;
        if (cmd.id != null && !cmd.id.equals(step.setId)) return false;
        if (!cmd.wg && cur.lastLogAt != null && cmd.at - cur.lastLogAt < LOG_GUARD_MS) return false;
        Integer r = cmd.r != null ? (Integer) (int) Math.max(0L, Math.round(cmd.r)) : null;
        if (WORKING.equals(cur.phase)) {
            // Row 3b (V3-CONTRACTS §11.1): no set or hold is shorter than the guard, so a bouncy
            // second press on the same place (the hold's start, then its end) does nothing. The
            // card puts "done" where "start" was, so its guard is longer (3.0.1, SET_GUARD_MS; not
            // in auto pace).
            if (!cmd.wg && cmd.at - cur.phaseStartedAt < endGuardMs(step, cmd.source)) return false;
            pushUndo(step.setId, cmd.at);
            if (r != null && !step.timed()) cur.pendingReps = r;
            return finishLogged(step, cmd.at, cmd, cur.phaseStartedAt);
        }
        if (step.timed()) return start(cmd.at);
        long startedAt = setStartAt(cur, cmd.at);
        Values g = goValues(cur, step);
        pushUndo(step.setId, cmd.at);
        cur.pendingReps = r != null ? r : g.reps;
        cur.pendingWeightKg = g.weightKg;
        cur.phase = WORKING;
        cur.phaseStartedAt = startedAt;
        cur.restEndsAt = null;
        cur.restSec = null;
        cur.logged = null;
        cur.exerciseNo = step.exerciseNo;
        return finishLogged(step, cmd.at, cmd, startedAt);
    }

    /** SET_NEXT (§2.5): an edit, no undo entry. Ready / working: the pending values; rest: cursor.next. */
    private boolean setNext(Command cmd) {
        Step step = currentStep();
        if (step == null || DONE.equals(cur.phase)) return false;
        if (cmd.id != null && !cmd.id.equals(step.setId)) return false;
        if (cmd.r == null && !cmd.hasW) return false;
        Integer r = cmd.r != null ? (Integer) (int) Math.max(0L, Math.round(cmd.r)) : null;
        // Kept as sent: for a bodyweight exercise a negative load is assistance (V3-CONTRACTS §11.1).
        Double w = cmd.hasW ? cmd.w : null;
        if (REST.equals(cur.phase)) {
            Next n = cur.next != null ? cur.next.copy() : new Next();
            boolean changed = false;
            if (cmd.r != null && (!n.hasReps || !same(n.reps, r))) {
                n.hasReps = true;
                n.reps = r;
                changed = true;
            }
            if (cmd.hasW && (!n.hasWeight || !same(n.weightKg, w))) {
                n.hasWeight = true;
                n.weightKg = w;
                changed = true;
            }
            if (changed) cur.next = n;
            return changed;
        }
        boolean changed = false;
        if (cmd.r != null && !same(cur.pendingReps, r)) {
            cur.pendingReps = r;
            changed = true;
        }
        if (cmd.hasW && !same(cur.pendingWeightKg, w)) {
            cur.pendingWeightKg = w;
            changed = true;
        }
        return changed;
    }

    /** goValues (§2.5): ready / working → the pending values; rest → the step's targets, then cursor.next. */
    static Values goValues(Snapshot s, Step step) {
        if (s == null) return new Values(null, null);
        if (!REST.equals(s.phase)) return new Values(s.pendingReps, s.pendingWeightKg);
        Integer reps = step != null ? step.reps : null;
        Double kg = step != null ? step.weightKg : null;
        if (s.next != null) {
            if (s.next.hasReps) reps = s.next.reps;
            if (s.next.hasWeight) kg = s.next.weightKg;
        }
        return new Values(reps, kg);
    }

    /**
     * setStartAt (§2.7, machine.ts {@code setStartAt}): working → the working phase's start; a
     * rest cut short → max(rest start, at − 45 s); GO (ready, or a rest whose end has passed or
     * that has no end) → max(goAt, at − 90 s). Never after {@code at}.
     */
    static long setStartAt(Snapshot s, long at) {
        if (s == null) return at;
        if (WORKING.equals(s.phase)) return Math.min(at, s.phaseStartedAt);
        if (DONE.equals(s.phase)) return at;
        boolean rest = REST.equals(s.phase);
        if (rest && s.restEndsAt != null && at < s.restEndsAt) return Math.min(at, Math.max(s.phaseStartedAt, at - EARLY_SET_EST_MS));
        long goAt = rest && s.restEndsAt != null ? s.restEndsAt : s.phaseStartedAt;
        return Math.min(at, Math.max(goAt, at - SET_WINDOW_MAX_MS));
    }

    // ---- stretch auto pace (V3-CONTRACTS §14.2) -------------------------------------------------

    /** The step runs at auto pace: its own pace, else (no pace on the step) the snapshot's. A hold needs a target. */
    static boolean auto(Snapshot s, Step step) {
        if (step == null || step.durationSec == null) return false;
        if (step.pace != null) return "auto".equals(step.pace);
        return s != null && "auto".equals(s.pace);
    }

    /** The cursor step runs at auto pace. */
    boolean autoNow() {
        return cur != null && auto(cur, currentStep());
    }

    /** The current hold's target in seconds: {@code holdSec} (with any +10 s), else the step's planned hold. */
    static Integer holdTarget(Snapshot s, Step step) {
        if (s != null && s.holdSec != null) return s.holdSec;
        return step != null ? step.durationSec : null;
    }

    /**
     * When the auto edge {@code c} of set {@code setId} is due, or null when it would not apply:
     * the cursor is on that set, at auto pace, not paused, and in the phase the edge leaves
     * (autoEnd: working, at phaseStartedAt + target; autoStart: rest, at restEndsAt).
     */
    Long autoDue(String c, String setId) {
        if (cur == null || setId == null || cur.pausedAt != null || !cursorIs(setId) || !autoNow()) return null;
        if (C_AUTO_END.equals(c) && WORKING.equals(cur.phase)) {
            Integer target = holdTarget(cur, currentStep());
            return target != null ? cur.phaseStartedAt + target * 1000L : null;
        }
        if (C_AUTO_START.equals(c) && REST.equals(cur.phase)) return cur.restEndsAt != null ? cur.restEndsAt : cur.phaseStartedAt;
        return null;
    }

    /** PAUSE: a hold or a countdown at auto pace freezes. An edit: no undo entry. */
    private boolean pause(long at) {
        if (cur.pausedAt != null || !autoNow() || !(WORKING.equals(cur.phase) || REST.equals(cur.phase))) return false;
        cur.pausedAt = at;
        return true;
    }

    /** RESUME: the phase's start and the countdown's end move by the time paused. */
    private boolean resume(long at) {
        if (cur.pausedAt == null) return false;
        long shift = Math.max(0L, at - cur.pausedAt);
        cur.phaseStartedAt += shift;
        if (cur.restEndsAt != null) cur.restEndsAt += shift;
        cur.pausedAt = null;
        return true;
    }

    /**
     * SET_HOLD (absolute, X16): only while the cursor is on {@code setId}. In a hold it sets the
     * target; in a countdown it sets the countdown's length from its start. Equal value: no-op.
     * {@code ph} (the watch's phase key): only in that phase, so a +10 s pressed in the countdown
     * cannot land on the hold the phone auto-started meanwhile (V3-CONTRACTS §14.2).
     */
    private boolean setHold(String setId, double v, String ph) {
        if (!cursorIs(setId) || !autoNow()) return false;
        if (PH_HOLD.equals(ph) && !WORKING.equals(cur.phase)) return false;
        if (PH_COUNTDOWN.equals(ph) && !REST.equals(cur.phase)) return false;
        int sec = (int) Math.max(1L, Math.min(HOLD_MAX_SEC, Math.round(v)));
        if (WORKING.equals(cur.phase)) {
            Integer was = holdTarget(cur, currentStep());
            if (was != null && was == sec) return false;
            cur.holdSec = sec;
            return true;
        }
        if (REST.equals(cur.phase)) {
            long ends = cur.phaseStartedAt + sec * 1000L;
            if (cur.restSec != null && cur.restSec == sec && cur.restEndsAt != null && cur.restEndsAt == ends) return false;
            cur.restSec = sec;
            cur.restEndsAt = ends;
            return true;
        }
        return false;
    }

    private boolean end(long at) {
        if (DONE.equals(cur.phase) && cur.ended) return false;
        toDone(at);
        cur.ended = true;
        undo.clear();
        return true;
    }

    // =========================================================================================
    // Small helpers for the renderers
    // =========================================================================================

    /** Whole seconds of rest left at {@code now} (0 in overtime / not resting). */
    static int restRemainingSec(Snapshot s, long now) {
        if (s == null || !REST.equals(s.phase) || s.restEndsAt == null) return 0;
        return (int) Math.max(0L, (long) Math.ceil((s.restEndsAt - now) / 1000.0));
    }

    /**
     * A rest whose countdown is still running at {@code now}: not paused (a paused stretch countdown
     * arms no end-of-rest alarm; RESUME re-renders and arms the shifted end).
     */
    static boolean restRunning(Snapshot s, long now) {
        return s != null && REST.equals(s.phase) && s.pausedAt == null && s.restEndsAt != null && s.restEndsAt > now;
    }

    static boolean same(Object a, Object b) {
        return Objects.equals(a, b);
    }
}
