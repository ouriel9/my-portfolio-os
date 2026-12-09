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
 *   <li>{@code undo}: reverts the last transition made here (start / finish / skip).</li>
 *   <li>{@code end}: done (the JS controller finishes the workout when it drains it).</li>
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

    static final String SRC_NOTIFICATION = "notification";
    static final String SRC_MEDIA = "media";
    static final String SRC_WATCH = "watch";

    /** Same cap as the JS reducer (UNDO_LIMIT). */
    static final int UNDO_LIMIT = 30;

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

    /** LocalizedText. */
    static final class Text {
        final String he;
        final String en;

        Text(String he, String en) {
            this.he = he != null ? he : "";
            this.en = en != null ? en : "";
        }

        String get(String locale) {
            return "he".equals(locale) ? he : en;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Text && ((Text) o).he.equals(he) && ((Text) o).en.equals(en);
        }

        @Override
        public int hashCode() {
            return he.hashCode() * 31 + en.hashCode();
        }
    }

    static final Text EMPTY = new Text("", "");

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

        boolean isWarmup() {
            return "warmup".equals(kind);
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
        String locale = "en";
        String watchLanguage = "en";
        List<Step> steps = new ArrayList<>();
        int setsTotal;
        int exerciseCount;
        boolean mediaControl;
        boolean garmin = true;
        /** Null when JS does not send it. */
        List<ExerciseSets> exerciseSets;
    }

    /** SessionSnapshot.logged. */
    static final class Logged {
        String setId = "";
        Text exercise = EMPTY;
        int setNo;
        int setCount;
        /** A timed set: the seconds it was held (watch {@code k:'time'} / {@code d}); null for a reps set or unknown. */
        Integer durationSec;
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

        Command(String c, Double v, long at, long seq, String source) {
            this.c = c;
            this.v = v;
            this.at = at;
            this.seq = seq;
            this.source = source;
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
    private final Deque<Snapshot> undo = new ArrayDeque<>();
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
        if (!active() || !isCommand(c)) return null;
        long seq = Math.max(lastSeq, js.nativeSeq) + 1;
        lastSeq = seq;
        Command cmd = new Command(c, v, at, seq, isSource(source) ? source : SRC_NOTIFICATION);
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
                changed = start(cmd.at);
                break;
            case C_FINISH:
                changed = finish(cmd.at);
                break;
            case C_UNDO:
                changed = undo();
                break;
            case C_REPS:
                changed = cmd.v != null && setReps(cmd.v);
                break;
            case C_WEIGHT:
                changed = cmd.v != null && setWeight(cmd.v);
                break;
            case C_ADJUST_REST:
                changed = cmd.v != null && adjustRest(cmd.v, cmd.at);
                break;
            case C_END_REST:
                changed = endRest(cmd.at);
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
            default:
                changed = false;
        }
        if (changed) {
            cur.rev++;
            cur.updatedAt = Math.max(cur.updatedAt, cmd.at);
        }
        return changed;
    }

    private void pushUndo() {
        undo.addLast(cur.copy());
        while (undo.size() > UNDO_LIMIT) undo.removeFirst();
    }

    /** First step after i that is not closed, or -1. */
    private int nextOpen(Snapshot s, int i) {
        for (int j = i + 1; j < plan.steps.size(); j++) if (!s.closed(j)) return j;
        return -1;
    }

    /**
     * Rest between step i and the next open step j. Straight on: steps[i].restAfterSec (the JS
     * walk's value). When steps between them were skipped here, the longest rest in between
     * (e.g. a superset partner skipped: the round's rest); never before a drop set.
     */
    int restBetween(int i, int j) {
        Step to = plan.steps.get(j);
        if ("drop".equals(to.kind)) return 0;
        int r = 0;
        for (int k = i; k < j; k++) r = Math.max(r, plan.steps.get(k).restAfterSec);
        return Math.max(0, r);
    }

    private boolean start(long at) {
        Step step = currentStep();
        if (step == null || !(READY.equals(cur.phase) || REST.equals(cur.phase))) return false;
        pushUndo();
        if (REST.equals(cur.phase)) {
            cur.pendingReps = step.reps;
            cur.pendingWeightKg = step.weightKg;
        }
        cur.phase = WORKING;
        cur.phaseStartedAt = at;
        cur.restEndsAt = null;
        cur.restSec = null;
        cur.logged = null;
        cur.exerciseNo = step.exerciseNo;
        return true;
    }

    private boolean finish(long at) {
        Step step = currentStep();
        if (step == null || !WORKING.equals(cur.phase)) return false;
        pushUndo();
        int i = cur.stepIndex;
        cur.done.add(i);
        cur.setsDone++;
        int j = nextOpen(cur, i);
        if (j < 0) {
            toDone(at);
            return true;
        }
        Step next = plan.steps.get(j);
        int rest = restBetween(i, j);
        Logged lg = new Logged();
        lg.setId = step.setId;
        lg.exercise = step.exercise;
        lg.setNo = step.setNo;
        lg.setCount = step.setCount;
        // A timed step (it has a target in seconds) logs the time held, as logValues() in machine.ts.
        if (step.durationSec != null) lg.durationSec = (int) Math.max(0L, Math.round((at - cur.phaseStartedAt) / 1000.0));
        cur.phase = REST;
        cur.stepIndex = j;
        cur.phaseStartedAt = at;
        cur.restSec = rest;
        cur.restEndsAt = at + rest * 1000L;
        // pendingReps / pendingWeightKg stay: in rest they are the logged set's values.
        cur.logged = lg;
        cur.exerciseNo = next.exerciseNo;
        return true;
    }

    private void toDone(long at) {
        cur.phase = DONE;
        cur.stepIndex = -1;
        cur.phaseStartedAt = at;
        cur.restEndsAt = null;
        cur.restSec = null;
        cur.logged = null;
        cur.pendingReps = null;
        cur.pendingWeightKg = null;
        cur.exerciseNo = plan.exerciseCount;
    }

    private boolean undo() {
        Snapshot before = undo.pollLast();
        if (before == null) return false;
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
        return true;
    }

    private boolean setWeight(double v) {
        if (DONE.equals(cur.phase)) return false;
        if (cur.pendingWeightKg != null && cur.pendingWeightKg == v) return false;
        cur.pendingWeightKg = v;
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
        pushUndo();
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

    /** A rest whose countdown is still running at {@code now}. */
    static boolean restRunning(Snapshot s, long now) {
        return s != null && REST.equals(s.phase) && s.restEndsAt != null && s.restEndsAt > now;
    }

    static boolean same(Object a, Object b) {
        return Objects.equals(a, b);
    }
}
