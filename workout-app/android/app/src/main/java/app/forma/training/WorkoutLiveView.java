package app.forma.training;

/**
 * The display state of the live workout (docs/V3-WORKOUT-UX.md §2.2–2.3), the Java mirror of
 * {@code liveView()} in src/features/focus/liveView.ts. Plain Java, no Android types: unit-tested
 * on the JVM (WorkoutLiveViewTest, which also reads the shared fixture
 * src/features/focus/__fixtures__/liveView.json when it exists).
 *
 * <p>Every surface renders from one of these: the card (CLASSIC and LIVE), the rest-end alert and
 * the music buttons. The machine phase stays as it is (rest with its end in the past is still
 * phase {@code rest}); only the display state says GO.
 */
final class WorkoutLiveView {

    static final String GO = "go";
    static final String REST = "rest";
    static final String WORKING = "working";
    static final String DONE = "done";

    /** REST · last 10 (app and watch only; the card does not change). */
    static final long LAST10_MS = 10_000L;
    /** GO · late from this long after the rest end. */
    static final long LATE_MS = 1_000L;

    final String state;
    /** The cursor set's id: the NEXT set in REST and GO, the set being done in WORKING; null in DONE. */
    final String setId;
    /** The logged set's id (snapshot.logged), null when none. */
    final String loggedSetId;
    final boolean last10;
    final boolean late;
    final boolean intro;
    final boolean nextExercise;
    final boolean started;
    final boolean lastSet;
    final boolean superset;
    final boolean drop;
    final boolean paused;
    final boolean pr;
    final boolean undoWindow;
    final boolean justLogged;
    /** Native: the cursor step runs at stretch auto pace (WorkoutMirror#auto, V3-CONTRACTS §14). */
    final boolean auto;

    final WorkoutMirror.Plan plan;
    /** The derived snapshot (do not mutate). */
    final WorkoutMirror.Snapshot snap;
    /** The cursor step; null in DONE. */
    final WorkoutMirror.Step step;
    /** snapshot.logged (REST, and GO after a rest); null when none. */
    final WorkoutMirror.Logged logged;
    /** What a LOG would log now (goValues); null in WORKING and DONE. */
    final WorkoutMirror.Values go;
    /** When GO began: the rest's end, or the start of ready / the started set (REST: the rest's end). */
    final Long goAt;
    final Long restLeftMs;
    final Long lateMs;
    /**
     * Native only: the set the card's undo names. Set when {@link #undoWindow} holds AND the
     * newest native undo entry is that LOG (WorkoutMirror#topUndoIsLog); otherwise null, and the
     * card offers no undo (an undo there would undo something else).
     */
    final String undoSetId;
    /** Native only: the undo stack has an entry (DONE's "undo last set"). */
    final boolean canUndo;
    final long now;

    private WorkoutLiveView(Builder b) {
        state = b.state;
        setId = b.setId;
        loggedSetId = b.loggedSetId;
        last10 = b.last10;
        late = b.late;
        intro = b.intro;
        nextExercise = b.nextExercise;
        started = b.started;
        lastSet = b.lastSet;
        superset = b.superset;
        drop = b.drop;
        paused = b.paused;
        pr = b.pr;
        undoWindow = b.undoWindow;
        justLogged = b.justLogged;
        auto = b.auto;
        plan = b.plan;
        snap = b.snap;
        step = b.step;
        logged = b.logged;
        go = b.go;
        goAt = b.goAt;
        restLeftMs = b.restLeftMs;
        lateMs = b.lateMs;
        undoSetId = b.undoSetId;
        canUndo = b.canUndo;
        now = b.now;
    }

    private static final class Builder {
        String state = DONE;
        String setId, loggedSetId;
        boolean last10, late, intro, nextExercise, started, lastSet, superset, drop, paused, pr, undoWindow, justLogged, auto;
        WorkoutMirror.Plan plan;
        WorkoutMirror.Snapshot snap;
        WorkoutMirror.Step step;
        WorkoutMirror.Logged logged;
        WorkoutMirror.Values go;
        Long goAt, restLeftMs, lateMs;
        String undoSetId;
        boolean canUndo;
        long now;
    }

    /** The view of a mirror's derived state at {@code now}. */
    static WorkoutLiveView of(WorkoutMirror m, long now) {
        return of(m.plan(), m.state(), now, m.topUndoIsLog(), m.undoSetId(), m.canUndo());
    }

    /** The JS selector alone (the shared fixture): no native undo stack. */
    static WorkoutLiveView of(WorkoutMirror.Plan plan, WorkoutMirror.Snapshot s, long now) {
        return of(plan, s, now, s != null && s.logged != null && s.lastLogAt != null, s != null && s.logged != null ? s.logged.setId : null, false);
    }

    /**
     * {@code liveView(plan, snapshot, now)} (src/features/focus/liveView.ts, V3-CONTRACTS §11.3).
     *
     * @param topUndoIsLog the newest undo entry is a LOG (WorkoutMirror#topUndoIsLog)
     * @param undoSetId    the set that entry logged
     * @param canUndo      any undo entry exists
     */
    static WorkoutLiveView of(WorkoutMirror.Plan plan, WorkoutMirror.Snapshot s, long now, boolean topUndoIsLog, String undoSetId, boolean canUndo) {
        Builder b = new Builder();
        b.plan = plan;
        b.snap = s;
        b.now = now;
        b.canUndo = canUndo;
        WorkoutMirror.Step step = s == null || plan == null || WorkoutMirror.DONE.equals(s.phase) || s.stepIndex < 0 || s.stepIndex >= plan.steps.size()
            ? null
            : plan.steps.get(s.stepIndex);
        if (step == null) return new WorkoutLiveView(b);
        WorkoutMirror.Logged logged = s.logged;
        Long since = s.lastLogAt != null ? now - s.lastLogAt : null;
        b.step = step;
        b.logged = logged;
        b.setId = step.setId;
        b.loggedSetId = logged != null ? logged.setId : null;
        b.lastSet = !step.isWarmup() && step.setNo == step.setCount;
        b.pr = logged != null && logged.pr;
        b.undoWindow = logged != null && since != null && since >= 0 && since < WorkoutMirror.UNDO_WINDOW_MS;
        b.justLogged = since != null && since >= 0 && since < WorkoutMirror.LOG_GUARD_MS;
        b.undoSetId = b.undoWindow && topUndoIsLog ? undoSetId : null;
        b.auto = WorkoutMirror.auto(s, step);

        if (WorkoutMirror.WORKING.equals(s.phase)) {
            if (step.timed() || "auto".equals(s.pace)) {
                b.state = WORKING;
                b.paused = s.pausedAt != null;
                return new WorkoutLiveView(b);
            }
            b.state = GO;
            b.started = true;
            b.intro = isIntro(plan, s, step);
            b.go = WorkoutMirror.goValues(s, step);
            b.goAt = s.phaseStartedAt;
            return new WorkoutLiveView(b);
        }
        b.go = WorkoutMirror.goValues(s, step);
        if (!WorkoutMirror.REST.equals(s.phase)) {
            b.state = GO;
            b.intro = isIntro(plan, s, step);
            b.goAt = s.phaseStartedAt;
            return new WorkoutLiveView(b);
        }
        // A 0 s transition (superset, drop set), or a rest with no end: GO at once, never late.
        Long ends = s.restEndsAt;
        if (zeroRest(s)) {
            boolean zero = logged != null;
            b.state = GO;
            b.intro = isIntro(plan, s, step);
            b.goAt = ends != null ? ends : s.phaseStartedAt;
            b.superset = zero && !"drop".equals(step.kind) && !Boolean.FALSE.equals(step.superset);
            b.drop = zero && "drop".equals(step.kind);
            return new WorkoutLiveView(b);
        }
        // Auto pace: a paused countdown stays REST with its time left frozen (V3-CONTRACTS §14.4).
        boolean pausedRest = b.auto && s.pausedAt != null;
        if (now < ends || pausedRest) {
            long left = Math.max(0L, ends - (pausedRest ? Math.min(now, s.pausedAt) : now));
            b.paused = pausedRest;
            b.state = REST;
            b.goAt = ends;
            b.restLeftMs = left;
            b.last10 = left <= LAST10_MS;
            b.nextExercise = logged != null && logged.exerciseIndex >= 0 && logged.exerciseIndex != step.exerciseIndex;
            return new WorkoutLiveView(b);
        }
        long late = now - ends;
        b.state = GO;
        b.intro = isIntro(plan, s, step);
        b.goAt = ends;
        b.lateMs = late;
        b.late = late >= LATE_MS;
        return new WorkoutLiveView(b);
    }

    /** A rest that is GO at once: no rest length, ≤ 0 s, or no end time. */
    static boolean zeroRest(WorkoutMirror.Snapshot s) {
        return s.restSec == null || s.restSec <= 0 || s.restEndsAt == null;
    }

    /**
     * GO · intro: no set of the cursor's exercise logged in this session. The per-exercise count
     * from JS decides ({@code exerciseSets[step.exerciseIndex].done == 0}); without it the set's
     * position and the logged set do. Native only: a set of that exercise logged here since the
     * snapshot (which the JS count cannot know yet) also ends the intro.
     */
    private static boolean isIntro(WorkoutMirror.Plan plan, WorkoutMirror.Snapshot s, WorkoutMirror.Step step) {
        for (Integer k : s.done) {
            if (k >= 0 && k < plan.steps.size() && plan.steps.get(k).exerciseIndex == step.exerciseIndex) return false;
        }
        if (plan.exerciseSets != null && step.exerciseIndex >= 0 && step.exerciseIndex < plan.exerciseSets.size()) {
            return plan.exerciseSets.get(step.exerciseIndex).done == 0;
        }
        return step.setIndex == 0 && (s.logged == null || s.logged.exerciseIndex != step.exerciseIndex);
    }

    /** The logged set belongs to the step's exercise (by index; by name when JS sent no index). */
    static boolean sameExercise(WorkoutMirror.Logged l, WorkoutMirror.Step step) {
        if (l.exerciseIndex >= 0) return l.exerciseIndex == step.exerciseIndex;
        return l.exercise.equals(step.exercise);
    }

    boolean done() {
        return DONE.equals(state);
    }

    boolean rest() {
        return REST.equals(state);
    }

    boolean goState() {
        return GO.equals(state);
    }

    boolean working() {
        return WORKING.equals(state);
    }

    /** The machine phase is rest (REST, and GO after a rest): +30 s works. */
    boolean restPhase() {
        return snap != null && step != null && WorkoutMirror.REST.equals(snap.phase);
    }

    /** GO reached from a rest that had a countdown (the "since the rest ended" line). */
    boolean afterRest() {
        return goState() && restPhase() && !zeroRest(snap);
    }

    /** The next set is a timed hold (its LOG starts the hold). */
    boolean timedNext() {
        return step != null && step.timed() && !working();
    }

    /** Changes whenever the phase or the cursor set changes (the dismissal key, §4.13). */
    String phaseKey() {
        if (plan == null || snap == null) return "";
        return plan.sessionId + "|" + snap.phase + "|" + (step != null ? step.setId : "") + "|" + snap.phaseStartedAt;
    }

    /** The display-state key: the card style never flips inside one; LIVE re-posts are keyed on it. */
    String displayKey() {
        return phaseKey() + "|" + state + "|" + undoWindow + "|" + paused;
    }
}
