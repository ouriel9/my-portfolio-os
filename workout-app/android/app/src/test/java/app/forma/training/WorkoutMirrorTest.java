package app.forma.training;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.Test;

/**
 * The native mirror walks the same scenarios as src/features/focus/machine.test.ts (main loop,
 * rest into the next exercise, done, rest-time corrections, undo, skips, supersets, drop sets,
 * rest controls, end) plus the queue contract of docs/V2-CONTRACTS.md §6 (seq, drain, ack,
 * replay on top of a newer JS snapshot, older snapshots ignored).
 */
public class WorkoutMirrorTest {

    static final long T0 = 5_000_000L;

    // ---- fixtures ------------------------------------------------------------------------------

    static WorkoutMirror.Step step(String id, int ex, int setIndex, String name, int setNo, int setCount, String kind,
                                   Double kg, Integer reps, int restAfter) {
        WorkoutMirror.Step s = new WorkoutMirror.Step();
        s.setId = id;
        s.exerciseIndex = ex;
        s.setIndex = setIndex;
        s.exerciseId = name.toLowerCase();
        s.exercise = new WorkoutMirror.Text("ה" + name, name);
        s.exerciseNo = ex + 1;
        s.setNo = setNo;
        s.setCount = setCount;
        s.kind = kind;
        s.weightKg = kg;
        s.weightLabel = kg == null ? WorkoutMirror.EMPTY : new WorkoutMirror.Text(fmt(kg) + " ק״ג", fmt(kg) + " kg");
        s.reps = reps;
        s.restAfterSec = restAfter;
        return s;
    }

    static String fmt(double kg) {
        return kg == Math.rint(kg) ? String.valueOf((long) kg) : String.valueOf(kg);
    }

    static WorkoutMirror.Plan plan(int exerciseCount, WorkoutMirror.Step... steps) {
        WorkoutMirror.Plan p = new WorkoutMirror.Plan();
        p.sessionId = "s";
        p.title = "A";
        p.startedAt = T0 - 600_000L;
        p.locale = "he";
        p.watchLanguage = "en";
        p.steps = new ArrayList<>(Arrays.asList(steps));
        for (WorkoutMirror.Step s : steps) s.exerciseCount = exerciseCount;
        p.exerciseCount = exerciseCount;
        p.setsTotal = steps.length;
        return p;
    }

    /** Bench (warm-up + 2 sets, 120 s) then curl (1 set): the sessionPlan.test.ts walk. */
    static WorkoutMirror.Plan benchCurl() {
        return plan(
            2,
            step("w1", 0, 0, "Bench", 1, 1, "warmup", 40.0, 8, 120),
            step("b1", 0, 1, "Bench", 1, 2, "normal", 80.0, 8, 120),
            step("b2", 0, 2, "Bench", 2, 2, "normal", 80.0, 8, 120),
            step("c1", 1, 0, "Curl", 1, 1, "normal", 12.5, 10, 0)
        );
    }

    static WorkoutMirror.Snapshot ready(WorkoutMirror.Plan p, long rev, long nativeSeq, long at) {
        WorkoutMirror.Snapshot s = new WorkoutMirror.Snapshot();
        s.rev = rev;
        s.nativeSeq = nativeSeq;
        s.phase = WorkoutMirror.READY;
        s.stepIndex = 0;
        s.phaseStartedAt = at;
        s.pendingReps = p.steps.get(0).reps;
        s.pendingWeightKg = p.steps.get(0).weightKg;
        s.setsDone = 0;
        s.setsTotal = p.setsTotal;
        s.exerciseNo = p.steps.get(0).exerciseNo;
        s.updatedAt = at;
        return s;
    }

    static WorkoutMirror started(WorkoutMirror.Plan p) {
        WorkoutMirror m = new WorkoutMirror();
        assertTrue(m.start(p, ready(p, 0, 0, T0)));
        return m;
    }

    static WorkoutMirror.Command press(WorkoutMirror m, String c, long at) {
        return m.press(c, null, at, WorkoutMirror.SRC_NOTIFICATION);
    }

    static WorkoutMirror.Command press(WorkoutMirror m, String c, double v, long at) {
        return m.press(c, v, at, WorkoutMirror.SRC_WATCH);
    }

    // ---- the main loop -------------------------------------------------------------------------

    @Test
    public void readyWorkingRestWorking_logsEachSetWithItsValues() {
        WorkoutMirror m = started(benchCurl());
        press(m, WorkoutMirror.C_START, T0 + 1_000);
        WorkoutMirror.Snapshot s = m.state();
        assertEquals(WorkoutMirror.WORKING, s.phase);
        assertEquals(T0 + 1_000, s.phaseStartedAt);
        assertEquals(Integer.valueOf(8), s.pendingReps);
        assertEquals(40.0, s.pendingWeightKg, 0);

        press(m, WorkoutMirror.C_FINISH, T0 + 31_000);
        s = m.state();
        assertEquals(WorkoutMirror.REST, s.phase);
        assertEquals(1, s.stepIndex); // the cursor points at the UPCOMING set
        assertEquals(Long.valueOf(T0 + 31_000 + 120_000), s.restEndsAt);
        assertEquals(Integer.valueOf(120), s.restSec);
        assertEquals("w1", s.logged.setId);
        assertEquals(1, s.logged.setNo);
        assertEquals(1, s.setsDone);
        assertEquals(Integer.valueOf(8), s.pendingReps); // the logged set's values
        assertEquals(40.0, s.pendingWeightKg, 0);

        press(m, WorkoutMirror.C_START, T0 + 160_000);
        s = m.state();
        assertEquals(WorkoutMirror.WORKING, s.phase);
        assertEquals("b1", m.currentStep().setId);
        assertEquals(80.0, s.pendingWeightKg, 0); // prefilled from the step's target
        assertNull(s.restEndsAt);
        assertNull(s.logged);
    }

    @Test
    public void afterTheLastSetOfAnExercise_theRestLeadsIntoTheNextExercise() {
        WorkoutMirror m = started(benchCurl());
        long t = T0;
        for (int k = 0; k < 3; k++) {
            press(m, WorkoutMirror.C_START, t += 2_000); // the card: START_GUARD_MS after the log
            press(m, WorkoutMirror.C_FINISH, t += 30_000);
        }
        WorkoutMirror.Snapshot s = m.state();
        assertEquals(WorkoutMirror.REST, s.phase);
        assertEquals("c1", m.currentStep().setId);
        assertEquals(2, s.exerciseNo);
        assertEquals("b2", s.logged.setId);
        assertEquals(3, s.setsDone);
        press(m, WorkoutMirror.C_START, t + 2_000);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        assertEquals(12.5, m.state().pendingWeightKg, 0);
    }

    @Test
    public void theLastSetEndsInDone_andStartThenDoesNothing() {
        WorkoutMirror m = started(benchCurl());
        long t = T0;
        for (int k = 0; k < 4; k++) {
            press(m, WorkoutMirror.C_START, t += 2_000); // the card: START_GUARD_MS after the log
            press(m, WorkoutMirror.C_FINISH, t += 30_000);
        }
        WorkoutMirror.Snapshot s = m.state();
        assertEquals(WorkoutMirror.DONE, s.phase);
        assertEquals(-1, s.stepIndex);
        assertEquals(4, s.setsDone);
        assertEquals(2, s.exerciseNo);
        assertNull(s.restEndsAt);
        assertFalse(s.ended);
        long rev = s.rev;
        press(m, WorkoutMirror.C_START, t + 1_000);
        assertEquals(rev, m.state().rev);
        assertEquals(WorkoutMirror.DONE, m.state().phase);
    }

    @Test
    public void startAndFinishAreGuardedByPhase_doublePressesAreHarmless() {
        WorkoutMirror m = started(benchCurl());
        press(m, WorkoutMirror.C_FINISH, T0 + 500); // ready: finish does nothing
        assertEquals(WorkoutMirror.READY, m.state().phase);
        press(m, WorkoutMirror.C_START, T0 + 1_000);
        press(m, WorkoutMirror.C_START, T0 + 1_200); // working: a second start does nothing
        assertEquals(T0 + 1_000, m.state().phaseStartedAt);
        press(m, WorkoutMirror.C_FINISH, T0 + 30_000);
        press(m, WorkoutMirror.C_FINISH, T0 + 30_300); // rest: a second finish does nothing
        assertEquals(1, m.state().setsDone);
        assertEquals(5, m.log().size()); // every press is still queued for JS
    }

    @Test
    public void repsAndWeight_editTheLoggedSetInRestAndThePendingSetOtherwise() {
        WorkoutMirror m = started(benchCurl());
        press(m, WorkoutMirror.C_REPS, 10, T0 + 100);
        assertEquals(Integer.valueOf(10), m.state().pendingReps);
        press(m, WorkoutMirror.C_START, T0 + 1_000);
        assertEquals(Integer.valueOf(10), m.state().pendingReps); // from ready the pending values stay
        press(m, WorkoutMirror.C_FINISH, T0 + 30_000);
        press(m, WorkoutMirror.C_REPS, 6.6, T0 + 40_000); // rest: corrects the logged set, rounded
        assertEquals(Integer.valueOf(7), m.state().pendingReps);
        press(m, WorkoutMirror.C_REPS, -3, T0 + 41_000);
        assertEquals(Integer.valueOf(0), m.state().pendingReps);
        long rev = m.state().rev;
        press(m, WorkoutMirror.C_REPS, 0, T0 + 42_000); // same value: no change
        assertEquals(rev, m.state().rev);
        press(m, WorkoutMirror.C_WEIGHT, 42.5, T0 + 43_000);
        assertEquals(42.5, m.state().pendingWeightKg, 0);
        assertEquals("w1", m.state().logged.setId);
        // Value edits are not undo steps: undo reverts the finish.
        press(m, WorkoutMirror.C_UNDO, T0 + 44_000);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        assertEquals(Integer.valueOf(10), m.state().pendingReps);
    }

    // ---- undo ---------------------------------------------------------------------------------

    @Test
    public void undo_revertsTheLastTransitionIncludingTheLoggedSetAndTheRest() {
        WorkoutMirror m = started(benchCurl());
        press(m, WorkoutMirror.C_START, T0 + 1_000);
        press(m, WorkoutMirror.C_FINISH, T0 + 31_000);
        press(m, WorkoutMirror.C_START, T0 + 60_000); // start during the rest
        press(m, WorkoutMirror.C_UNDO, T0 + 61_000); // back into the same rest
        WorkoutMirror.Snapshot s = m.state();
        assertEquals(WorkoutMirror.REST, s.phase);
        assertEquals(Long.valueOf(T0 + 151_000), s.restEndsAt);
        assertEquals("w1", s.logged.setId);
        press(m, WorkoutMirror.C_UNDO, T0 + 62_000); // un-log w1
        s = m.state();
        assertEquals(WorkoutMirror.WORKING, s.phase);
        assertEquals(0, s.setsDone);
        assertEquals(T0 + 1_000, s.phaseStartedAt);
        assertFalse(s.done.contains(0));
        press(m, WorkoutMirror.C_UNDO, T0 + 63_000);
        assertEquals(WorkoutMirror.READY, m.state().phase);
        long rev = m.state().rev;
        press(m, WorkoutMirror.C_UNDO, T0 + 64_000); // nothing left to undo here
        assertEquals(rev, m.state().rev);
        assertFalse(m.canUndo());
    }

    @Test
    public void undoStackIsCapped() {
        WorkoutMirror.Step[] steps = new WorkoutMirror.Step[40];
        for (int k = 0; k < steps.length; k++) steps[k] = step("x" + k, 0, k, "Row", k + 1, 40, "normal", 50.0, 10, 60);
        WorkoutMirror m = started(plan(1, steps));
        for (int k = 0; k < 35; k++) press(m, WorkoutMirror.C_SKIP_SET, T0 + k);
        int undone = 0;
        while (m.canUndo()) {
            press(m, WorkoutMirror.C_UNDO, T0 + 100 + undone);
            undone++;
        }
        assertEquals(WorkoutMirror.UNDO_LIMIT, undone);
    }

    // ---- skips, rest controls, end -----------------------------------------------------------

    @Test
    public void skipSetWhileWorking_goesToReadyOnTheNextSetWithoutLogging() {
        WorkoutMirror m = started(benchCurl());
        press(m, WorkoutMirror.C_START, T0 + 1_000);
        press(m, WorkoutMirror.C_SKIP_SET, T0 + 5_000);
        WorkoutMirror.Snapshot s = m.state();
        assertEquals(WorkoutMirror.READY, s.phase);
        assertEquals("b1", m.currentStep().setId);
        assertEquals(T0 + 5_000, s.phaseStartedAt);
        assertEquals(80.0, s.pendingWeightKg, 0);
        assertEquals(0, s.setsDone);
        assertEquals(3, s.setsTotal); // skipped sets leave the total
    }

    @Test
    public void skipSetDuringRest_skipsTheUpcomingSetAndKeepsTheRestRunning() {
        WorkoutMirror m = started(benchCurl());
        press(m, WorkoutMirror.C_START, T0 + 1_000);
        press(m, WorkoutMirror.C_FINISH, T0 + 31_000);
        press(m, WorkoutMirror.C_SKIP_SET, T0 + 40_000);
        WorkoutMirror.Snapshot s = m.state();
        assertEquals(WorkoutMirror.REST, s.phase);
        assertEquals("b2", m.currentStep().setId);
        assertEquals(Long.valueOf(T0 + 151_000), s.restEndsAt);
        assertEquals("w1", s.logged.setId);
        assertEquals(Integer.valueOf(8), s.pendingReps);
    }

    @Test
    public void skipExercise_skipsTheRestOfTheExercise_andFinishingEverythingElseEndsInDone() {
        WorkoutMirror m = started(benchCurl());
        press(m, WorkoutMirror.C_SKIP_EXERCISE, T0 + 1_000);
        WorkoutMirror.Snapshot s = m.state();
        assertEquals(WorkoutMirror.READY, s.phase);
        assertEquals("c1", m.currentStep().setId);
        assertEquals(2, s.exerciseNo);
        assertEquals(1, s.setsTotal);
        press(m, WorkoutMirror.C_START, T0 + 2_000);
        press(m, WorkoutMirror.C_FINISH, T0 + 30_000);
        assertEquals(WorkoutMirror.DONE, m.state().phase);
        assertEquals(1, m.state().setsDone);
    }

    @Test
    public void skippingTheLastOpenSetDuringRestEndsInDone() {
        WorkoutMirror m = started(benchCurl());
        long t = T0;
        for (int k = 0; k < 3; k++) {
            press(m, WorkoutMirror.C_START, t += 2_000); // the card: START_GUARD_MS after the log
            press(m, WorkoutMirror.C_FINISH, t += 30_000);
        }
        press(m, WorkoutMirror.C_SKIP_SET, t + 1_000);
        assertEquals(WorkoutMirror.DONE, m.state().phase);
        assertNull(m.state().restEndsAt);
    }

    @Test
    public void adjustAndEndRest_moveTheCountdown() {
        WorkoutMirror m = started(benchCurl());
        press(m, WorkoutMirror.C_ADJUST_REST, 30, T0); // not resting: nothing
        assertEquals(WorkoutMirror.READY, m.state().phase);
        press(m, WorkoutMirror.C_START, T0 + 1_000);
        press(m, WorkoutMirror.C_FINISH, T0 + 31_000); // rest ends at T0 + 151 s
        press(m, WorkoutMirror.C_ADJUST_REST, 30, T0 + 40_000);
        assertEquals(Long.valueOf(T0 + 181_000), m.state().restEndsAt);
        assertEquals(Integer.valueOf(150), m.state().restSec);
        press(m, WorkoutMirror.C_ADJUST_REST, -600, T0 + 41_000); // never before now
        assertEquals(Long.valueOf(T0 + 41_000), m.state().restEndsAt);
        assertEquals(Integer.valueOf(0), m.state().restSec);
        press(m, WorkoutMirror.C_ADJUST_REST, 30, T0 + 50_000); // in overtime: from now
        assertEquals(Long.valueOf(T0 + 80_000), m.state().restEndsAt);
        press(m, WorkoutMirror.C_END_REST, T0 + 60_000);
        assertEquals(Long.valueOf(T0 + 60_000), m.state().restEndsAt);
        assertEquals(WorkoutMirror.REST, m.state().phase); // stays in rest (overtime)
        long rev = m.state().rev;
        press(m, WorkoutMirror.C_END_REST, T0 + 61_000); // already over: nothing
        assertEquals(rev, m.state().rev);
    }

    @Test
    public void end_finishesTheWorkoutAndDropsTheNativeUndoHistory() {
        WorkoutMirror m = started(benchCurl());
        press(m, WorkoutMirror.C_START, T0 + 1_000);
        press(m, WorkoutMirror.C_FINISH, T0 + 31_000);
        press(m, WorkoutMirror.C_END, T0 + 40_000);
        WorkoutMirror.Snapshot s = m.state();
        assertEquals(WorkoutMirror.DONE, s.phase);
        assertTrue(s.ended);
        assertNull(s.restEndsAt);
        assertFalse(m.canUndo());
        assertEquals(1, s.setsDone);
    }

    // ---- supersets and drop sets ---------------------------------------------------------------

    /** A1 B1 A2 B2 (superset, 90 s after each round) then C1. */
    static WorkoutMirror.Plan superset() {
        return plan(
            3,
            step("a1", 0, 0, "Press", 1, 2, "normal", 20.0, 10, 0),
            step("b1", 1, 0, "Row", 1, 2, "normal", 30.0, 10, 90),
            step("a2", 0, 1, "Press", 2, 2, "normal", 20.0, 10, 0),
            step("b2", 1, 1, "Row", 2, 2, "normal", 30.0, 10, 90),
            step("c1", 2, 0, "Curl", 1, 1, "normal", 10.0, 12, 0)
        );
    }

    @Test
    public void superset_partnersFollowWithNoRest_andTheRoundRests() {
        WorkoutMirror m = started(superset());
        press(m, WorkoutMirror.C_START, T0);
        press(m, WorkoutMirror.C_FINISH, T0 + 20_000);
        assertEquals(WorkoutMirror.REST, m.state().phase);
        assertEquals(Long.valueOf(T0 + 20_000), m.state().restEndsAt); // 0 s: straight on
        assertEquals("b1", m.currentStep().setId);
        press(m, WorkoutMirror.C_START, T0 + 21_000); // the card's bounce, 1 s after the log: nothing
        assertEquals(WorkoutMirror.REST, m.state().phase);
        press(m, WorkoutMirror.C_START, T0 + 22_000);
        press(m, WorkoutMirror.C_FINISH, T0 + 40_000);
        assertEquals(Long.valueOf(T0 + 130_000), m.state().restEndsAt);
        assertEquals("a2", m.currentStep().setId);
    }

    @Test
    public void skippingASupersetPartner_keepsTheRoundRestForTheOther() {
        WorkoutMirror m = started(superset());
        press(m, WorkoutMirror.C_SKIP_EXERCISE, T0); // skip the press (a1, a2)
        assertEquals("b1", m.currentStep().setId);
        assertEquals(3, m.state().setsTotal);
        press(m, WorkoutMirror.C_START, T0 + 1_000);
        press(m, WorkoutMirror.C_FINISH, T0 + 20_000);
        assertEquals("b2", m.currentStep().setId);
        assertEquals(Integer.valueOf(90), m.state().restSec); // max of the skipped stretch, not b1's 0
    }

    @Test
    public void noRestBeforeADropSet_andSkippingOneUsesTheLongestRestInBetween() {
        WorkoutMirror m = started(plan(
            1,
            step("s1", 0, 0, "Curl", 1, 3, "normal", 14.0, 10, 45), // a wrong rest before the drop is ignored
            step("d1", 0, 1, "Curl", 2, 3, "drop", 10.0, 8, 60),
            step("s2", 0, 2, "Curl", 3, 3, "normal", 14.0, 10, 0)
        ));
        assertEquals(0, m.restBetween(0, 1));
        assertEquals(60, m.restBetween(0, 2));
        press(m, WorkoutMirror.C_START, T0);
        press(m, WorkoutMirror.C_FINISH, T0 + 20_000);
        assertEquals(Integer.valueOf(0), m.state().restSec);
        assertEquals(Long.valueOf(T0 + 20_000), m.state().restEndsAt);
        assertEquals("d1", m.currentStep().setId);
    }

    // ---- the queue -----------------------------------------------------------------------------

    @Test
    public void pressesAreQueuedWithIncreasingSeqAboveTheSnapshotsNativeSeq() {
        WorkoutMirror.Plan p = benchCurl();
        WorkoutMirror m = new WorkoutMirror();
        m.start(p, ready(p, 7, 12, T0));
        WorkoutMirror.Command a = press(m, WorkoutMirror.C_START, T0 + 1);
        WorkoutMirror.Command b = m.press(WorkoutMirror.C_FINISH, null, T0 + 2, WorkoutMirror.SRC_MEDIA);
        WorkoutMirror.Command c = m.press(WorkoutMirror.C_REPS, 9.0, T0 + 3, "bogus");
        assertEquals(13, a.seq);
        assertEquals(14, b.seq);
        assertEquals(15, c.seq);
        assertEquals(WorkoutMirror.SRC_MEDIA, b.source);
        assertEquals(WorkoutMirror.SRC_NOTIFICATION, c.source); // unknown source → notification
        assertNull(m.press("jump", null, T0, WorkoutMirror.SRC_WATCH)); // unknown command
        assertEquals(3, m.log().size());
    }

    @Test
    public void drainReturnsAndClears_aNewJsContextGetsTheUnacknowledgedOnesAgain() {
        WorkoutMirror m = started(benchCurl());
        press(m, WorkoutMirror.C_START, T0 + 1);
        press(m, WorkoutMirror.C_FINISH, T0 + 2);
        List<WorkoutMirror.Command> first = m.drain();
        assertEquals(2, first.size());
        assertEquals(1, first.get(0).seq);
        assertTrue(m.drain().isEmpty());
        press(m, WorkoutMirror.C_ADJUST_REST, 30, T0 + 3);
        assertEquals(1, m.drain().size());
        m.resetDelivery();
        assertEquals(3, m.drain().size()); // nothing acknowledged yet: all again
    }

    @Test
    public void aJsSnapshotAcknowledgesCommands_andUnacknowledgedOnesReplayOnTopOfIt() {
        WorkoutMirror.Plan p = benchCurl();
        WorkoutMirror m = started(p);
        press(m, WorkoutMirror.C_START, T0 + 1_000); // seq 1
        press(m, WorkoutMirror.C_FINISH, T0 + 31_000); // seq 2
        // JS applied seq 1 only (working, rev 1) and pushes that state.
        WorkoutMirror.Snapshot js = ready(p, 1, 1, T0 + 1_000);
        js.phase = WorkoutMirror.WORKING;
        js.phaseStartedAt = T0 + 1_000;
        assertTrue(m.update(js));
        assertEquals(1, m.log().size());
        assertEquals(2, m.log().get(0).seq);
        // The display still shows the finish (seq 2 replayed on top).
        assertEquals(WorkoutMirror.REST, m.state().phase);
        assertEquals(Long.valueOf(T0 + 151_000), m.state().restEndsAt);
        // The next press continues the sequence.
        assertEquals(3, press(m, WorkoutMirror.C_END_REST, T0 + 40_000).seq);
        // JS caught up (nativeSeq 3) with its own new plan: the log empties.
        assertTrue(m.update(restSnapshot(p, 4, 3, T0 + 40_000)));
        assertTrue(m.log().isEmpty());
        assertTrue(m.drain().isEmpty());
    }

    static WorkoutMirror.Snapshot restSnapshot(WorkoutMirror.Plan p, long rev, long nativeSeq, long at) {
        WorkoutMirror.Snapshot s = ready(p, rev, nativeSeq, at);
        s.phase = WorkoutMirror.REST;
        s.stepIndex = 1;
        s.restEndsAt = at;
        s.restSec = 120;
        s.setsDone = 1;
        s.updatedAt = at;
        return s;
    }

    @Test
    public void olderSnapshotsAreIgnored_aResetStateWithANewerTimeIsNot() {
        WorkoutMirror.Plan p = benchCurl();
        WorkoutMirror m = new WorkoutMirror();
        m.start(p, ready(p, 10, 0, T0 + 10_000));
        assertFalse(m.update(ready(p, 9, 0, T0 + 9_000)));
        assertTrue(m.update(ready(p, 10, 0, T0 + 10_000))); // same rev: accepted
        assertTrue(m.update(ready(p, 0, 0, T0 + 20_000))); // reset on the JS side, newer time
        WorkoutMirror.Plan other = benchCurl();
        other.sessionId = "s2";
        assertTrue(m.start(other, ready(other, 0, 0, T0))); // another session always starts over
        assertEquals("s2", m.plan().sessionId);
    }

    @Test
    public void aNewSessionStartsTheQueueOver() {
        WorkoutMirror.Plan p = benchCurl();
        WorkoutMirror m = started(p);
        press(m, WorkoutMirror.C_START, T0 + 1);
        WorkoutMirror.Plan other = benchCurl();
        other.sessionId = "s2";
        m.start(other, ready(other, 0, 0, T0 + 5));
        assertTrue(m.log().isEmpty());
        assertEquals(1, press(m, WorkoutMirror.C_START, T0 + 6).seq);
        m.clear();
        assertFalse(m.active());
        assertNull(m.press(WorkoutMirror.C_START, null, T0, WorkoutMirror.SRC_WATCH));
    }

    @Test
    public void restoreRebuildsTheDisplayedStateFromThePersistedParts() {
        WorkoutMirror.Plan p = benchCurl();
        WorkoutMirror a = started(p);
        press(a, WorkoutMirror.C_START, T0 + 1_000);
        press(a, WorkoutMirror.C_FINISH, T0 + 31_000);
        WorkoutMirror b = new WorkoutMirror();
        b.restore(a.plan(), a.jsSnapshot(), new ArrayList<>(a.log()), a.lastSeq());
        assertEquals(WorkoutMirror.REST, b.state().phase);
        assertEquals(a.state().restEndsAt, b.state().restEndsAt);
        assertTrue(b.canUndo());
        assertEquals(3, press(b, WorkoutMirror.C_END_REST, T0 + 40_000).seq);
        assertEquals(3, b.drain().size()); // a new process has delivered nothing yet
    }

    @Test
    public void outOfRangeCursorIsInert() {
        WorkoutMirror.Plan p = benchCurl();
        WorkoutMirror.Snapshot s = ready(p, 0, 0, T0);
        s.stepIndex = 99;
        WorkoutMirror m = new WorkoutMirror();
        m.start(p, s);
        assertNull(m.currentStep());
        press(m, WorkoutMirror.C_START, T0 + 1);
        press(m, WorkoutMirror.C_SKIP_SET, T0 + 2);
        assertEquals(WorkoutMirror.READY, m.state().phase);
        assertNotNull(m.state());
    }

    // ---- v3: LOG, SET_NEXT, set ids and both guards (AC-U5, V3-WORKOUT-UX §2.5-2.7) -------------

    static WorkoutMirror.Command v3(WorkoutMirror m, String c, Double v, String id, Double r, Double w, boolean hasW, long at) {
        return m.press(c, v, id, r, w, hasW, at, WorkoutMirror.SRC_NOTIFICATION);
    }

    @Test
    public void logFromGoStartsAndLogsTheSetInOneStep() {
        WorkoutMirror m = started(benchCurl());
        long at = T0 + 200_000L;
        assertNotNull(v3(m, WorkoutMirror.C_LOG, null, "w1", null, null, false, at));
        WorkoutMirror.Snapshot s = m.state();
        assertEquals(WorkoutMirror.REST, s.phase);
        assertEquals(1, s.stepIndex);
        assertEquals("w1", s.logged.setId);
        assertEquals(Integer.valueOf(8), s.logged.reps);
        assertEquals(Long.valueOf(at), s.lastLogAt);
        // from GO: max(goAt, at - 90 s)
        assertEquals(Long.valueOf(at - WorkoutMirror.SET_WINDOW_MAX_MS), s.logged.startedAt);
        assertTrue(m.topUndoIsLog());
        assertEquals("w1", m.undoSetId());
    }

    @Test
    public void logWithRepsOverridesTheGoTarget() {
        WorkoutMirror m = started(benchCurl());
        v3(m, WorkoutMirror.C_LOG, null, "w1", 7.0, null, false, T0 + 30_000L);
        assertEquals(Integer.valueOf(7), m.state().logged.reps);
    }

    @Test
    public void aLogForAnotherSetOrWithin2sOfTheLastLogChangesNothingButIsQueued() {
        WorkoutMirror m = started(benchCurl());
        int queued = m.log().size();
        assertNotNull(v3(m, WorkoutMirror.C_LOG, null, "b1", null, null, false, T0 + 10_000L)); // a stale surface
        assertEquals(WorkoutMirror.READY, m.state().phase);
        assertEquals(queued + 1, m.log().size());
        v3(m, WorkoutMirror.C_LOG, null, "w1", null, null, false, T0 + 20_000L);
        assertEquals(1, m.state().stepIndex);
        // the bouncy second tap lands on the next set's ✓ 1.999 s later: nothing
        v3(m, WorkoutMirror.C_LOG, null, "b1", null, null, false, T0 + 21_999L);
        assertEquals(1, m.state().stepIndex);
        assertEquals("w1", m.state().logged.setId);
        // at 2 s it logs: the rest is cut short, so max(rest start, at - 45 s)
        v3(m, WorkoutMirror.C_LOG, null, "b1", null, null, false, T0 + 22_000L);
        assertEquals("b1", m.state().logged.setId);
        assertEquals(Long.valueOf(T0 + 20_000L), m.state().logged.startedAt);
    }

    @Test
    public void inWorkingALogEndsTheSetButNotWithin2sOfItsStart() {
        WorkoutMirror m = started(benchCurl());
        press(m, WorkoutMirror.C_START, T0 + 1_000L);
        v3(m, WorkoutMirror.C_LOG, null, "w1", null, null, false, T0 + 2_999L); // row 3b
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        v3(m, WorkoutMirror.C_LOG, null, "w1", 6.0, null, false, T0 + 40_000L);
        assertEquals(WorkoutMirror.REST, m.state().phase);
        assertEquals(Integer.valueOf(6), m.state().logged.reps);
        assertEquals(Long.valueOf(T0 + 1_000L), m.state().logged.startedAt); // the working phase's start
    }

    @Test
    public void aLogOnATimedSetStartsItsHold() {
        WorkoutMirror.Step plank = step("p1", 0, 0, "Plank", 1, 1, "normal", null, null, 60);
        plank.durationSec = 45;
        WorkoutMirror.Plan p = plan(1, plank);
        WorkoutMirror m = started(p);
        v3(m, WorkoutMirror.C_LOG, null, "p1", null, null, false, T0 + 5_000L);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        assertNull(m.state().lastLogAt); // a start logs nothing
        v3(m, WorkoutMirror.C_LOG, null, "p1", null, null, false, T0 + 6_000L); // the bouncy second tap: row 3b
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        v3(m, WorkoutMirror.C_LOG, null, "p1", 3.0, null, false, T0 + 50_000L); // r never overrides a hold
        assertEquals(WorkoutMirror.DONE, m.state().phase);
    }

    @Test
    public void nextSetsTheGoTargetInRestAndIsDroppedOnTheNextTransition() {
        WorkoutMirror m = started(benchCurl());
        v3(m, WorkoutMirror.C_LOG, null, "w1", null, null, false, T0 + 10_000L);
        v3(m, WorkoutMirror.C_NEXT, null, "b1", 6.0, 82.5, true, T0 + 12_000L);
        WorkoutMirror.Values g = WorkoutMirror.goValues(m.state(), m.currentStep());
        assertEquals(Integer.valueOf(6), g.reps);
        assertEquals(Double.valueOf(82.5), g.weightKg);
        // a next for another set: nothing
        v3(m, WorkoutMirror.C_NEXT, null, "b2", 3.0, null, false, T0 + 13_000L);
        assertEquals(Integer.valueOf(6), m.state().next.reps);
        // bodyweight assistance stays negative (V3-CONTRACTS §11.1)
        v3(m, WorkoutMirror.C_NEXT, null, "b1", null, -10.0, true, T0 + 14_000L);
        assertEquals(Double.valueOf(-10.0), m.state().next.weightKg);
        v3(m, WorkoutMirror.C_LOG, null, "b1", null, null, false, T0 + 20_000L);
        assertEquals(Integer.valueOf(6), m.state().logged.reps);
        assertEquals(Double.valueOf(-10.0), m.state().logged.weightKg);
        assertNull(m.state().next);
    }

    @Test
    public void repsAndAdjustRestCheckTheSetId() {
        WorkoutMirror m = started(benchCurl());
        v3(m, WorkoutMirror.C_LOG, null, "w1", null, null, false, T0 + 10_000L);
        Long ends = m.state().restEndsAt;
        v3(m, WorkoutMirror.C_ADJUST_REST, 30.0, "b2", null, null, false, T0 + 11_000L);
        assertEquals(ends, m.state().restEndsAt);
        v3(m, WorkoutMirror.C_ADJUST_REST, 30.0, "b1", null, null, false, T0 + 12_000L);
        assertEquals(Long.valueOf(ends + 30_000L), m.state().restEndsAt);
        v3(m, WorkoutMirror.C_REPS, 7.0, "b1", null, null, false, T0 + 13_000L); // reps {id} names the LOGGED set
        assertEquals(Integer.valueOf(8), m.state().logged.reps);
        v3(m, WorkoutMirror.C_REPS, 7.0, "w1", null, null, false, T0 + 14_000L);
        assertEquals(Integer.valueOf(7), m.state().logged.reps);
    }

    @Test
    public void aTapFinishIsALogForTheUndoPillAndTheLogGuard() {
        // machine.ts tap() -> logNow(): a finish from working (music play / pause, the v2 watch's
        // finish, an auto edge) records lastLogAt and an undo entry that names the set, as LOG does.
        WorkoutMirror m = started(benchCurl());
        press(m, WorkoutMirror.C_START, T0 + 1_000L);
        m.press(WorkoutMirror.C_FINISH, null, T0 + 31_000L, WorkoutMirror.SRC_MEDIA);
        WorkoutMirror.Snapshot s = m.state();
        assertEquals(WorkoutMirror.REST, s.phase);
        assertEquals(Long.valueOf(T0 + 31_000L), s.lastLogAt);
        assertTrue(m.topUndoIsLog());
        assertEquals("w1", m.undoSetId());
        // a bouncy second press 1 s later (now a LOG of the next set) does nothing, as in JS
        v3(m, WorkoutMirror.C_LOG, null, "b1", null, null, false, T0 + 32_000L);
        assertEquals(1, m.state().setsDone);
        assertEquals(WorkoutMirror.REST, m.state().phase);
        // the card's undo pill names w1: it undoes the finish
        v3(m, WorkoutMirror.C_UNDO, null, "w1", null, null, false, T0 + 34_000L);
        s = m.state();
        assertEquals(WorkoutMirror.WORKING, s.phase);
        assertEquals(0, s.stepIndex);
        assertEquals(0, s.setsDone);
    }

    // ---- 3.0.1: start, then done (§2.6; machine.ts tapEvent / LOG row 4) -------------------------

    @Test
    public void theCardsStartThenDoneLogsOnce_andABounceOnEitherDoesNothing() {
        WorkoutMirror m = started(benchCurl());
        v3(m, WorkoutMirror.C_START, null, "w1", null, null, false, T0 + 1_000L);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        // the bounce lands on "✓ set 1 done" 300 ms later: inside SET_GUARD_MS, nothing
        v3(m, WorkoutMirror.C_LOG, null, "w1", null, null, false, T0 + 1_300L);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        assertEquals(0, m.state().setsDone);
        v3(m, WorkoutMirror.C_LOG, null, "w1", null, null, false, T0 + 1_000L + WorkoutMirror.SET_GUARD_MS - 1);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        v3(m, WorkoutMirror.C_LOG, null, "w1", null, null, false, T0 + 1_000L + WorkoutMirror.SET_GUARD_MS);
        assertEquals(WorkoutMirror.REST, m.state().phase);
        assertEquals(1, m.state().setsDone);
        assertEquals(Long.valueOf(T0 + 1_000L), m.state().logged.startedAt);
        long logged = T0 + 1_000L + WorkoutMirror.SET_GUARD_MS;
        // the bounce lands on "▶ set 2" 300 ms after the log: inside START_GUARD_MS, the rest runs on
        v3(m, WorkoutMirror.C_START, null, "b1", null, null, false, logged + 300L);
        assertEquals(WorkoutMirror.REST, m.state().phase);
        v3(m, WorkoutMirror.C_START, null, "b1", null, null, false, logged + WorkoutMirror.START_GUARD_MS - 1);
        assertEquals(WorkoutMirror.REST, m.state().phase);
        v3(m, WorkoutMirror.C_START, null, "b1", null, null, false, logged + WorkoutMirror.START_GUARD_MS);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        assertEquals("b1", m.currentStep().setId);
        assertEquals(1, m.state().setsDone);
    }

    @Test
    public void aStartOrFinishNamingAnotherSetDoesNothing() {
        WorkoutMirror m = started(benchCurl());
        v3(m, WorkoutMirror.C_START, null, "b1", null, null, false, T0 + 1_000L); // a stale card
        assertEquals(WorkoutMirror.READY, m.state().phase);
        v3(m, WorkoutMirror.C_START, null, "w1", null, null, false, T0 + 2_000L);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        v3(m, WorkoutMirror.C_FINISH, null, "b1", null, null, false, T0 + 40_000L);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        v3(m, WorkoutMirror.C_FINISH, null, "w1", null, null, false, T0 + 4_999L + 40_000L);
        assertEquals(WorkoutMirror.REST, m.state().phase);
    }

    @Test
    public void theCardsFinishWaitsForTheSetGuardToo() {
        WorkoutMirror m = started(benchCurl());
        v3(m, WorkoutMirror.C_START, null, "w1", null, null, false, T0 + 1_000L);
        v3(m, WorkoutMirror.C_FINISH, null, "w1", null, null, false, T0 + 3_999L);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        v3(m, WorkoutMirror.C_FINISH, null, "w1", null, null, false, T0 + 4_000L);
        assertEquals(WorkoutMirror.REST, m.state().phase);
    }

    @Test
    public void theWatchAndTheMusicButtonsAreExemptFromTheCardsGuards() {
        // the watch's LAP starts at once after the card's log; its START logs 2 s after a start
        WorkoutMirror m = started(benchCurl());
        v3(m, WorkoutMirror.C_LOG, null, "w1", null, null, false, T0 + 10_000L);
        m.press(WorkoutMirror.C_START, null, "b1", null, null, false, T0 + 10_300L, WorkoutMirror.SRC_WATCH);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        m.press(WorkoutMirror.C_LOG, null, "b1", null, null, false, T0 + 12_300L, WorkoutMirror.SRC_WATCH);
        assertEquals(WorkoutMirror.REST, m.state().phase);
        assertEquals(2, m.state().setsDone);
        // the music buttons: the card's start, then play / pause 2 s later logs
        v3(m, WorkoutMirror.C_START, null, "b2", null, null, false, T0 + 20_000L);
        m.press(WorkoutMirror.C_LOG, null, "b2", null, null, false, T0 + 22_000L, WorkoutMirror.SRC_MEDIA);
        assertEquals(3, m.state().setsDone);
        // but the watch keeps the 2 s rule of LOG row 3b
        v3(m, WorkoutMirror.C_START, null, "c1", null, null, false, T0 + 30_000L);
        m.press(WorkoutMirror.C_LOG, null, "c1", null, null, false, T0 + 31_999L, WorkoutMirror.SRC_WATCH);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
    }

    @Test
    public void theWatchsOnePressLogFromRestAndGoIsUnchanged() {
        WorkoutMirror m = started(benchCurl());
        m.press(WorkoutMirror.C_LOG, null, "w1", null, null, false, T0 + 10_000L, WorkoutMirror.SRC_WATCH); // GO · intro
        assertEquals(WorkoutMirror.REST, m.state().phase);
        assertEquals(1, m.state().setsDone);
        m.press(WorkoutMirror.C_LOG, null, "b1", null, null, false, T0 + 60_000L, WorkoutMirror.SRC_WATCH); // REST
        assertEquals(2, m.state().setsDone);
        m.press(WorkoutMirror.C_LOG, null, "b2", null, null, false, T0 + 400_000L, WorkoutMirror.SRC_WATCH); // GO · late
        assertEquals(3, m.state().setsDone);
    }

    @Test
    public void undoWithAnIdUndoesOnlyThatLogAndNotWithin2s() {
        WorkoutMirror m = started(benchCurl());
        v3(m, WorkoutMirror.C_LOG, null, "w1", null, null, false, T0 + 10_000L);
        v3(m, WorkoutMirror.C_UNDO, null, "w1", null, null, false, T0 + 11_999L); // the bouncy tap on the undo pill
        assertEquals(WorkoutMirror.REST, m.state().phase);
        v3(m, WorkoutMirror.C_UNDO, null, "b1", null, null, false, T0 + 13_000L); // another set
        assertEquals(WorkoutMirror.REST, m.state().phase);
        v3(m, WorkoutMirror.C_UNDO, null, "w1", null, null, false, T0 + 14_000L);
        WorkoutMirror.Snapshot s = m.state();
        assertEquals(WorkoutMirror.READY, s.phase);
        assertEquals(0, s.stepIndex);
        assertNull(s.lastLogAt); // the before-cursor, lastLogAt included
        // so a LOG right after the undo is not blocked by the guard
        v3(m, WorkoutMirror.C_LOG, null, "w1", null, null, false, T0 + 14_500L);
        assertEquals(WorkoutMirror.REST, m.state().phase);
    }

    @Test
    public void anUndoWithoutAnIdUndoesTheNewestEntryAsInV2() {
        WorkoutMirror m = started(benchCurl());
        v3(m, WorkoutMirror.C_LOG, null, "w1", null, null, false, T0 + 10_000L);
        press(m, WorkoutMirror.C_UNDO, T0 + 10_500L); // a v2 watch's BACK: no guard
        assertEquals(WorkoutMirror.READY, m.state().phase);
    }

    @Test
    public void setStartAtFollowsTheMachine() {
        WorkoutMirror.Plan p = benchCurl();
        WorkoutMirror.Snapshot ready = ready(p, 0, 0, T0);
        assertEquals(T0, WorkoutMirror.setStartAt(ready, T0 + 30_000L));
        assertEquals(T0 + 10_000L, WorkoutMirror.setStartAt(ready, T0 + 100_000L));
        WorkoutMirror.Snapshot rest = ready.copy();
        rest.phase = WorkoutMirror.REST;
        rest.phaseStartedAt = T0;
        rest.restEndsAt = T0 + 120_000L;
        rest.restSec = 120;
        assertEquals(T0 + 15_000L, WorkoutMirror.setStartAt(rest, T0 + 60_000L)); // cut short: at - 45 s
        assertEquals(T0 + 120_000L, WorkoutMirror.setStartAt(rest, T0 + 150_000L)); // GO: the rest's end
        assertEquals(T0 + 160_000L, WorkoutMirror.setStartAt(rest, T0 + 250_000L)); // at - 90 s
        rest.restEndsAt = null; // no end: GO from the rest's start
        assertEquals(T0 + 10_000L, WorkoutMirror.setStartAt(rest, T0 + 100_000L));
    }

    // ---- sync v4: afterDone (the watch's nn preview, design §5.3) --------------------------------

    /** The fields of a snapshot afterDone and the real mirror must agree on (not rev / updatedAt). */
    static String shape(WorkoutMirror.Snapshot s) {
        StringBuilder b = new StringBuilder();
        b.append(s.phase).append('|').append(s.stepIndex).append('|').append(s.phaseStartedAt).append('|').append(s.restEndsAt)
            .append('|').append(s.restSec).append('|').append(s.pendingReps).append('|').append(s.pendingWeightKg)
            .append('|').append(s.setsDone).append('|').append(s.setsTotal).append('|').append(s.exerciseNo)
            .append('|').append(s.lastLogAt).append('|').append(s.next != null).append('|').append(s.pausedAt)
            .append('|').append(s.holdSec).append('|').append(s.done).append('|').append(s.skipped);
        WorkoutMirror.Logged l = s.logged;
        if (l != null) {
            b.append("|L:").append(l.setId).append('/').append(l.setNo).append('/').append(l.setCount).append('/').append(l.exerciseIndex)
                .append('/').append(l.reps).append('/').append(l.weightKg).append('/').append(l.durationSec).append('/').append(l.source)
                .append('/').append(l.startedAt).append('/').append(l.exercise.en);
        }
        return b.toString();
    }

    /** afterDone on the mirror's state at {@code at} equals what a real start (when not working) and finish do. */
    static void assertAfterDoneMatchesTheMirror(WorkoutMirror m, long at) {
        WorkoutMirror.Snapshot before = m.state().copy();
        WorkoutMirror.Snapshot preview = WorkoutMirror.afterDone(m.plan(), before, at);
        assertEquals("afterDone leaves its input alone", shape(before), shape(m.state()));
        if (!WorkoutMirror.WORKING.equals(m.state().phase)) assertNotNull(m.press(WorkoutMirror.C_START, null, at, WorkoutMirror.SRC_WATCH));
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        assertNotNull(m.press(WorkoutMirror.C_FINISH, null, at, WorkoutMirror.SRC_WATCH));
        assertNotNull(preview);
        assertEquals(shape(m.state()), shape(preview));
    }

    @Test
    public void afterDone_isTheRealStartAndFinish_onFivePlans() {
        // 1. Bench then curl: from READY (warm-up), from REST with a GO edit, from WORKING, the last set.
        WorkoutMirror m = started(benchCurl());
        assertAfterDoneMatchesTheMirror(m, T0 + 5_000L);
        m = started(benchCurl());
        press(m, WorkoutMirror.C_START, T0 + 1_000L);
        press(m, WorkoutMirror.C_FINISH, T0 + 31_000L);
        m.press(WorkoutMirror.C_NEXT, null, "b1", 6.0, 85.0, true, T0 + 40_000L, WorkoutMirror.SRC_WATCH);
        assertAfterDoneMatchesTheMirror(m, T0 + 50_000L);
        m = started(benchCurl());
        press(m, WorkoutMirror.C_START, T0 + 1_000L);
        assertAfterDoneMatchesTheMirror(m, T0 + 9_000L);
        m = started(benchCurl());
        for (int k = 0; k < 3; k++) {
            press(m, WorkoutMirror.C_START, T0 + k * 200_000L + 1_000L);
            press(m, WorkoutMirror.C_FINISH, T0 + k * 200_000L + 40_000L);
        }
        assertEquals("c1", m.currentStep().setId);
        long last = T0 + 700_000L;
        assertEquals(WorkoutMirror.DONE, WorkoutMirror.afterDone(m.plan(), m.state(), last).phase);
        assertAfterDoneMatchesTheMirror(m, last);
        assertNull("nothing after DONE", WorkoutMirror.afterDone(m.plan(), m.state(), last + 1));

        // 2. A superset: the partner follows with 0 s, the round rests 90 s.
        m = started(superset());
        assertAfterDoneMatchesTheMirror(m, T0 + 1_000L);
        assertAfterDoneMatchesTheMirror(m, T0 + 30_000L);

        // 3. A skipped superset partner: the round's rest.
        m = started(superset());
        press(m, WorkoutMirror.C_SKIP_EXERCISE, T0);
        assertAfterDoneMatchesTheMirror(m, T0 + 10_000L);

        // 4. A drop set: no rest before it.
        m = started(plan(
            1,
            step("s1", 0, 0, "Curl", 1, 3, "normal", 14.0, 10, 45),
            step("d1", 0, 1, "Curl", 2, 3, "drop", 10.0, 8, 60),
            step("s2", 0, 2, "Curl", 3, 3, "normal", 14.0, 10, 0)
        ));
        assertAfterDoneMatchesTheMirror(m, T0 + 3_000L);
        WorkoutMirror.Snapshot rest = m.state();
        assertEquals(Integer.valueOf(0), rest.restSec);

        // 5. Timed sets (a plank, then a reps set): the held time, from READY and from REST.
        WorkoutMirror.Step plank = step("p1", 0, 0, "Plank", 1, 2, "normal", null, null, 30);
        plank.durationSec = 45;
        WorkoutMirror.Step plank2 = step("p2", 0, 1, "Plank", 2, 2, "normal", null, null, 60);
        plank2.durationSec = 45;
        WorkoutMirror.Plan timed = plan(2, plank, plank2, step("r1", 1, 0, "Row", 1, 1, "normal", 30.0, 10, 0));
        m = started(timed);
        assertAfterDoneMatchesTheMirror(m, T0 + 2_000L);
        assertAfterDoneMatchesTheMirror(m, T0 + 40_000L);
        assertAfterDoneMatchesTheMirror(m, T0 + 200_000L);
    }

    // ---- sync v4: wg, uk "start", END_REST id (D38, design §5.4-5.5) ------------------------------

    static WorkoutMirror.Command v4(WorkoutMirror m, String c, String id, Double r, long at, String uk) {
        return m.press(c, null, id, r, null, false, at, WorkoutMirror.SRC_WATCH, null, true, uk);
    }

    @Test
    public void wg_skipsTheGuardsButNotTheBinding() {
        WorkoutMirror m = started(benchCurl());
        // a watch done 1 s after its start: the 2 s end guard stops it, unless the watch enforced it (wg)
        m.press(WorkoutMirror.C_START, null, "w1", null, null, false, T0 + 1_000L, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_LOG, null, "w1", null, null, false, T0 + 2_000L, WorkoutMirror.SRC_WATCH);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        v4(m, WorkoutMirror.C_LOG, "w1", null, T0 + 2_000L, null);
        assertEquals(WorkoutMirror.REST, m.state().phase);
        // START 500 ms after that log: the card's start guard is skipped with wg too
        WorkoutMirror.Command card = m.press(WorkoutMirror.C_START, null, "b1", null, null, false, T0 + 2_500L, WorkoutMirror.SRC_NOTIFICATION, null, true, null);
        assertTrue(card.wg);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        // the binding stays: a wg LOG of another set does nothing
        v4(m, WorkoutMirror.C_LOG, "b2", null, T0 + 3_000L, null);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        v4(m, WorkoutMirror.C_FINISH, "b2", null, T0 + 3_000L, null);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        v4(m, WorkoutMirror.C_FINISH, "b1", null, T0 + 3_000L, null);
        assertEquals(WorkoutMirror.REST, m.state().phase);
        // an undo of that log 100 ms later: UNDO_GUARD skipped with wg
        v4(m, WorkoutMirror.C_UNDO, "b1", null, T0 + 3_100L, null);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        assertEquals("b1", m.currentStep().setId);
    }

    @Test
    public void undoKindStart_undoesOnlyTheStartOfThatSet() {
        WorkoutMirror m = started(benchCurl());
        v4(m, WorkoutMirror.C_LOG, "w1", null, T0 + 10_000L, null);
        long restEnds = m.state().restEndsAt;
        v4(m, WorkoutMirror.C_START, "b1", null, T0 + 60_000L, null);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        v4(m, WorkoutMirror.C_UNDO, null, null, T0 + 61_000L, WorkoutMirror.UK_START); // no id: nothing
        v4(m, WorkoutMirror.C_UNDO, "b2", null, T0 + 61_000L, WorkoutMirror.UK_START); // another set: nothing
        v4(m, WorkoutMirror.C_UNDO, "b1", null, T0 + 61_000L, null); // a log undo of a set that was not logged: nothing
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        v4(m, WorkoutMirror.C_UNDO, "b1", null, T0 + 65_000L, WorkoutMirror.UK_START);
        WorkoutMirror.Snapshot s = m.state();
        assertEquals(WorkoutMirror.REST, s.phase); // the rest it ended, with its old end
        assertEquals("b1", m.currentStep().setId);
        assertEquals(Long.valueOf(restEnds), s.restEndsAt);
        assertEquals("w1", s.logged.setId);
        // the newest entry is now the log of w1: a cancel of w1's start (it was one-step) does nothing
        v4(m, WorkoutMirror.C_UNDO, "w1", null, T0 + 66_000L, WorkoutMirror.UK_START);
        assertEquals(WorkoutMirror.REST, m.state().phase);
    }

    @Test
    public void undoKindStart_afterTheSetWasLogged_doesNothing() {
        WorkoutMirror m = started(benchCurl());
        v4(m, WorkoutMirror.C_START, "w1", null, T0 + 1_000L, null);
        v4(m, WorkoutMirror.C_LOG, "w1", null, T0 + 30_000L, null);
        v4(m, WorkoutMirror.C_UNDO, "w1", null, T0 + 31_000L, WorkoutMirror.UK_START);
        assertEquals(WorkoutMirror.REST, m.state().phase);
        // an auto-start (timed set from GO) records its start as well
        WorkoutMirror.Step plank = step("p1", 0, 0, "Plank", 1, 1, "normal", null, null, 0);
        plank.durationSec = 30;
        WorkoutMirror t = started(plan(1, plank));
        v4(t, WorkoutMirror.C_LOG, "p1", null, T0 + 1_000L, null); // a timed set: LOG from GO starts it
        assertEquals(WorkoutMirror.WORKING, t.state().phase);
        v4(t, WorkoutMirror.C_UNDO, "p1", null, T0 + 2_000L, WorkoutMirror.UK_START);
        assertEquals(WorkoutMirror.READY, t.state().phase);
    }

    @Test
    public void endRestWithAnId_onlyEndsTheRestBeforeThatSet() {
        WorkoutMirror m = started(benchCurl());
        v4(m, WorkoutMirror.C_LOG, "w1", null, T0 + 10_000L, null);
        long ends = m.state().restEndsAt;
        v4(m, WorkoutMirror.C_END_REST, "b2", null, T0 + 40_000L, null);
        assertEquals(Long.valueOf(ends), m.state().restEndsAt);
        v4(m, WorkoutMirror.C_END_REST, "b1", null, T0 + 40_000L, null);
        assertEquals(Long.valueOf(T0 + 40_000L), m.state().restEndsAt);
        assertEquals(WorkoutMirror.REST, m.state().phase);
    }

    @Test
    public void wgAndUkSurviveTheQueue() throws Exception {
        WorkoutMirror m = started(benchCurl());
        v4(m, WorkoutMirror.C_START, "w1", null, T0 + 1_000L, null);
        v4(m, WorkoutMirror.C_UNDO, "w1", null, T0 + 2_000L, WorkoutMirror.UK_START);
        m.press(WorkoutMirror.C_UNDO, null, "w1", null, null, false, T0 + 3_000L, WorkoutMirror.SRC_WATCH, null, false, "bogus");
        org.json.JSONArray a = WorkoutSessionJson.commands(m.log());
        assertEquals(1, a.getJSONObject(0).getInt("wg"));
        assertFalse(a.getJSONObject(0).has("uk"));
        assertEquals("start", a.getJSONObject(1).getString("uk"));
        assertFalse(a.getJSONObject(2).has("wg"));
        assertFalse(a.getJSONObject(2).has("uk")); // only "start" is a kind
        List<WorkoutMirror.Command> back = WorkoutSessionJson.commands(a);
        assertEquals(3, back.size());
        assertTrue(back.get(0).wg);
        assertNull(back.get(0).uk);
        assertTrue(back.get(1).wg);
        assertEquals(WorkoutMirror.UK_START, back.get(1).uk);
        assertFalse(back.get(2).wg);
        // a uk on anything but an undo is dropped
        assertNull(new WorkoutMirror.Command(WorkoutMirror.C_START, null, null, null, null, false, T0, 1, WorkoutMirror.SRC_WATCH, null, true, "start").uk);
    }

    // ---- 3.2.0: French ---------------------------------------------------------------------------

    @Test
    public void aTextHasFrenchAndFallsBackToEnglish() {
        WorkoutMirror.Text t = new WorkoutMirror.Text("לחיצת חזה", "Bench Press", "Développé couché");
        assertEquals("לחיצת חזה", t.get("he"));
        assertEquals("Bench Press", t.get("en"));
        assertEquals("Développé couché", t.get("fr"));
        assertEquals("an unknown language reads English", "Bench Press", t.get("de"));
        // an older JS build sends he / en only: French shows the English
        WorkoutMirror.Text old = new WorkoutMirror.Text("לחיצת חזה", "Bench Press");
        assertEquals("Bench Press", old.get("fr"));
        assertEquals("", old.fr);
        assertFalse("fr counts in equality", t.equals(old));
        assertEquals(new WorkoutMirror.Text("a", "b", "c"), new WorkoutMirror.Text("a", "b", "c"));
        assertEquals(new WorkoutMirror.Text("a", "b", "c").hashCode(), new WorkoutMirror.Text("a", "b", "c").hashCode());
        assertEquals("", WorkoutMirror.EMPTY.get("fr"));
    }

    @Test
    public void languagesAreHebrewEnglishAndFrench() {
        assertEquals("he", WorkoutMirror.language("he", "en"));
        assertEquals("he", WorkoutMirror.language("iw-IL", "en"));
        assertEquals("en", WorkoutMirror.language("en-GB", "he"));
        assertEquals("fr", WorkoutMirror.language("fr", "en"));
        assertEquals("fr", WorkoutMirror.language("FR-fr", "en"));
        assertEquals("en", WorkoutMirror.language("de", "en"));
        assertEquals("he", WorkoutMirror.language(null, "he"));
        assertEquals("en", WorkoutMirror.language("", "en"));
        assertTrue(WorkoutMirror.rtl("he"));
        assertFalse(WorkoutMirror.rtl("en"));
        assertFalse("French reads left to right", WorkoutMirror.rtl("fr"));
    }

    @Test
    public void theJsonPlanCarriesFrench() throws Exception {
        org.json.JSONObject step = new org.json.JSONObject()
            .put("setId", "b1")
            .put("exercise", new org.json.JSONObject().put("he", "לחיצת חזה").put("en", "Bench Press").put("fr", "Développé couché"))
            .put("weightLabel", new org.json.JSONObject().put("he", "82.5 ק״ג").put("en", "82.5 kg").put("fr", "82,5 kg"))
            .put("weightKg", 82.5)
            .put("reps", 8);
        org.json.JSONObject old = new org.json.JSONObject()
            .put("setId", "c1")
            .put("exercise", new org.json.JSONObject().put("he", "כפיפת מרפקים").put("en", "Curl"))
            .put("weightLabel", new org.json.JSONObject().put("he", "12.5 ק״ג").put("en", "12.5 kg"));
        org.json.JSONObject o = new org.json.JSONObject()
            .put("sessionId", "s")
            .put("locale", "fr")
            .put("watchLanguage", "fr")
            .put("steps", new org.json.JSONArray().put(step).put(old));
        WorkoutMirror.Plan p = WorkoutSessionJson.plan(o);
        assertNotNull(p);
        assertEquals("fr", p.locale);
        assertEquals("fr", p.watchLanguage);
        assertEquals("Développé couché", p.steps.get(0).exercise.get("fr"));
        assertEquals("82,5 kg", p.steps.get(0).weightLabel.get("fr"));
        assertEquals("82.5 kg", p.steps.get(0).weightLabel.get("en"));
        assertEquals("no fr from JS: the English", "Curl", p.steps.get(1).exercise.get("fr"));
        assertEquals("12.5 kg", p.steps.get(1).weightLabel.get("fr"));
        // the watch in English while the app is French; an unknown language is English
        p = WorkoutSessionJson.plan(o.put("watchLanguage", "en").put("locale", "de"));
        assertEquals("en", p.locale);
        assertEquals("en", p.watchLanguage);
        assertEquals("he", WorkoutSessionJson.plan(o.put("locale", "he")).locale);
    }
}
