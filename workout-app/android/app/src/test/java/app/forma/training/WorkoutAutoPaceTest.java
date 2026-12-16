package app.forma.training;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Stretch auto pace on the native side (docs/V3-CONTRACTS.md §14; V3-SPEC §5.4, §9.4 rule 7):
 * the mirror's pause / resume / setHold / autoEnd / autoStart, the watch's messages both ways,
 * the paused countdown of the display state and the quiet countdowns.
 */
public class WorkoutAutoPaceTest {

    static final long T0 = 5_000_000L;

    // ---- fixtures: a hip-flexor stretch right then left (10 s between sides, 15 s to the next
    // item), then one hamstring hold with no side -------------------------------------------------

    static WorkoutMirror.Step hold(String id, int ex, int setIndex, String he, String en, int setNo, int setCount, String side, int sec, int restAfter) {
        WorkoutMirror.Step s = WorkoutMirrorTest.step(id, ex, setIndex, en, setNo, setCount, "normal", null, null, restAfter);
        s.exercise = new WorkoutMirror.Text(he, en);
        s.durationSec = sec;
        s.side = side;
        s.pace = "auto";
        return s;
    }

    static WorkoutMirror.Plan stretch() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.plan(
            2,
            hold("a1", 0, 0, "מותח כופף ירך", "Hip flexor stretch", 1, 2, "right", 30, 10),
            hold("a2", 0, 1, "מותח כופף ירך", "Hip flexor stretch", 2, 2, "left", 30, 15),
            hold("b1", 1, 0, "מתיחת ירך אחורית", "Hamstring stretch", 1, 1, null, 45, 0)
        );
        p.activityKind = "stretch";
        p.steps.get(1).cueAt = new int[] {5};
        return p;
    }

    static WorkoutMirror started(WorkoutMirror.Plan p) {
        WorkoutMirror m = new WorkoutMirror();
        WorkoutMirror.Snapshot s = WorkoutMirrorTest.ready(p, 0, 0, T0);
        s.pace = "auto";
        assertTrue(m.start(p, s));
        return m;
    }

    static WorkoutMirror.Command press(WorkoutMirror m, String c, Double v, String id, long at) {
        return m.press(c, v, id, null, null, false, at, WorkoutMirror.SRC_WATCH);
    }

    /** a1's hold under way since T0 + 1 s. */
    static WorkoutMirror holding() {
        WorkoutMirror m = started(stretch());
        assertNotNull(press(m, WorkoutMirror.C_LOG, null, "a1", T0 + 1_000L));
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        assertEquals(T0 + 1_000L, m.state().phaseStartedAt);
        return m;
    }

    // ---- the mirror ----------------------------------------------------------------------------

    @Test
    public void pauseAndResumeMoveTheHoldAndTheAutoEndLogsExactlyTheTarget() {
        WorkoutMirror m = holding();
        assertTrue(WorkoutMirror.isCommand(WorkoutMirror.C_PAUSE));
        press(m, WorkoutMirror.C_PAUSE, null, null, T0 + 11_000L);
        assertEquals(Long.valueOf(T0 + 11_000L), m.state().pausedAt);
        // a second pause changes nothing (still queued for JS)
        long rev = m.state().rev;
        assertNotNull(press(m, WorkoutMirror.C_PAUSE, null, null, T0 + 12_000L));
        assertEquals(rev, m.state().rev);
        // the hold's edge never fires while paused
        assertNull(m.autoDue(WorkoutMirror.C_AUTO_END, "a1"));
        press(m, WorkoutMirror.C_AUTO_END, null, "a1", T0 + 40_000L);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);

        press(m, WorkoutMirror.C_RESUME, null, null, T0 + 41_000L);
        assertNull(m.state().pausedAt);
        assertEquals("moved by 30 s", T0 + 31_000L, m.state().phaseStartedAt);
        assertEquals(Long.valueOf(T0 + 61_000L), m.autoDue(WorkoutMirror.C_AUTO_END, "a1"));

        // the watch's ae arrives 1.7 s late: the command (and JS's AUTO) counts at the due time
        WorkoutMirror.Command ae = press(m, WorkoutMirror.C_AUTO_END, null, "a1", T0 + 62_700L);
        assertEquals(T0 + 61_000L, ae.at);
        WorkoutMirror.Snapshot s = m.state();
        assertEquals(WorkoutMirror.REST, s.phase);
        assertEquals(Integer.valueOf(30), s.logged.durationSec);
        assertEquals("a1", s.logged.setId);
        assertEquals("the side switch countdown", Integer.valueOf(10), s.restSec);
        assertEquals(Long.valueOf(T0 + 71_000L), s.restEndsAt);
        assertEquals("a2", m.currentStep().setId);
        // machine.ts autoEdge -> tap -> logNow: the edge is a log at its due time, so lastLogAt and
        // the undo entry name a1 there too (the 2 s LOG guard covers a Skip pressed right after it)
        assertEquals(Long.valueOf(T0 + 61_000L), s.lastLogAt);
        assertEquals("a1", m.undoSetId());
        // idempotent: the same edge again (the phone advanced first) is a no-op
        long r2 = m.state().rev;
        press(m, WorkoutMirror.C_AUTO_END, null, "a1", T0 + 63_000L);
        assertEquals(r2, m.state().rev);
    }

    @Test
    public void autoStartBeginsTheNextHoldAtTheCountdownsEnd() {
        WorkoutMirror m = holding();
        press(m, WorkoutMirror.C_AUTO_END, null, "a1", T0 + 31_000L);
        assertEquals(WorkoutMirror.REST, m.state().phase);
        // an edge for another set, or the wrong edge, does nothing
        press(m, WorkoutMirror.C_AUTO_START, null, "b1", T0 + 42_000L);
        press(m, WorkoutMirror.C_AUTO_END, null, "a2", T0 + 42_000L);
        assertEquals(WorkoutMirror.REST, m.state().phase);
        WorkoutMirror.Command as = press(m, WorkoutMirror.C_AUTO_START, null, "a2", T0 + 41_800L);
        assertEquals(T0 + 41_000L, as.at);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        assertEquals(T0 + 41_000L, m.state().phaseStartedAt);
        assertEquals("a2", m.currentStep().setId);
        assertNull(m.state().restEndsAt);
        // the left hold ends; 15 s to the next item; then its 45 s hold; then DONE
        press(m, WorkoutMirror.C_AUTO_END, null, "a2", T0 + 71_000L);
        assertEquals(Integer.valueOf(15), m.state().restSec);
        press(m, WorkoutMirror.C_AUTO_START, null, "b1", T0 + 86_000L);
        press(m, WorkoutMirror.C_AUTO_END, null, "b1", T0 + 131_000L);
        assertEquals(WorkoutMirror.DONE, m.state().phase);
        assertEquals(3, m.state().setsDone);
    }

    @Test
    public void pauseInTheCountdownFreezesItAndResumeMovesItsEnd() {
        WorkoutMirror m = holding();
        press(m, WorkoutMirror.C_AUTO_END, null, "a1", T0 + 31_000L);
        press(m, WorkoutMirror.C_PAUSE, null, null, T0 + 35_000L);
        assertNull(m.autoDue(WorkoutMirror.C_AUTO_START, "a2"));
        press(m, WorkoutMirror.C_AUTO_START, null, "a2", T0 + 41_500L);
        assertEquals("no start while paused", WorkoutMirror.REST, m.state().phase);
        // the display state: still REST, 6 s left, also long after the old end
        WorkoutLiveView v = WorkoutLiveView.of(m, T0 + 90_000L);
        assertEquals(WorkoutLiveView.REST, v.state);
        assertTrue(v.paused);
        assertTrue(v.auto);
        assertEquals(Long.valueOf(6_000L), v.restLeftMs);
        press(m, WorkoutMirror.C_RESUME, null, null, T0 + 95_000L);
        assertEquals(Long.valueOf(T0 + 101_000L), m.state().restEndsAt);
        assertEquals(T0 + 91_000L, m.state().phaseStartedAt);
        WorkoutLiveView after = WorkoutLiveView.of(m, T0 + 96_000L);
        assertFalse(after.paused);
        assertEquals(Long.valueOf(5_000L), after.restLeftMs);
    }

    @Test
    public void setHoldIsAbsoluteAndBoundToTheCursorSet() {
        WorkoutMirror m = holding();
        press(m, WorkoutMirror.C_SET_HOLD, 40.0, "a1", T0 + 5_000L);
        assertEquals(Integer.valueOf(40), m.state().holdSec);
        assertEquals(Long.valueOf(T0 + 41_000L), m.autoDue(WorkoutMirror.C_AUTO_END, "a1"));
        long rev = m.state().rev;
        press(m, WorkoutMirror.C_SET_HOLD, 40.0, "a1", T0 + 6_000L); // the same total: nothing
        press(m, WorkoutMirror.C_SET_HOLD, 70.0, "a2", T0 + 6_000L); // another set: nothing
        press(m, WorkoutMirror.C_SET_HOLD, 70.0, null, T0 + 6_000L); // no set: nothing
        assertEquals(rev, m.state().rev);
        // the hold logs its new target; the next hold starts from its own plan
        press(m, WorkoutMirror.C_AUTO_END, null, "a1", T0 + 45_000L);
        assertEquals(Integer.valueOf(40), m.state().logged.durationSec);
        assertNull(m.state().holdSec);
        // in a countdown it sets the countdown's length from its start
        press(m, WorkoutMirror.C_SET_HOLD, 20.0, "a2", T0 + 44_000L);
        assertEquals(Integer.valueOf(20), m.state().restSec);
        assertEquals(Long.valueOf(T0 + 61_000L), m.state().restEndsAt);
        assertNull(m.state().holdSec);
    }

    @Test
    public void autoPaceCommandsDoNothingAtManualPace() {
        WorkoutMirror.Plan p = stretch();
        for (WorkoutMirror.Step s : p.steps) s.pace = "manual";
        WorkoutMirror m = new WorkoutMirror();
        assertTrue(m.start(p, WorkoutMirrorTest.ready(p, 0, 0, T0)));
        press(m, WorkoutMirror.C_LOG, null, "a1", T0 + 1_000L);
        long rev = m.state().rev;
        assertNotNull("queued for JS all the same", press(m, WorkoutMirror.C_PAUSE, null, null, T0 + 2_000L));
        press(m, WorkoutMirror.C_SET_HOLD, 40.0, "a1", T0 + 3_000L);
        press(m, WorkoutMirror.C_AUTO_END, null, "a1", T0 + 40_000L);
        assertEquals(rev, m.state().rev);
        assertNull(m.state().pausedAt);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        // a step without its own pace follows the snapshot's
        WorkoutMirror.Step bare = hold("x", 0, 0, "x", "x", 1, 1, null, 30, 0);
        bare.pace = null;
        WorkoutMirror.Snapshot snap = new WorkoutMirror.Snapshot();
        assertFalse(WorkoutMirror.auto(snap, bare));
        snap.pace = "auto";
        assertTrue(WorkoutMirror.auto(snap, bare));
        bare.durationSec = null;
        assertFalse("a hold needs a target", WorkoutMirror.auto(snap, bare));
    }

    @Test
    public void skipWhilePausedCountsTheHoldUpToThePause() {
        WorkoutMirror m = holding();
        press(m, WorkoutMirror.C_PAUSE, null, null, T0 + 13_000L);
        press(m, WorkoutMirror.C_LOG, null, "a1", T0 + 60_000L);
        WorkoutMirror.Snapshot s = m.state();
        assertEquals(WorkoutMirror.REST, s.phase);
        assertEquals("12 s held, not 59", Integer.valueOf(12), s.logged.durationSec);
        assertNull("the countdown runs", s.pausedAt);
        assertEquals(Long.valueOf(T0 + 70_000L), s.restEndsAt);
        // Skip in the countdown starts the next hold now (a timed LOG), unpaused
        press(m, WorkoutMirror.C_PAUSE, null, null, T0 + 63_000L);
        press(m, WorkoutMirror.C_LOG, null, "a2", T0 + 64_000L);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        assertNull(m.state().pausedAt);
        assertEquals(T0 + 64_000L, m.state().phaseStartedAt);
    }

    @Test
    public void theCardsSkipKeepsTheTwoSecondGuardInAnAutoHold() {
        // 3.0.1 left auto pace as it was: the card's Skip is not the start-then-done cycle, so the
        // 3 s set guard does not apply to it (machine.ts LOG row 4, isAutoSet).
        WorkoutMirror m = holding();
        m.press(WorkoutMirror.C_LOG, null, "a1", null, null, false, T0 + 1_000L + WorkoutMirror.LOG_GUARD_MS - 1, WorkoutMirror.SRC_NOTIFICATION);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        m.press(WorkoutMirror.C_LOG, null, "a1", null, null, false, T0 + 1_000L + WorkoutMirror.LOG_GUARD_MS, WorkoutMirror.SRC_NOTIFICATION);
        WorkoutMirror.Snapshot s = m.state();
        assertEquals(WorkoutMirror.REST, s.phase);
        assertEquals("a1", s.logged.setId);
        assertEquals(Integer.valueOf(2), s.logged.durationSec);
        assertEquals("a2", m.currentStep().setId);
    }

    @Test
    public void undoAfterAnAutoEndReturnsToTheHold() {
        WorkoutMirror m = holding();
        press(m, WorkoutMirror.C_AUTO_END, null, "a1", T0 + 31_000L);
        assertTrue(m.canUndo());
        press(m, WorkoutMirror.C_UNDO, null, null, T0 + 33_000L);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        assertEquals("a1", m.currentStep().setId);
        // as machine.ts: paused at the moment the hold ended, so it does not end again at once
        assertEquals(Long.valueOf(T0 + 31_000L), m.state().pausedAt);
        assertNull(m.autoDue(WorkoutMirror.C_AUTO_END, "a1"));
        press(m, WorkoutMirror.C_RESUME, null, null, T0 + 40_000L);
        assertEquals(Long.valueOf(T0 + 40_000L), m.autoDue(WorkoutMirror.C_AUTO_END, "a1"));
    }

    @Test
    public void rebuildReplaysTheAutoCommandsOnANewerSnapshot() {
        WorkoutMirror m = holding();
        press(m, WorkoutMirror.C_PAUSE, null, null, T0 + 5_000L);
        press(m, WorkoutMirror.C_RESUME, null, null, T0 + 9_000L);
        press(m, WorkoutMirror.C_SET_HOLD, 50.0, "a1", T0 + 10_000L);
        // JS answers with a snapshot that has seen none of them: the replay gives the same state
        WorkoutMirror.Snapshot js = m.jsSnapshot().copy();
        js.rev += 1;
        js.updatedAt = T0 + 10_500L;
        assertTrue(m.update(js));
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        assertEquals(T0 + 5_000L, m.state().phaseStartedAt);
        assertEquals(Integer.valueOf(50), m.state().holdSec);
        assertEquals(Long.valueOf(T0 + 55_000L), m.autoDue(WorkoutMirror.C_AUTO_END, "a1"));
    }

    // ---- V3-SPEC §9.4 rule 7: two quick UP presses on the watch -----------------------------------

    static WorkoutWatch.Message cmd(Object... kv) {
        Map<String, Object> m = new HashMap<>();
        m.put("t", "cmd");
        m.put("p", 1);
        for (int k = 0; k < kv.length; k += 2) m.put((String) kv[k], kv[k + 1]);
        return WorkoutWatch.parse(m);
    }

    /** GarminLink.onWatchMessage's path for a set-bound command: dedupe, sk → set id, pressFor, the mirror. */
    static final class Link {
        WorkoutWatch.Message last;
        long lastAt;
        int dropped;

        void deliver(WorkoutMirror m, WorkoutWatch.Message msg, long now) {
            assertNotNull(msg);
            if (GarminLink.isDuplicate(last, lastAt, msg, now)) {
                dropped++;
                return;
            }
            last = msg;
            lastAt = now;
            String id = msg.sk != null ? WorkoutWatch.setIdForStepKey(m.plan(), msg.sk) : null;
            if (msg.sk != null && id == null) return;
            GarminLink.Press p = GarminLink.pressFor(msg);
            m.press(p.c, p.v, id, p.r, null, false, T0 + now, WorkoutMirror.SRC_WATCH, msg.ph);
        }
    }

    @Test
    public void aCountdownsPlusTenThatArrivesAfterTheAutoStartLeavesTheHoldAlone() {
        WorkoutMirror m = holding();
        Link link = new Link();
        link.deliver(m, cmd("c", "ae", "sk", 0, "rv", 2), 31_000L); // a1 logged: the 10 s countdown before a2
        assertEquals(WorkoutMirror.REST, m.state().phase);
        // the phone auto-starts a2's hold; the watch's +10 s for the countdown (10 + 10 = 20 s) was on its way
        link.deliver(m, cmd("c", "as", "sk", 1, "rv", 3), 41_000L);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        long rev = m.state().rev;
        int queued = m.log().size();
        link.deliver(m, cmd("c", "hold", "v", 20, "sk", 1, "rv", 3, "ph", "r"), 41_200L);
        assertEquals("queued for JS all the same", queued + 1, m.log().size());
        assertEquals(WorkoutMirror.PH_COUNTDOWN, m.log().get(m.log().size() - 1).ph);
        assertEquals("the hold keeps its 30 s", rev, m.state().rev);
        assertNull(m.state().holdSec);
        // the same total meant for the hold applies
        link.deliver(m, cmd("c", "hold", "v", 40, "sk", 1, "rv", 4, "ph", "w"), 42_000L);
        assertEquals(Integer.valueOf(40), m.state().holdSec);
        // and an older watch (no ph) keeps today's rule: the phase the cursor is in
        link.deliver(m, cmd("c", "hold", "v", 50, "sk", 1, "rv", 5), 43_000L);
        assertEquals(Integer.valueOf(50), m.state().holdSec);
        // the other way round: the watch rolled into b1's hold on its own (nrs / nd) while the phone
        // is still in the countdown before it; that hold's +10 s does not stretch the countdown
        link.deliver(m, cmd("c", "ae", "sk", 1, "rv", 6), 92_000L);
        assertEquals(WorkoutMirror.REST, m.state().phase);
        assertEquals("b1", m.currentStep().setId);
        Long ends = m.state().restEndsAt;
        link.deliver(m, cmd("c", "hold", "v", 55, "sk", 100, "rv", 7, "ph", "w"), 92_500L);
        assertEquals(ends, m.state().restEndsAt);
        assertNull(m.state().holdSec);
        link.deliver(m, cmd("c", "hold", "v", 25, "sk", 100, "rv", 8, "ph", "r"), 93_000L);
        assertEquals(Integer.valueOf(25), m.state().restSec);
    }

    @Test
    public void twoQuickUpPressesBothApplyAndTheRepeatIsDropped() {
        WorkoutMirror m = holding();
        Link link = new Link();
        int queued = m.log().size();
        // two UP presses within 1.5 s, as V3-SPEC §9.4 rule 7 writes them: hold 50, then hold 60
        link.deliver(m, cmd("c", "hold", "v", 50, "sk", 0, "rv", 7), 10_000L);
        link.deliver(m, cmd("c", "hold", "v", 60, "sk", 0, "rv", 7), 10_600L);
        assertEquals(0, link.dropped);
        assertEquals(queued + 2, m.log().size());
        assertEquals(Integer.valueOf(60), m.state().holdSec);
        // a third message, the same hold 60 within 1.5 s (a resend): dropped, nothing changes
        long rev = m.state().rev;
        link.deliver(m, cmd("c", "hold", "v", 60.0, "sk", 0, "rv", 7), 11_100L);
        assertEquals(1, link.dropped);
        assertEquals(queued + 2, m.log().size());
        assertEquals(rev, m.state().rev);
        assertEquals(Integer.valueOf(60), m.state().holdSec);
        // and the edge follows the new target
        link.deliver(m, cmd("c", "ae", "sk", 0, "rv", 8), 62_000L);
        assertEquals(Integer.valueOf(60), m.state().logged.durationSec);
        // a stale watch's edge for the hold already done drops on the mirror's set rule
        link.deliver(m, cmd("c", "ae", "sk", 0, "rv", 9), 63_000L);
        assertEquals(WorkoutMirror.REST, m.state().phase);
        // as {sk: 1} starts the left hold; an unknown sk is dropped before the mirror
        int before = m.log().size();
        link.deliver(m, cmd("c", "as", "sk", 999, "rv", 9), 64_000L);
        assertEquals(before, m.log().size());
        link.deliver(m, cmd("c", "as", "sk", 1, "rv", 10), 72_000L);
        assertEquals(WorkoutMirror.WORKING, m.state().phase);
        assertEquals("a2", m.currentStep().setId);
        // pause and resume carry no set
        link.deliver(m, cmd("c", "pause", "rv", 11), 80_000L);
        assertNotNull(m.state().pausedAt);
        link.deliver(m, cmd("c", "resume", "rv", 12), 85_000L);
        assertNull(m.state().pausedAt);
    }

    @Test
    public void theWatchsAutoCommandsParse() {
        WorkoutWatch.Message p = cmd("c", "pause", "rv", 3);
        assertEquals(WorkoutMirror.C_PAUSE, p.c);
        assertEquals(WorkoutMirror.C_RESUME, cmd("c", "resume", "rv", 3).c);
        WorkoutWatch.Message h = cmd("c", "hold", "v", 49.6, "sk", 304, "rv", 3);
        assertEquals(WorkoutMirror.C_SET_HOLD, h.c);
        assertEquals(Double.valueOf(50.0), h.v);
        assertEquals(Integer.valueOf(304), h.sk);
        assertNull("no phase key from an older watch", h.ph);
        assertEquals(WorkoutMirror.PH_HOLD, cmd("c", "hold", "v", 50, "sk", 304, "rv", 3, "ph", "w").ph);
        assertEquals(WorkoutMirror.PH_COUNTDOWN, cmd("c", "hold", "v", 50, "sk", 304, "rv", 3, "ph", "r").ph);
        assertNull("an unknown phase reads as absent", cmd("c", "hold", "v", 50, "sk", 304, "rv", 3, "ph", "x").ph);
        assertFalse("another phase is another command", h.sameAs(cmd("c", "hold", "v", 50, "sk", 304, "rv", 3, "ph", "r")));
        assertNull("hold needs its set", cmd("c", "hold", "v", 50, "rv", 3));
        assertNull("and a total ≥ 1 s", cmd("c", "hold", "v", 0, "sk", 304, "rv", 3));
        WorkoutWatch.Message ae = cmd("c", "ae", "sk", 304, "rv", 3);
        assertEquals(WorkoutMirror.C_AUTO_END, ae.c);
        assertEquals(Integer.valueOf(304), ae.sk);
        assertEquals("§5.4 has the sk in v", Integer.valueOf(201), cmd("c", "as", "v", 201, "rv", 3).sk);
        assertEquals(WorkoutMirror.C_AUTO_START, cmd("c", "as", "sk", 201, "rv", 3).c);
        assertNull(cmd("c", "ae", "rv", 3));
        // pressFor: hold carries the total as v, nreps as r, the edges nothing
        GarminLink.Press hp = GarminLink.pressFor(h);
        assertEquals(WorkoutMirror.C_SET_HOLD, hp.c);
        assertEquals(Double.valueOf(50.0), hp.v);
        assertNull(hp.r);
        GarminLink.Press np = GarminLink.pressFor(cmd("c", "nreps", "v", 9, "sk", 3, "rv", 3));
        assertEquals(WorkoutMirror.C_NEXT, np.c);
        assertNull(np.v);
        assertEquals(Double.valueOf(9.0), np.r);
        assertEquals(WorkoutMirror.C_AUTO_END, GarminLink.pressFor(ae).c);
        assertEquals(WorkoutMirror.C_LOG, GarminLink.pressFor(cmd("c", "log", "sk", 3, "rv", 3)).c);
    }

    // ---- phone → watch -------------------------------------------------------------------------

    @Test
    public void theHoldStateCarriesTheAutoKeys() {
        WorkoutMirror m = holding();
        press(m, WorkoutMirror.C_SET_HOLD, 40.0, "a1", T0 + 2_000L);
        Map<String, Object> st = WorkoutWatch.state(m.plan(), m.state(), T0 + 11_000L, 5);
        assertEquals(1, st.get("au"));
        assertEquals("r", st.get("lr"));
        assertEquals("the target, +10 s included", 40, st.get("d"));
        assertEquals(10, st.get("el"));
        assertEquals(1, st.get("sw"));
        assertEquals("l", st.get("nlr"));
        assertEquals(10, st.get("nrs"));
        assertEquals("Hip flexor stretch · 30s", st.get("nx"));
        assertEquals(0, st.get("sk"));
        assertEquals("stretch", st.get("ak"));
        assertFalse(st.containsKey("pz"));
        assertFalse("a1 has no cues", st.containsKey("cu"));
        // paused: el frozen at the pause
        press(m, WorkoutMirror.C_PAUSE, null, null, T0 + 11_000L);
        Map<String, Object> pz = WorkoutWatch.state(m.plan(), m.state(), T0 + 50_000L, 6);
        assertEquals(1, pz.get("pz"));
        assertEquals(10, pz.get("el"));
    }

    @Test
    public void theCountdownStateNamesTheSwitchAndTheNextHold() {
        WorkoutMirror m = holding();
        press(m, WorkoutMirror.C_AUTO_END, null, "a1", T0 + 31_000L);
        Map<String, Object> st = WorkoutWatch.state(m.plan(), m.state(), T0 + 34_000L, 5);
        assertEquals("rest", st.get("ph"));
        assertEquals(1, st.get("au"));
        assertEquals(1, st.get("sw"));
        assertEquals("l", st.get("lr"));
        assertEquals(30, st.get("nd"));
        assertEquals(7, st.get("rl"));
        assertEquals(Arrays.asList(5), st.get("cu"));
        assertEquals(1, st.get("sk"));
        press(m, WorkoutMirror.C_PAUSE, null, null, T0 + 35_000L);
        Map<String, Object> pz = WorkoutWatch.state(m.plan(), m.state(), T0 + 80_000L, 6);
        assertEquals(6, pz.get("rl"));
        assertEquals(4, pz.get("el"));
        // into the next item: no switch, no side
        press(m, WorkoutMirror.C_RESUME, null, null, T0 + 36_000L);
        press(m, WorkoutMirror.C_AUTO_START, null, "a2", T0 + 42_000L);
        Map<String, Object> left = WorkoutWatch.state(m.plan(), m.state(), T0 + 43_000L, 7);
        assertFalse("the next hold is another item", left.containsKey("sw"));
        assertFalse(left.containsKey("nlr"));
        assertEquals(15, left.get("nrs"));
        press(m, WorkoutMirror.C_AUTO_END, null, "a2", T0 + 80_000L);
        Map<String, Object> next = WorkoutWatch.state(m.plan(), m.state(), T0 + 80_000L, 8);
        assertFalse(next.containsKey("sw"));
        assertFalse(next.containsKey("lr"));
        assertEquals(45, next.get("nd"));
    }

    @Test
    public void aManualSessionSendsNoAutoKeys() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        WorkoutMirror m = new WorkoutMirror();
        assertTrue(m.start(p, WorkoutMirrorTest.ready(p, 0, 0, T0)));
        Map<String, Object> st = WorkoutWatch.state(m.plan(), m.state(), T0, 1);
        for (String k : new String[] {"au", "lr", "cu", "pz", "sw", "nlr", "nd", "nrs"}) assertFalse(k, st.containsKey(k));
        assertNull(WorkoutWatch.sideKey(null));
        assertEquals("l", WorkoutWatch.sideKey("left"));
        assertEquals("r", WorkoutWatch.sideKey("right"));
    }

    // ---- JSON from JS --------------------------------------------------------------------------

    @Test
    public void theStepAndSnapshotFieldsParse() throws Exception {
        JSONObject step = new JSONObject()
            .put("setId", "a1")
            .put("exercise", new JSONObject().put("he", "מותח").put("en", "Stretch"))
            .put("durationSec", 30)
            .put("side", "left")
            .put("pace", "auto")
            .put("cueAt", new JSONArray().put(5).put(0).put("x").put(12.4));
        JSONObject plan = new JSONObject().put("sessionId", "s").put("activityKind", "stretch").put("steps", new JSONArray().put(step).put(new JSONObject().put("setId", "b").put("side", "up").put("pace", "fast")));
        WorkoutMirror.Plan p = WorkoutSessionJson.plan(plan);
        WorkoutMirror.Step a = p.steps.get(0);
        assertEquals("left", a.side);
        assertEquals("auto", a.pace);
        assertEquals(2, a.cueAt.length);
        assertEquals(5, a.cueAt[0]);
        assertEquals(12, a.cueAt[1]);
        assertNull(p.steps.get(1).side);
        assertNull(p.steps.get(1).pace);
        assertNull(p.steps.get(1).cueAt);
        assertEquals("stretch", p.activityKind);
        assertEquals(0, p.restDisplay); // 3.2.0: absent → 0, not sent
        assertNull(p.watchFields); // absent → not sent
        WorkoutMirror.Plan q = WorkoutSessionJson.plan(new JSONObject().put("sessionId", "s").put("restDisplay", 7).put("watchFields", new JSONArray().put(4).put(99).put(4).put(2)));
        assertEquals(3, q.restDisplay); // two bits only
        assertArrayEquals(new int[] {4, 2}, q.watchFields); // unknown and repeated codes dropped
        assertArrayEquals(new int[0], WorkoutSessionJson.plan(new JSONObject().put("sessionId", "s").put("watchFields", new JSONArray())).watchFields);
        WorkoutMirror.Snapshot s = WorkoutSessionJson.snapshot(new JSONObject().put("phase", "working").put("phaseStartedAt", T0).put("holdSec", 40).put("pausedAt", T0 + 3).put("pace", "auto"));
        assertEquals(Integer.valueOf(40), s.holdSec);
        assertEquals(Long.valueOf(T0 + 3), s.pausedAt);
        assertNull(WorkoutSessionJson.snapshot(new JSONObject().put("phase", "working").put("holdSec", 0)).holdSec);
        // the queued commands keep their set id and total through a restart
        WorkoutMirror.Command c = new WorkoutMirror.Command(WorkoutMirror.C_SET_HOLD, 50.0, "a1", null, null, false, T0, 4, WorkoutMirror.SRC_WATCH);
        List<WorkoutMirror.Command> back = WorkoutSessionJson.commands(WorkoutSessionJson.commands(Arrays.asList(c)));
        assertEquals(1, back.size());
        assertEquals(WorkoutMirror.C_SET_HOLD, back.get(0).c);
        assertEquals("a1", back.get(0).id);
        assertEquals(Double.valueOf(50.0), back.get(0).v);
        assertNull(back.get(0).ph);
        WorkoutMirror.Command phased = new WorkoutMirror.Command(WorkoutMirror.C_SET_HOLD, 50.0, "a1", null, null, false, T0, 5, WorkoutMirror.SRC_WATCH, "r");
        assertEquals("r", WorkoutSessionJson.command(phased).optString("ph"));
        assertEquals("r", WorkoutSessionJson.commands(WorkoutSessionJson.commands(Arrays.asList(phased))).get(0).ph);
    }

    // ---- the card (V3-CONTRACTS §14.4) ------------------------------------------------------------

    static WorkoutCopy.Card card(WorkoutMirror m, long now, String locale) {
        WorkoutCopy copy = new WorkoutCopy("he".equals(locale) ? WorkoutBidiTest.HE : WorkoutBidiTest.EN, locale);
        return copy.card(WorkoutLiveView.of(m, now), false, false);
    }

    @Test
    public void theHoldCardNamesTheItemTheSideAndWhatComesNext() {
        WorkoutMirror m = holding();
        WorkoutCopy.Card c = card(m, T0 + 11_000L, "he");
        assertEquals(WorkoutCopy.TONE_HOLD, c.tone);
        assertEquals("מותח כופף ירך · ימין", c.title);
        assertEquals("הבא: שמאל", c.text);
        assertEquals("collapsed: the side first", "ימין · מותח כופף ירך", c.cTitle);
        assertEquals("הבא: שמאל", c.cText);
        assertEquals("פריט 1/2 · 0/3 החזקות", c.sub);
        assertEquals(Long.valueOf(T0 + 31_000L), c.heroChronoAt);
        assertTrue(c.heroCountDown);
        assertNull(c.chip);
        assertEquals(30, c.progressMax);
        assertEquals(10, c.progress);
        assertEquals(2, c.actions.size());
        WorkoutCopy.Action pause = c.actions.get(0);
        assertEquals(WorkoutCopy.K_PAUSE, pause.kind);
        assertEquals("השהיה", pause.label);
        assertEquals(WorkoutMirror.C_PAUSE, pause.c);
        assertEquals(WorkoutCopy.REQ_PAUSE, pause.req);
        WorkoutCopy.Action skip = c.actions.get(1);
        assertEquals("דילוג", skip.label);
        assertEquals(WorkoutMirror.C_LOG, skip.c);
        assertEquals("a1", skip.id);
        assertEquals(WorkoutCopy.REQ_SKIP, skip.req);
        assertEquals("השהיה", c.pill.label);
        assertEquals(WorkoutCopy.REQ_PILL, c.pill.req);
        WorkoutCopy.Card en = card(m, T0 + 11_000L, "en");
        assertEquals("Hip flexor stretch · Right", en.title);
        assertEquals("Next: Left", en.text);
        assertEquals("Pause", en.actions.get(0).label);
        assertEquals("Skip", en.actions.get(1).label);
        assertEquals("Item 1/2 · 0/3 holds", en.sub);
        // +10 s on the watch moves the hero's end
        press(m, WorkoutMirror.C_SET_HOLD, 40.0, "a1", T0 + 12_000L);
        assertEquals(Long.valueOf(T0 + 41_000L), card(m, T0 + 12_000L, "he").heroChronoAt);
    }

    @Test
    public void aPausedHoldShowsTheFrozenTimeAndResume() {
        WorkoutMirror m = holding();
        press(m, WorkoutMirror.C_PAUSE, null, null, T0 + 11_000L);
        WorkoutCopy.Card c = card(m, T0 + 50_000L, "he");
        assertEquals(WorkoutCopy.TONE_PAUSE, c.tone);
        assertEquals("בהשהיה · הבא: שמאל", c.text);
        assertEquals("0:20", c.chip);
        assertNull("no running chronometer in the header", c.whenAt);
        assertEquals(WorkoutCopy.K_RESUME, c.actions.get(0).kind);
        assertEquals("המשך", c.actions.get(0).label);
        assertEquals(WorkoutMirror.C_RESUME, c.actions.get(0).c);
        assertEquals("המשך", c.pill.label);
        assertEquals(WorkoutMirror.C_LOG, c.actions.get(1).c);
        assertEquals("Paused · Next: Left", card(m, T0 + 50_000L, "en").text);
    }

    @Test
    public void theCountdownIsASideSwitchOrTheNextItemWithNoRestActions() {
        WorkoutMirror m = holding();
        press(m, WorkoutMirror.C_AUTO_END, null, "a1", T0 + 31_000L);
        WorkoutCopy.Card c = card(m, T0 + 34_000L, "he");
        assertEquals(WorkoutCopy.TONE_REST, c.tone);
        assertEquals("החלפת צד · שמאל", c.title);
        assertEquals("מותח כופף ירך · 0:30", c.text);
        assertEquals(Long.valueOf(T0 + 41_000L), c.heroChronoAt);
        assertEquals(2, c.actions.size());
        for (WorkoutCopy.Action a : c.actions) assertFalse("no +30 s, no reps", WorkoutCopy.K_MORE.equals(a.kind) || WorkoutCopy.K_REPS.equals(a.kind));
        assertEquals("a2", c.actions.get(1).id);
        assertEquals("Switch sides · Left", card(m, T0 + 34_000L, "en").title);
        // paused: the frozen seconds left
        press(m, WorkoutMirror.C_PAUSE, null, null, T0 + 35_000L);
        WorkoutCopy.Card p = card(m, T0 + 99_000L, "he");
        assertEquals("0:06", p.chip);
        assertEquals("בהשהיה · מותח כופף ירך · 0:30", p.text);
        assertEquals(WorkoutCopy.TONE_PAUSE, p.tone);
        // the left hold: the last of this item, the next is another item
        press(m, WorkoutMirror.C_RESUME, null, null, T0 + 36_000L);
        press(m, WorkoutMirror.C_AUTO_START, null, "a2", T0 + 42_000L);
        assertEquals("הבא: מתיחת ירך אחורית", card(m, T0 + 43_000L, "he").text);
        press(m, WorkoutMirror.C_AUTO_END, null, "a2", T0 + 72_000L);
        WorkoutCopy.Card n = card(m, T0 + 73_000L, "he");
        assertEquals("הבא: מתיחת ירך אחורית", n.title);
        assertEquals("החזקה 0:45", n.text);
        assertEquals("Hold 0:45", card(m, T0 + 73_000L, "en").text);
        press(m, WorkoutMirror.C_AUTO_START, null, "b1", T0 + 87_000L);
        WorkoutCopy.Card last = card(m, T0 + 88_000L, "he");
        assertEquals("מתיחת ירך אחורית", last.title);
        assertEquals("החזקה אחרונה", last.text);
    }

    @Test
    public void aStrengthCardIsUnchanged() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        WorkoutMirror m = new WorkoutMirror();
        assertTrue(m.start(p, WorkoutMirrorTest.ready(p, 0, 0, T0)));
        WorkoutCopy.Card c = card(m, T0, "he");
        for (WorkoutCopy.Action a : c.actions) {
            assertFalse(WorkoutCopy.K_PAUSE.equals(a.kind));
            assertFalse(WorkoutCopy.K_SKIP.equals(a.kind));
        }
        assertTrue(c.sub.startsWith("תרגיל"));
    }

    // ---- the session: countdowns are quiet ---------------------------------------------------------

    WorkoutSessionTest.FakeHost h;

    @Before
    public void setUp() {
        WorkoutSession.resetForTest();
        h = new WorkoutSessionTest.FakeHost();
        WorkoutSession.testHost = h;
    }

    @After
    public void tearDown() {
        WorkoutSession.testHost = null;
        WorkoutSession.resetForTest();
    }

    static JSONObject stretchPlan(String pace) throws Exception {
        JSONArray steps = new JSONArray();
        String[] sides = {"right", "left"};
        for (int k = 0; k < 2; k++) {
            steps.put(new JSONObject()
                .put("setId", "a" + (k + 1))
                .put("exerciseIndex", 0)
                .put("setIndex", k)
                .put("exercise", new JSONObject().put("he", "מותח כופף ירך").put("en", "Hip flexor stretch"))
                .put("exerciseNo", 1)
                .put("exerciseCount", 1)
                .put("setNo", k + 1)
                .put("setCount", 2)
                .put("durationSec", 30)
                .put("restAfterSec", k == 0 ? 10 : 0)
                .put("side", sides[k])
                .put("pace", pace));
        }
        return new JSONObject().put("sessionId", "st").put("title", "T2").put("startedAt", T0 - 1_000L).put("locale", "he").put("watchLanguage", "he")
            .put("activityKind", "stretch").put("steps", steps).put("setsTotal", 2).put("exerciseCount", 1);
    }

    int alertsAtTheCountdownsEnd(String pace) throws Exception {
        assertTrue(WorkoutSession.start(null, stretchPlan(pace), new JSONObject().put("rev", 1).put("nativeSeq", 0).put("phase", "ready").put("stepIndex", 0).put("phaseStartedAt", h.now).put("setsTotal", 2).put("pace", pace)));
        h.now += 1_000L;
        WorkoutSession.pressFromCard(null, WorkoutMirror.C_LOG, null, "a1", null, null, false, null);
        h.now += 30_000L;
        WorkoutSession.pressFromCard(null, WorkoutMirror.C_LOG, null, "a1", null, null, false, null);
        h.now += 10_500L;
        h.forget();
        WorkoutSession.onAlarm(null, 0L);
        return h.alerts;
    }

    @Test
    public void anAutoPacedCountdownEndsWithoutAnAlert() throws Exception {
        assertEquals(0, alertsAtTheCountdownsEnd("auto"));
        assertTrue("the card still re-renders", h.calls.contains("card:classic"));
    }

    @Test
    public void aManualCountdownStillAlerts() throws Exception {
        assertEquals(1, alertsAtTheCountdownsEnd("manual"));
    }

    @Test
    public void aPausedCountdownArmsNoAlarmAndResumeArmsItsShiftedEnd() throws Exception {
        assertTrue(WorkoutSession.start(null, stretchPlan("auto"), new JSONObject().put("rev", 1).put("nativeSeq", 0).put("phase", "ready").put("stepIndex", 0).put("phaseStartedAt", h.now).put("setsTotal", 2).put("pace", "auto")));
        h.now += 1_000L;
        WorkoutSession.pressFromCard(null, WorkoutMirror.C_LOG, null, "a1", null, null, false, null);
        h.now += 30_000L;
        WorkoutSession.pressFromCard(null, WorkoutMirror.C_LOG, null, "a1", null, null, false, null);
        long end = h.now + 10_000L;
        assertEquals("the 10 s countdown arms its end", Long.valueOf(end), h.alarmAt);
        h.now += 4_000L;
        WorkoutSession.pressFromCard(null, WorkoutMirror.C_PAUSE, null, null, null, null, false, null);
        assertNull("paused: no end-of-rest alarm", h.alarmAt);
        h.now += 20_000L;
        WorkoutSession.pressFromCard(null, WorkoutMirror.C_RESUME, null, null, null, null, false, null);
        assertEquals("resumed: the end moves by the 20 s paused", Long.valueOf(end + 20_000L), h.alarmAt);
    }
}
