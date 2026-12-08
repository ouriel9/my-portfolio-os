package app.forma.training;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.util.HashMap;
import java.util.Map;
import org.junit.Test;

/** Watch protocol v1: the same expectations as toWatchState / watchCommandToNative in sessionPlan.test.ts. */
public class WorkoutWatchTest {

    static final long T0 = WorkoutMirrorTest.T0;

    @Test
    public void restStateMatchesToWatchState() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        m.press(WorkoutMirror.C_START, null, T0, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_FINISH, null, T0 + 30_000, WorkoutMirror.SRC_WATCH);
        Map<String, Object> w = WorkoutWatch.state(p, m.state(), T0 + 60_000, 7);
        assertEquals("state", w.get("t"));
        assertEquals(1, w.get("p"));
        assertEquals((int) ((T0 + 60_000) / 1000), w.get("ts"));
        assertEquals("rest", w.get("ph"));
        assertEquals("Bench", w.get("ex")); // watchLanguage en
        assertEquals(1, w.get("sn"));
        assertEquals(2, w.get("sc"));
        assertEquals(1, w.get("en"));
        assertEquals(2, w.get("ec"));
        assertEquals("80 kg", w.get("w"));
        assertEquals(8, w.get("r"));
        assertEquals(30, w.get("el"));
        assertEquals(1, w.get("sd"));
        assertEquals(4, w.get("st"));
        assertEquals(660, w.get("wt"));
        assertEquals(7, w.get("rv"));
        assertEquals(90, w.get("rl"));
        assertEquals("Bench · 80 kg × 8", w.get("nx"));
        for (Object v : w.values()) assertTrue(v instanceof Integer || v instanceof String);
    }

    @Test
    public void workingAndOvertimeAndDone() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        Map<String, Object> ready = WorkoutWatch.state(p, m.state(), T0 + 2_500, 1);
        assertEquals("ready", ready.get("ph"));
        assertEquals(2, ready.get("el")); // floor
        assertEquals("40 kg", ready.get("w"));
        assertFalse(ready.containsKey("rl"));
        assertFalse(ready.containsKey("nx"));

        m.press(WorkoutMirror.C_START, null, T0, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_FINISH, null, T0 + 30_000, WorkoutMirror.SRC_WATCH);
        Map<String, Object> over = WorkoutWatch.state(p, m.state(), T0 + 160_400, 2);
        assertEquals(-10, over.get("rl")); // overtime counts below zero, rounded

        WorkoutMirror.Snapshot s = m.state();
        s.pendingReps = null; // rest without logged reps → 0
        assertEquals(0, WorkoutWatch.state(p, s, T0 + 31_000, 2).get("r"));

        m.press(WorkoutMirror.C_END, null, T0 + 40_000, WorkoutMirror.SRC_WATCH);
        Map<String, Object> done = WorkoutWatch.state(p, m.state(), T0 + 41_000, 3);
        assertEquals("done", done.get("ph"));
        assertEquals("", done.get("ex"));
        assertEquals(2, done.get("en")); // snapshot exerciseNo
        assertEquals(0, done.get("sn"));
    }

    @Test
    public void durationNextLineAndHebrewLabels() {
        WorkoutMirror.Step plank = WorkoutMirrorTest.step("p1", 0, 0, "Plank", 1, 1, "normal", null, null, 0);
        plank.durationSec = 45;
        assertEquals("Plank · 45s", WorkoutWatch.nextLine(plank, "en"));
        WorkoutMirror.Step bench = WorkoutMirrorTest.step("b1", 0, 0, "Bench", 1, 1, "normal", 80.0, 8, 0);
        assertEquals("הBench · 80 ק״ג × 8", WorkoutWatch.nextLine(bench, "he"));
        WorkoutMirror.Step bodyweight = WorkoutMirrorTest.step("u1", 0, 0, "Pullup", 1, 1, "normal", null, null, 0);
        assertEquals("Pullup ·", WorkoutWatch.nextLine(bodyweight, "en"));
    }

    @Test
    public void watchTextCarriesNoBidiControls() {
        // Signed loads in Hebrew: the notification isolates them (WorkoutNotifications.isolateSigned),
        // the watch gets the plan's plain labels (watch fonts may lack U+2066-U+2069 / U+200E).
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        p.watchLanguage = "he";
        for (WorkoutMirror.Step st : p.steps) st.weightLabel = new WorkoutMirror.Text("+5 ק״ג", "+5 kg");
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        m.press(WorkoutMirror.C_START, null, T0, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_FINISH, null, T0 + 30_000, WorkoutMirror.SRC_WATCH);
        Map<String, Object> w = WorkoutWatch.state(p, m.state(), T0 + 60_000, 3);
        assertEquals("+5 ק״ג", w.get("w"));
        for (Object v : w.values()) {
            if (!(v instanceof String)) continue;
            for (char ch : ((String) v).toCharArray()) {
                assertFalse("bidi control in " + v, (ch >= 0x2066 && ch <= 0x2069) || ch == 0x200E || ch == 0x200F || (ch >= 0x202A && ch <= 0x202E));
            }
        }
    }

    @Test
    public void idleState() {
        Map<String, Object> w = WorkoutWatch.state(null, null, T0, 4);
        assertEquals("idle", w.get("ph"));
        assertEquals(4, w.get("rv"));
        assertEquals(0, w.get("st"));
    }

    static Map<String, Object> msg(Object... kv) {
        Map<String, Object> m = new HashMap<>();
        for (int k = 0; k < kv.length; k += 2) m.put((String) kv[k], kv[k + 1]);
        return m;
    }

    @Test
    public void parsesCommandsLikeWatchCommandToNative() {
        WorkoutWatch.Message skip = WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "skip", "rv", 1));
        assertEquals(WorkoutMirror.C_END_REST, skip.c);
        assertEquals(1, skip.rv);
        WorkoutWatch.Message reps = WorkoutWatch.parse(msg("t", "cmd", "p", 1L, "c", "reps", "v", 9, "rv", 2L));
        assertEquals(WorkoutMirror.C_REPS, reps.c);
        assertEquals(9.0, reps.v, 0);
        assertNull(WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "reps", "rv", 1))); // reps needs v
        assertEquals(WorkoutMirror.C_FINISH, WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "finish", "rv", 1)).c);
        assertEquals(WorkoutMirror.C_START, WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "start")).c);
        assertEquals(WorkoutMirror.C_UNDO, WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "undo")).c);
        assertEquals(WorkoutMirror.C_END, WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "end")).c);
        assertEquals(10.0, WorkoutWatch.parse(msg("t", "cmd", "p", 1.0f, "c", "reps", "v", 10.0)).v, 0);
    }

    @Test
    public void ignoresAnythingElse() {
        assertNull(WorkoutWatch.parse(null));
        assertNull(WorkoutWatch.parse("start"));
        assertNull(WorkoutWatch.parse(msg("t", "cmd", "p", 2, "c", "start"))); // unknown protocol
        assertNull(WorkoutWatch.parse(msg("t", "cmd", "c", "start"))); // no protocol
        assertNull(WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "jump")));
        assertNull(WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", 3)));
        assertNull(WorkoutWatch.parse(msg("t", "state", "p", 1)));
        assertNull(WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "reps", "v", Double.NaN)));
        assertTrue(WorkoutWatch.parse(msg("t", "hello", "p", 1)).isHello());
    }

    @Test
    public void duplicateDetection() {
        WorkoutWatch.Message a = WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "finish", "rv", 5));
        WorkoutWatch.Message b = WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "finish", "rv", 5));
        WorkoutWatch.Message c = WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "finish", "rv", 6));
        assertTrue(a.sameAs(b));
        assertFalse(a.sameAs(c));
        assertFalse(a.sameAs(null));
    }
}
