package app.forma.training;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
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
        assertFalse(w.containsKey("k")); // a reps set: no timed-set keys
        assertFalse(w.containsKey("d"));
        assertPlainValues(w);
    }

    /**
     * Integer / String values only, except the Double load {@code wkg} (Connect IQ sends it as a
     * Monkey C Double), the v4 preview {@code nn}, a Dictionary of the same, and the lists of
     * Integers {@code cu} and {@code wf}.
     */
    @SuppressWarnings("unchecked")
    static void assertPlainValues(Map<String, Object> w) {
        for (Map.Entry<String, Object> e : w.entrySet()) {
            Object v = e.getValue();
            if ("wkg".equals(e.getKey())) assertTrue(e.getKey(), v instanceof Double);
            else if ("nn".equals(e.getKey())) {
                assertTrue(e.getKey(), v instanceof Map);
                assertPlainValues((Map<String, Object>) v);
            } else if ("cu".equals(e.getKey()) || "wf".equals(e.getKey())) {
                assertTrue(e.getKey(), v instanceof List);
                for (Object x : (List<?>) v) assertTrue(e.getKey(), x instanceof Integer);
            } else assertTrue(e.getKey(), v instanceof Integer || v instanceof String);
        }
    }

    /** Plank (timed, 45 s target, 60 s rest) then bench: sessionPlan.test.ts "timed sets on the watch". */
    static WorkoutMirror.Plan plankBench() {
        WorkoutMirror.Step p1 = WorkoutMirrorTest.step("p1", 0, 0, "Plank", 1, 2, "normal", null, null, 60);
        WorkoutMirror.Step p2 = WorkoutMirrorTest.step("p2", 0, 1, "Plank", 2, 2, "normal", null, null, 60);
        p1.durationSec = 45;
        p2.durationSec = 45;
        return WorkoutMirrorTest.plan(2, p1, p2, WorkoutMirrorTest.step("b1", 1, 0, "Bench", 1, 1, "normal", 80.0, 8, 0));
    }

    @Test
    public void timedSetSendsItsTargetThenTheTimeHeld() {
        WorkoutMirror.Plan p = plankBench();
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        Map<String, Object> ready = WorkoutWatch.state(p, m.state(), T0, 1);
        assertEquals("ready", ready.get("ph"));
        assertEquals(0, ready.get("r"));
        assertEquals("time", ready.get("k"));
        assertEquals(45, ready.get("d"));

        m.press(WorkoutMirror.C_START, null, T0, WorkoutMirror.SRC_WATCH);
        Map<String, Object> working = WorkoutWatch.state(p, m.state(), T0 + 10_000, 2);
        assertEquals("working", working.get("ph"));
        assertEquals("time", working.get("k"));
        assertEquals(45, working.get("d"));

        // Finished natively after 47.4 s: the rest carries the time held (logValues rounds it), not the target.
        m.press(WorkoutMirror.C_FINISH, null, T0 + 47_400, WorkoutMirror.SRC_WATCH);
        assertEquals(Integer.valueOf(47), m.state().logged.durationSec);
        Map<String, Object> rest = WorkoutWatch.state(p, m.state(), T0 + 50_000, 3);
        assertEquals("rest", rest.get("ph"));
        assertEquals(0, rest.get("r"));
        assertEquals("time", rest.get("k"));
        assertEquals(47, rest.get("d"));
        assertEquals(2, rest.get("sn")); // the upcoming plank set
        assertEquals("Plank · 45s", rest.get("nx"));
        assertPlainValues(rest);

        // Undo brings the set back: working on it again, its target again.
        m.press(WorkoutMirror.C_UNDO, null, T0 + 51_000, WorkoutMirror.SRC_WATCH);
        Map<String, Object> again = WorkoutWatch.state(p, m.state(), T0 + 52_000, 4);
        assertEquals("working", again.get("ph"));
        assertEquals(45, again.get("d"));

        // The rest after the last plank set goes on to bench: the logged set is still the timed one.
        m.press(WorkoutMirror.C_FINISH, null, T0 + 60_000, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_START, null, T0 + 120_000, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_FINISH, null, T0 + 150_000, WorkoutMirror.SRC_WATCH);
        Map<String, Object> toBench = WorkoutWatch.state(p, m.state(), T0 + 151_000, 5);
        assertEquals("Bench", toBench.get("ex"));
        assertEquals(30, toBench.get("d"));
        m.press(WorkoutMirror.C_START, null, T0 + 200_000, WorkoutMirror.SRC_WATCH);
        Map<String, Object> bench = WorkoutWatch.state(p, m.state(), T0 + 201_000, 6);
        assertEquals(8, bench.get("r"));
        assertFalse(bench.containsKey("k")); // a reps set again
        assertFalse(bench.containsKey("d"));
    }

    @Test
    public void timedSetKeysFollowTheJsSnapshot() {
        WorkoutMirror.Plan p = plankBench();
        p.steps.remove(0); // JS walks from the upcoming set in rest
        WorkoutMirror.Snapshot s = WorkoutMirrorTest.ready(p, 4, 0, T0);
        s.phase = WorkoutMirror.REST;
        s.restSec = 60;
        s.restEndsAt = T0 + 60_000L;
        WorkoutMirror.Logged lg = new WorkoutMirror.Logged();
        lg.setId = "p1";
        lg.setNo = 1;
        lg.setCount = 2;
        lg.durationSec = 50; // corrected on the phone
        s.logged = lg;
        Map<String, Object> w = WorkoutWatch.state(p, s, T0 + 5_000, 9);
        assertEquals("time", w.get("k"));
        assertEquals(50, w.get("d"));
        // A JS snapshot without it (an older app, or a reps set): nothing timed in the rest.
        lg.durationSec = null;
        assertFalse(WorkoutWatch.state(p, s, T0 + 5_000, 10).containsKey("k"));
        // Done and idle never carry it.
        s.phase = WorkoutMirror.DONE;
        s.stepIndex = -1;
        assertFalse(WorkoutWatch.state(p, s, T0 + 6_000, 11).containsKey("k"));
        assertFalse(WorkoutWatch.idle(T0, 12).containsKey("k"));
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
        assertTrue(WorkoutWatch.parse(msg("t", "bye", "p", 1)).isBye()); // the watch app is closing
        assertNull(WorkoutWatch.parse(msg("t", "bye", "p", 2)));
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

    // ---- v3: the one-tap map (V3-WORKOUT-UX §2.8, AC-U9) --------------------------------------

    /** Bench then curl, with a station memo on curl: the sessionPlan.test.ts "v3: watch keys" walk. */
    static WorkoutMirror.Plan benchCurlMemo() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        p.steps.get(3).memo = "Cable low, rope attachment"; // memoText of {Cable: low, rope attachment}
        return p;
    }

    @Test
    public void oneTapKeysInEveryStateWithACursorSet() {
        WorkoutMirror.Plan p = benchCurlMemo();
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        Map<String, Object> w0 = WorkoutWatch.state(p, m.state(), T0, 1);
        assertEquals(1, w0.get("ot"));
        assertEquals(0, w0.get("sk")); // w1: exercise 0, set 0
        assertFalse(w0.containsKey("nr"));
        assertFalse(w0.containsKey("gn"));
        assertFalse(w0.containsKey("pr"));
        assertFalse(w0.containsKey("mm")); // the first exercise has no memo

        m.press(WorkoutMirror.C_START, null, T0, WorkoutMirror.SRC_WATCH);
        assertEquals(0, WorkoutWatch.state(p, m.state(), T0 + 5_000, 2).get("sk")); // working on w1
        m.press(WorkoutMirror.C_FINISH, null, T0 + 30_000, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_NEXT, null, "b1", 7.0, null, false, T0 + 35_000, WorkoutMirror.SRC_WATCH);
        WorkoutMirror.Snapshot s = m.state();
        s.logged.pr = true; // JS names the record (toSnapshot extras)
        Map<String, Object> rest = WorkoutWatch.state(p, s, T0 + 40_000, 3);
        assertEquals("rest", rest.get("ph"));
        assertEquals(1, rest.get("ot"));
        assertEquals(1, rest.get("sk")); // b1: the upcoming set
        assertEquals(7, rest.get("nr")); // the GO target after SET_NEXT
        assertEquals(1, rest.get("gn")); // the logged warm-up is set 1
        assertEquals(1, rest.get("pr"));
        assertEquals(8, rest.get("r")); // v2: the logged set's reps
        assertFalse(rest.containsKey("mm")); // the same exercise: no station card
        s.logged.pr = false;
        assertFalse(WorkoutWatch.state(p, s, T0 + 40_000, 3).containsKey("pr"));
        assertPlainValues(rest);
    }

    @Test
    public void memoInRestBeforeTheNextExerciseAndInGoIntroCutTo24() {
        WorkoutMirror.Plan p = benchCurlMemo();
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        m.press(WorkoutMirror.C_START, null, T0, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_FINISH, null, T0 + 30_000, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_LOG, null, "b1", null, null, false, T0 + 200_000, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_LOG, null, "b2", null, null, false, T0 + 330_000, WorkoutMirror.SRC_WATCH); // rest before c1
        Map<String, Object> rest = WorkoutWatch.state(p, m.state(), T0 + 340_000, 4);
        assertEquals("rest", rest.get("ph"));
        assertEquals(100, rest.get("sk"));
        assertEquals("Cable low, rope", rest.get("mm"));
        assertTrue(((String) rest.get("mm")).length() <= WorkoutWatch.MEMO_MAX);
        assertEquals("Cable low, rope", WorkoutWatch.state(p, m.state(), T0 + 460_000, 5).get("mm")); // GO · intro after the rest

        // A skip into the next exercise: ready on c1 is GO · intro.
        WorkoutMirror skipped = WorkoutMirrorTest.started(benchCurlMemo());
        skipped.press(WorkoutMirror.C_SKIP_EXERCISE, null, T0 + 1_000, WorkoutMirror.SRC_NOTIFICATION);
        Map<String, Object> ready = WorkoutWatch.state(skipped.plan(), skipped.state(), T0 + 2_000, 6);
        assertEquals("ready", ready.get("ph"));
        assertEquals(100, ready.get("sk"));
        assertEquals("Cable low, rope", ready.get("mm"));
    }

    @Test
    public void otButNoSkOnceDone() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        m.press(WorkoutMirror.C_END, null, T0 + 1_000, WorkoutMirror.SRC_WATCH);
        Map<String, Object> done = WorkoutWatch.state(p, m.state(), T0 + 2_000, 2);
        assertEquals("done", done.get("ph"));
        assertEquals(1, done.get("ot"));
        assertFalse(done.containsKey("sk"));
        assertFalse(done.containsKey("wkg"));
        assertFalse(WorkoutWatch.idle(T0, 3).containsKey("ot")); // idle: no workout, no map
    }

    @Test
    public void cutAtWordMatchesSessionPlan() {
        assertEquals("מושב 3 · אחיזה רחבה", WorkoutWatch.cutAtWord("מושב 3 · אחיזה רחבה", 40));
        assertEquals("מושב 3", WorkoutWatch.cutAtWord("מושב 3 · אחיזה רחבה", 12)); // never ends on the separator
        assertEquals("Seat 3 · wide", WorkoutWatch.cutAtWord("Seat 3 · wide grip", 14));
        assertEquals("Supercalif", WorkoutWatch.cutAtWord("Supercalifragilistic", 10)); // one long word: a hard cut
        assertEquals("a", WorkoutWatch.cutAtWord("  a  ", 10));
        assertEquals("Grip", WorkoutWatch.cutAtWord("Grip – wide and low", 7)); // no trailing dash
    }

    @Test
    public void stepKeysMapToSetIdsThroughThePlan() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        assertEquals(2, WorkoutWatch.stepKey(p.steps.get(2))); // b2: exercise 0, set 2
        assertEquals("c1", WorkoutWatch.setIdForStepKey(p, 100));
        assertNull(WorkoutWatch.setIdForStepKey(p, 5));
        assertNull(WorkoutWatch.setIdForStepKey(p, -1));
        assertNull(WorkoutWatch.setIdForStepKey(p, null));
        assertNull(WorkoutWatch.setIdForStepKey(null, 1));
    }

    @Test
    public void parsesLogAndNrepsWithTheirStepKey() {
        WorkoutWatch.Message log = WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "log", "rv", 3, "sk", 1));
        assertEquals(WorkoutMirror.C_LOG, log.c);
        assertEquals(Integer.valueOf(1), log.sk);
        assertNull(log.v);
        assertEquals(3, log.rv);
        assertEquals(Integer.valueOf(100), WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "log", "rv", 3, "sk", 100L)).sk);
        assertEquals(Integer.valueOf(100), WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "log", "rv", 3, "sk", 100.0)).sk);
        assertNull(WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "log", "rv", 3))); // no sk: dropped
        assertNull(WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "log", "rv", 3, "sk", "1")));
        assertNull(WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "log", "rv", 3, "sk", 1.5)));
        assertNull(WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "log", "rv", 3, "sk", -1)));

        WorkoutWatch.Message next = WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "nreps", "v", 7.4, "rv", 3, "sk", 100));
        assertEquals(WorkoutMirror.C_NEXT, next.c);
        assertEquals(7.0, next.v, 0); // rounded, as watchCommandToNative
        assertEquals(Integer.valueOf(100), next.sk);
        assertNull(WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "nreps", "rv", 3, "sk", 1))); // no v
        assertNull(WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "nreps", "v", -1, "rv", 3, "sk", 1)));
        assertNull(WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "nreps", "v", 8, "rv", 3))); // no sk
        assertNull(WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "nreps", "v", Double.POSITIVE_INFINITY, "rv", 3, "sk", 1)));

        // v2 commands are unchanged: a v2 watch's START is still TAP (start / finish)
        WorkoutWatch.Message start = WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "start", "rv", 3));
        assertEquals(WorkoutMirror.C_START, start.c);
        assertNull(start.sk);
    }

    @Test
    public void aDuplicateIsTheSameCommandOnTheSameSet() {
        WorkoutWatch.Message a = WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "log", "rv", 5, "sk", 1));
        WorkoutWatch.Message b = WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "log", "rv", 5, "sk", 1));
        WorkoutWatch.Message other = WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "log", "rv", 5, "sk", 2));
        assertTrue(a.sameAs(b));
        assertFalse(a.sameAs(other));
    }

    // ---- Garmin 2b (V3-SPEC §5.2, §5.3) --------------------------------------------------------

    @Test
    public void sessionKeysTellTheWatchThePhoneSpeaksV3() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        Map<String, Object> ready = WorkoutWatch.state(p, m.state(), T0, 1);
        assertEquals("s", ready.get("sid"));
        assertFalse(ready.containsKey("rec")); // garminRecord off
        assertFalse(ready.containsKey("hs")); // heart rate on (absent = on)
        assertFalse(ready.containsKey("ak")); // strength (absent = strength)
        assertFalse(ready.containsKey("rd")); // 3.2.0: the rest counts down alone (absent = 0)
        assertFalse(ready.containsKey("wf")); // no fields from JS: the watch keeps its own
        assertEquals(40.0, (Double) ready.get("wkg"), 0); // the warm-up's planned load
        assertFalse(ready.containsKey("hg"));

        p.garminRecord = true;
        p.watchHeartRate = false;
        p.activityKind = "stretch";
        Map<String, Object> w = WorkoutWatch.state(p, m.state(), T0, 2);
        assertEquals(1, w.get("rec"));
        assertEquals(0, w.get("hs"));
        assertEquals("stretch", w.get("ak"));

        // 3.2.0 (D56, D57): the rest display and the fields, as JS sends them
        p.restDisplay = 3;
        p.watchFields = new int[] {6, 1, 2};
        Map<String, Object> f = WorkoutWatch.state(p, m.state(), T0, 3);
        assertEquals(3, f.get("rd"));
        assertEquals(Arrays.asList(6, 1, 2), f.get("wf"));
        assertPlainValues(f);
        p.watchFields = new int[0]; // every field off: an empty list, not absent
        assertEquals(new ArrayList<Integer>(), WorkoutWatch.state(p, m.state(), T0, 3).get("wf"));
        p.restDisplay = 0;
        p.watchFields = null;
        // 3.2.0 (lane L1): lg, the watch's language, in every non-idle state
        assertEquals("en", ready.get("lg"));

        // The pending load wins before the set; in rest the logged set's load
        m.state().pendingWeightKg = 42.5;
        assertEquals(42.5, (Double) WorkoutWatch.state(p, m.state(), T0, 3).get("wkg"), 0);
        m.press(WorkoutMirror.C_START, null, T0, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_FINISH, null, T0 + 30_000, WorkoutMirror.SRC_WATCH);
        assertEquals(42.5, (Double) WorkoutWatch.state(p, m.state(), T0 + 31_000, 4).get("wkg"), 0);
        assertPlainValues(WorkoutWatch.state(p, m.state(), T0 + 31_000, 4));
    }

    @Test
    public void noLoadForBodyweightOrAssistance() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.plan(1, WorkoutMirrorTest.step("u1", 0, 0, "Pullup", 1, 1, "normal", null, 8, 60));
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        assertFalse(WorkoutWatch.state(p, m.state(), T0, 1).containsKey("wkg"));
        m.state().pendingWeightKg = -10.0; // assisted
        assertFalse(WorkoutWatch.state(p, m.state(), T0, 2).containsKey("wkg"));
        assertNull(WorkoutWatch.loadKg(null, null));
    }

    @Test
    public void idleKeepsOrEndsTheRecording() {
        Map<String, Object> plain = WorkoutWatch.idle(T0, 1);
        assertFalse(plain.containsKey("sid"));
        assertFalse(plain.containsKey("ls"));
        Map<String, Object> saved = WorkoutWatch.idle(T0, 2, "s", "save");
        assertEquals("s", saved.get("ls"));
        assertEquals("save", saved.get("le"));
        Map<String, Object> suspended = WorkoutWatch.idleSuspended(T0, 3, "s");
        assertEquals("idle", suspended.get("ph"));
        assertEquals("s", suspended.get("sid")); // the workout goes on: keep recording
        assertFalse(WorkoutWatch.idleSuspended(T0, 3, "").containsKey("sid"));
    }

    @Test
    public void theHeartRateAckRidesOnAState() {
        Map<String, Object> st = WorkoutWatch.idleSuspended(T0, 3, "s");
        Map<String, Object> acked = WorkoutWatch.withAck(st, 2, 340);
        assertEquals(2, acked.get("hg"));
        assertEquals(340, acked.get("hn"));
        assertFalse(st.containsKey("hg")); // a copy: the held state is not touched
        assertFalse(WorkoutWatch.withAck(st, 0, 5).containsKey("hg"));
        assertFalse(WorkoutWatch.withAck(st, 1, -1).containsKey("hn"));
    }

    @Test
    public void parsesHeartRateBatches() {
        List<Object> h = new ArrayList<>(Arrays.asList(80, 0, 300, 81L, 82.0f, "x"));
        WorkoutWatch.Message m = WorkoutWatch.parse(msg("t", "hr", "p", 1, "sid", "abc", "g", 2, "o", 10, "h", h, "e", 16_000, "kc", 12));
        assertTrue(m.isHr());
        assertEquals("abc", m.hr.sid);
        assertEquals(2, m.hr.g);
        assertEquals(10, m.hr.o);
        assertEquals(16_000L, m.hr.e);
        assertEquals(Integer.valueOf(12), m.hr.kc);
        assertNull(m.hr.dm);
        assertEquals("[80, 0, 0, 81, 82, 0]", Arrays.toString(m.hr.h)); // out of range and non-numbers read 0
        List<Object> many = new ArrayList<>();
        for (int k = 0; k < 200; k++) many.add(90);
        assertEquals(WorkoutWatch.HR_MAX, WorkoutWatch.parse(msg("t", "hr", "p", 1, "sid", "abc", "g", 1, "o", 0, "h", many, "e", 1)).hr.h.length);
        assertNull(WorkoutWatch.parse(msg("t", "hr", "p", 1, "g", 1, "o", 0, "h", h, "e", 1))); // no sid
        assertNull(WorkoutWatch.parse(msg("t", "hr", "p", 1, "sid", "abc", "g", 0, "o", 0, "h", h, "e", 1))); // segments start at 1
        assertNull(WorkoutWatch.parse(msg("t", "hr", "p", 1, "sid", "abc", "g", 1, "o", -1, "h", h, "e", 1)));
        assertNull(WorkoutWatch.parse(msg("t", "hr", "p", 1, "sid", "abc", "g", 1, "o", 0, "h", 80, "e", 1)));
        assertNull(WorkoutWatch.parse(msg("t", "hr", "p", 1, "sid", "abc", "g", 1, "o", 0, "h", h))); // no e
        assertNull(WorkoutWatch.parse(msg("t", "hr", "p", 2, "sid", "abc", "g", 1, "o", 0, "h", h, "e", 1))); // another protocol
    }

    @Test
    public void parsesRecordingChanges() {
        WorkoutWatch.Message started = WorkoutWatch.parse(msg("t", "rec", "p", 1, "sid", "abc", "g", 1, "st", "started", "sp", 10, "ss", 20,
            "z", new ArrayList<>(Arrays.asList(95, 114, 133, 152, 171, 190))));
        assertTrue(started.isRec());
        assertEquals("abc", started.sid); // v2 fields kept for onWatchRec
        assertEquals("started", started.st);
        assertEquals(Integer.valueOf(10), started.rec.sp);
        assertEquals(Integer.valueOf(20), started.rec.ss);
        assertEquals(6, started.rec.z.length);
        assertFalse(started.rec.partial);

        WorkoutWatch.Message saved = WorkoutWatch.parse(msg("t", "rec", "p", 1, "sid", "abc", "g", 2, "st", "saved", "partial", true,
            "dur", 1_800_000L, "kc", 240, "ha", 118, "hm", 161, "laps", 14));
        assertEquals(2, saved.rec.g);
        assertTrue(saved.rec.partial);
        assertEquals(Long.valueOf(1_800_000L), saved.rec.dur);
        assertEquals(Integer.valueOf(240), saved.rec.kc);
        assertEquals(Integer.valueOf(118), saved.rec.ha);
        assertEquals(Integer.valueOf(161), saved.rec.hm);
        assertEquals(Integer.valueOf(14), saved.rec.laps);

        WorkoutWatch.Message failed = WorkoutWatch.parse(msg("t", "rec", "p", 1, "sid", "abc", "st", "failed", "err", "create", "z", new ArrayList<>(Arrays.asList(1, 2))));
        assertEquals(1, failed.rec.g); // no g: the first segment
        assertEquals("create", failed.rec.err);
        assertNull(failed.rec.z); // not six bounds
        assertNull(WorkoutWatch.parse(msg("t", "rec", "p", 1, "st", "saved"))); // no sid
    }

    @Test
    public void helloCarriesTheWatchAppLevel() {
        assertEquals(Integer.valueOf(3), WorkoutWatch.parse(msg("t", "hello", "p", 1, "av", 3)).av);
        assertNull(WorkoutWatch.parse(msg("t", "hello", "p", 1)).av); // a v2 watch app
    }

    // ---- N1: times stamped when the message goes out --------------------------------------------

    /** The clock keys a later send recomputes; every other key must stay as built. */
    static final String[] CLOCK_KEYS = {"ts", "el", "rl", "wt"};

    static void assertStampedLikeAFreshState(Map<String, Object> built, Map<String, Object> fresh, long sentAt) {
        Map<String, Object> sent = new java.util.LinkedHashMap<>(built);
        WorkoutWatch.stamp(sent, WorkoutWatch.anchorsOf(built), sentAt);
        assertEquals("stamping adds no key and drops none", built.keySet(), sent.keySet());
        for (String k : sent.keySet()) {
            boolean clock = Arrays.asList(CLOCK_KEYS).contains(k);
            assertEquals(k, clock ? fresh.get(k) : built.get(k), sent.get(k));
            if (clock) assertTrue(k, sent.get(k) instanceof Integer);
        }
    }

    @Test
    public void aRestStateWaitingSevenSecondsIsStampedAtItsSend() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        m.press(WorkoutMirror.C_START, null, T0, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_FINISH, null, T0 + 30_000, WorkoutMirror.SRC_WATCH);
        Map<String, Object> built = WorkoutWatch.state(p, m.state(), T0 + 60_000, 7);
        assertEquals(90, built.get("rl"));
        long sentAt = T0 + 67_400;
        Map<String, Object> fresh = WorkoutWatch.state(p, m.state(), sentAt, 7);
        assertEquals("the rest the watch counts down from is 7 s shorter", 83, fresh.get("rl"));
        assertStampedLikeAFreshState(built, fresh, sentAt);
    }

    @Test
    public void aWorkingStateCountsTheSetFromItsStartAtTheSend() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        m.press(WorkoutMirror.C_START, null, T0, WorkoutMirror.SRC_WATCH);
        Map<String, Object> built = WorkoutWatch.state(p, m.state(), T0 + 10_900, 3);
        assertEquals(10, built.get("el"));
        Map<String, Object> fresh = WorkoutWatch.state(p, m.state(), T0 + 13_100, 3);
        assertEquals(13, fresh.get("el"));
        assertFalse(built.containsKey("rl"));
        assertStampedLikeAFreshState(built, fresh, T0 + 13_100);
    }

    @Test
    public void aPausedAutoPaceStateStaysFrozenAtThePauseWhenStamped() {
        WorkoutMirror m = WorkoutAutoPaceTest.holding();
        WorkoutAutoPaceTest.press(m, WorkoutMirror.C_AUTO_END, null, "a1", T0 + 31_000L);
        WorkoutAutoPaceTest.press(m, WorkoutMirror.C_PAUSE, null, null, T0 + 35_000L);
        Map<String, Object> built = WorkoutWatch.state(m.plan(), m.state(), T0 + 40_000L, 6);
        Map<String, Object> fresh = WorkoutWatch.state(m.plan(), m.state(), T0 + 80_000L, 6);
        assertEquals(6, fresh.get("rl"));
        assertEquals(4, fresh.get("el"));
        assertStampedLikeAFreshState(built, fresh, T0 + 80_000L);
    }

    @Test
    public void anIdleStateHasNoAnchorsAndOnlyItsSendTimeMoves() {
        Map<String, Object> idle = WorkoutWatch.idle(T0, 4, "s1", "save");
        assertNull(WorkoutWatch.anchorsOf(idle));
        Map<String, Object> sent = new java.util.LinkedHashMap<>(idle);
        WorkoutWatch.stamp(sent, null, T0 + 9_000);
        assertEquals((int) ((T0 + 9_000) / 1000), sent.get("ts"));
        sent.put("ts", idle.get("ts"));
        assertEquals(idle, sent);
        // a non-idle state carries its anchors; a plain copy of it does not
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        Map<String, Object> st = WorkoutWatch.state(p, WorkoutMirrorTest.started(p).state(), T0, 1);
        assertTrue(WorkoutWatch.anchorsOf(st) != null);
        assertNull(WorkoutWatch.anchorsOf(new java.util.LinkedHashMap<>(st)));
    }

    /**
     * N1: a session change tells the watch first. Its reply is what a watch press waits for, so it
     * leaves before the alarm, the card, the service and the media are rebuilt.
     */
    @Test
    public void aSessionChangeTellsTheWatchBeforeTheAlarmTheCardAndTheMedia() throws Exception {
        WorkoutSession.resetForTest();
        WorkoutSessionTest.FakeHost fake = new WorkoutSessionTest.FakeHost();
        fake.prefs.edit().putBoolean("mediaControl", true).apply();
        List<String> order = new ArrayList<>();
        WorkoutSession.testHost = (WorkoutSession.Host) java.lang.reflect.Proxy.newProxyInstance(
            WorkoutSession.Host.class.getClassLoader(),
            new Class<?>[] {WorkoutSession.Host.class},
            (proxy, method, args) -> {
                order.add(method.getName());
                try {
                    return method.invoke(fake, args);
                } catch (java.lang.reflect.InvocationTargetException e) {
                    throw e.getCause();
                }
            });
        try {
            assertTrue(WorkoutSession.start(null, WorkoutSessionTest.plan("s1"), WorkoutSessionTest.ready(fake.now)));
            fake.now += 60_000L;
            order.clear();
            WorkoutSession.pressFromCard(null, WorkoutMirror.C_LOG, null, "s1-1", null, null, false, null);
            int watch = order.indexOf("watch");
            assertTrue("the watch hears of the log: " + order, watch >= 0);
            assertEquals("rest", fake.watch.get(fake.watch.size() - 1).get("ph"));
            List<String> after = Arrays.asList("armAlarm", "cancelAlarm", "schedule", "unschedule", "card", "done", "post", "startService", "media", "mediaRelease");
            for (String name : order.subList(0, watch)) assertFalse(name + " before the watch: " + order, after.contains(name));
            assertTrue("the rest alarm follows: " + order, order.subList(watch, order.size()).contains("armAlarm"));
            assertTrue("the card follows: " + order, order.subList(watch, order.size()).contains("card"));
            assertTrue("the media follow: " + order, order.subList(watch, order.size()).contains("media"));
        } finally {
            WorkoutSession.testHost = null;
            WorkoutSession.resetForTest();
        }
    }

    // ---- sync v4 (D38, design §5.3): cy ps re pu nd nn -------------------------------------------

    @SuppressWarnings("unchecked")
    static Map<String, Object> nn(Map<String, Object> w) {
        return (Map<String, Object>) w.get("nn");
    }

    @Test
    public void v4KeysCarryTheAnchorsInSessionMs() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl(); // startedAt = T0 - 600 000
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        Map<String, Object> w = WorkoutWatch.state(p, m.state(), T0 + 5_000, 1);
        assertEquals(1, w.get("cy"));
        assertEquals(600_000, w.get("ps"));
        assertFalse(w.containsKey("re"));
        assertFalse(w.containsKey("pu"));
        assertFalse(w.containsKey("nd")); // a reps set
        m.press(WorkoutMirror.C_START, null, T0 + 10_000, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_FINISH, null, T0 + 40_000, WorkoutMirror.SRC_WATCH);
        w = WorkoutWatch.state(p, m.state(), T0 + 50_000, 2);
        assertEquals(640_000, w.get("ps"));
        assertEquals(760_000, w.get("re")); // 120 s rest
        assertPlainValues(w);
    }

    @Test
    public void nnPreviewsTheRestAfterAMiddleSet() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        Map<String, Object> nn = nn(WorkoutWatch.state(p, m.state(), T0 + 5_000, 1));
        // READY w1: done → REST before b1, 120 s
        assertEquals(Arrays.asList("sk", "ex", "sn", "sc", "en", "w", "nr", "nx", "rl"), new ArrayList<>(nn.keySet()));
        assertEquals(1, nn.get("sk"));
        assertEquals("Bench", nn.get("ex"));
        assertEquals(1, nn.get("sn"));
        assertEquals(2, nn.get("sc"));
        assertEquals(1, nn.get("en"));
        assertEquals("80 kg", nn.get("w"));
        assertEquals(8, nn.get("nr"));
        assertEquals("Bench · 80 kg × 8", nn.get("nx"));
        assertEquals(120, nn.get("rl"));
        // WORKING b1: the same preview of the rest before b2; the state itself is untouched
        m.press(WorkoutMirror.C_START, null, T0 + 10_000, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_FINISH, null, T0 + 40_000, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_START, null, T0 + 160_000, WorkoutMirror.SRC_WATCH);
        String before = WorkoutMirrorTest.shape(m.state());
        nn = nn(WorkoutWatch.state(p, m.state(), T0 + 170_000, 4));
        assertEquals(before, WorkoutMirrorTest.shape(m.state()));
        assertEquals(2, nn.get("sk"));
        assertEquals(2, nn.get("sn"));
        assertEquals(120, nn.get("rl"));
        // REST before b2: the preview is the rest after b2, into the curl (a new exercise)
        m.press(WorkoutMirror.C_FINISH, null, T0 + 200_000, WorkoutMirror.SRC_WATCH);
        nn = nn(WorkoutWatch.state(p, m.state(), T0 + 210_000, 5));
        assertEquals(100, nn.get("sk"));
        assertEquals("Curl", nn.get("ex"));
        assertEquals(2, nn.get("en"));
        assertEquals("12.5 kg", nn.get("w"));
        assertEquals(10, nn.get("nr"));
        assertEquals(120, nn.get("rl"));
    }

    @Test
    public void nnOfTheLastSetIsDone_andDoneHasNoV4Anchors() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        long t = T0;
        for (int k = 0; k < 3; k++) {
            m.press(WorkoutMirror.C_START, null, t += 1_000, WorkoutMirror.SRC_WATCH);
            m.press(WorkoutMirror.C_FINISH, null, t += 30_000, WorkoutMirror.SRC_WATCH);
        }
        assertEquals("c1", m.currentStep().setId);
        Map<String, Object> w = WorkoutWatch.state(p, m.state(), t + 1_000, 6);
        Map<String, Object> done = new HashMap<>();
        done.put("ph", "done");
        assertEquals(done, nn(w));
        m.press(WorkoutMirror.C_START, null, t += 1_000, WorkoutMirror.SRC_WATCH);
        assertEquals(done, nn(WorkoutWatch.state(p, m.state(), t + 1_000, 7)));
        m.press(WorkoutMirror.C_FINISH, null, t += 30_000, WorkoutMirror.SRC_WATCH);
        w = WorkoutWatch.state(p, m.state(), t + 1_000, 8);
        assertEquals("done", w.get("ph"));
        assertEquals(1, w.get("cy"));
        for (String k : new String[] {"ps", "re", "pu", "nd", "nn"}) assertFalse(k, w.containsKey(k));
    }

    @Test
    public void nnOfASupersetPartnerHasNoRest() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.superset();
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        Map<String, Object> nn = nn(WorkoutWatch.state(p, m.state(), T0 + 1_000, 1));
        assertEquals(100, nn.get("sk")); // b1: exercise 1, set 0
        assertEquals("Row", nn.get("ex"));
        assertEquals(0, nn.get("rl"));
        assertEquals("Row · 30 kg × 10", nn.get("nx"));
        // the round's partner done: the round rests 90 s before a2
        m.press(WorkoutMirror.C_START, null, T0 + 1_000, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_FINISH, null, T0 + 20_000, WorkoutMirror.SRC_WATCH);
        nn = nn(WorkoutWatch.state(p, m.state(), T0 + 21_000, 3));
        assertEquals(1, nn.get("sk")); // a2
        assertEquals(90, nn.get("rl"));
    }

    @Test
    public void nnOfATimedNextSetCarriesItsSeconds() {
        WorkoutMirror.Plan p = plankBench();
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        Map<String, Object> w = WorkoutWatch.state(p, m.state(), T0 + 1_000, 1);
        assertEquals(45, w.get("nd")); // READY p1: the cursor set is timed
        Map<String, Object> nn = nn(w);
        assertEquals(1, nn.get("sk"));
        assertEquals(45, nn.get("nd"));
        assertEquals(60, nn.get("rl"));
        assertEquals("Plank · 45s", nn.get("nx"));
        assertFalse(nn.containsKey("nr")); // a timed set has no reps target
        // WORKING p1 has no nd of its own (the hold runs), but the preview still says p2's seconds
        m.press(WorkoutMirror.C_START, null, T0 + 2_000, WorkoutMirror.SRC_WATCH);
        w = WorkoutWatch.state(p, m.state(), T0 + 3_000, 2);
        assertFalse(w.containsKey("nd"));
        assertEquals(45, nn(w).get("nd"));
        // REST before p2: nd is p2's; the preview is the rest after p2 into the bench (no nd)
        m.press(WorkoutMirror.C_FINISH, null, T0 + 47_000, WorkoutMirror.SRC_WATCH);
        w = WorkoutWatch.state(p, m.state(), T0 + 48_000, 3);
        assertEquals(45, w.get("nd"));
        assertEquals(100, nn(w).get("sk"));
        assertFalse(nn(w).containsKey("nd"));
        assertEquals(60, nn(w).get("rl"));
    }

    @Test
    public void nnFollowsTheEditedRemainingWalk() {
        // JS sent a walk where the curl comes before the last bench set, with the bench set at 85 kg,
        // and the lifter set 6 reps for the next set in the rest (GO edit).
        WorkoutMirror.Plan p = WorkoutMirrorTest.plan(
            2,
            WorkoutMirrorTest.step("b1", 0, 1, "Bench", 1, 2, "normal", 80.0, 8, 90),
            WorkoutMirrorTest.step("c1", 1, 0, "Curl", 1, 1, "normal", 12.5, 10, 45),
            WorkoutMirrorTest.step("b2", 0, 2, "Bench", 2, 2, "normal", 85.0, 8, 0)
        );
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        m.press(WorkoutMirror.C_START, null, T0 + 1_000, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_FINISH, null, T0 + 30_000, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_NEXT, null, "c1", 6.0, null, false, T0 + 35_000, WorkoutMirror.SRC_WATCH);
        Map<String, Object> w = WorkoutWatch.state(p, m.state(), T0 + 40_000, 4);
        assertEquals(6, w.get("nr")); // GO shows the edit
        Map<String, Object> nn = nn(w);
        assertEquals(2, nn.get("sk")); // b2 follows the curl in this walk
        assertEquals("85 kg", nn.get("w"));
        assertEquals(8, nn.get("nr")); // the edit was for the curl, not for b2
        assertEquals(45, nn.get("rl"));
        // the curl skipped natively: the preview of b1's rest... is past; now the cursor is b2, the last set
        m.press(WorkoutMirror.C_SKIP_SET, null, T0 + 41_000, WorkoutMirror.SRC_NOTIFICATION);
        assertEquals("b2", m.currentStep().setId);
        assertEquals("done", nn(WorkoutWatch.state(p, m.state(), T0 + 42_000, 5)).get("ph"));
    }

    @Test
    public void autoPaceHasPuButNoPreview() {
        WorkoutMirror m = WorkoutAutoPaceTest.holding();
        WorkoutMirror.Plan p = m.plan();
        Map<String, Object> w = WorkoutWatch.state(p, m.state(), T0 + 5_000, 2);
        assertEquals(1, w.get("au"));
        assertEquals(1, w.get("cy"));
        assertFalse(w.containsKey("nn"));
        assertFalse(w.containsKey("pu"));
        m.press(WorkoutMirror.C_PAUSE, null, "a1", null, null, false, T0 + 6_000, WorkoutMirror.SRC_WATCH);
        w = WorkoutWatch.state(p, m.state(), T0 + 9_000, 3);
        assertEquals(606_000, w.get("pu"));
        assertEquals(601_000, w.get("ps"));
        assertFalse(w.containsKey("nn"));
    }

    @Test
    public void stripV4LeavesAV3State() {
        WorkoutMirror.Plan p = plankBench();
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        Map<String, Object> w = new HashMap<>(WorkoutWatch.state(p, m.state(), T0 + 1_000, 1));
        w.put("tp", 1);
        w.put("aw", 7);
        w.put("aq", 3);
        WorkoutWatch.stripV4(w);
        for (String k : WorkoutWatch.V4_KEYS) assertFalse(k, w.containsKey(k));
        assertFalse("manual nd is v4", w.containsKey("nd"));
        assertEquals(45, w.get("d")); // the v3 timed-set keys stay
        // auto pace: nd is the next hold's target for every watch
        WorkoutMirror a = WorkoutAutoPaceTest.holding();
        a.press(WorkoutMirror.C_FINISH, null, "a1", null, null, false, T0 + 31_000, WorkoutMirror.SRC_WATCH);
        Map<String, Object> rest = new HashMap<>(WorkoutWatch.state(a.plan(), a.state(), T0 + 32_000, 2));
        assertEquals(30, rest.get("nd"));
        WorkoutWatch.stripV4(rest);
        assertEquals(30, rest.get("nd"));
        assertFalse(rest.containsKey("cy"));
    }

    /** 3.2.0 (D71): mv names the cursor set's movement class; sessionPlan.test.ts "rep counting on the watch". */
    @Test
    public void mvRidesWithTheCountedCursorSetAndItsPreview() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        for (int i = 0; i < 3; i++) p.steps.get(i).mv = 1; // the bench sets press; the curl is not counted here
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        Map<String, Object> w = WorkoutWatch.state(p, m.state(), T0 + 1_000, 1);
        assertEquals(1, w.get("mv")); // READY w1
        assertEquals(1, nn(w).get("mv")); // the rest before b1
        m.press(WorkoutMirror.C_START, null, T0 + 2_000, WorkoutMirror.SRC_WATCH);
        assertEquals(1, WorkoutWatch.state(p, m.state(), T0 + 3_000, 2).get("mv")); // WORKING w1
        m.press(WorkoutMirror.C_FINISH, null, T0 + 30_000, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_START, null, T0 + 160_000, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_FINISH, null, T0 + 190_000, WorkoutMirror.SRC_WATCH);
        w = WorkoutWatch.state(p, m.state(), T0 + 191_000, 3); // REST before b2; after it, the curl
        assertEquals(1, w.get("mv"));
        assertFalse(nn(w).containsKey("mv"));
        Map<String, Object> old = new HashMap<>(w);
        WorkoutWatch.stripV4(old);
        assertFalse(old.containsKey("mv"));
    }

    @Test
    public void mvParsesOnlyAKnownClass() throws Exception {
        org.json.JSONArray steps = new org.json.JSONArray();
        for (Object v : new Object[] {3, 0, 7, -1, "x", 6}) steps.put(new org.json.JSONObject().put("setId", "s" + steps.length()).put("mv", v));
        WorkoutMirror.Plan p = WorkoutSessionJson.plan(new org.json.JSONObject().put("sessionId", "s").put("steps", steps));
        int[] got = new int[p.steps.size()];
        for (int i = 0; i < got.length; i++) got[i] = p.steps.get(i).mv;
        assertEquals(Arrays.toString(new int[] {3, 0, 0, 0, 0, 6}), Arrays.toString(got));
        WorkoutMirror.Step timed = WorkoutMirrorTest.step("p1", 0, 0, "Plank", 1, 1, "normal", null, null, 0);
        timed.durationSec = 30;
        timed.mv = 1; // a hold is never counted, whatever JS sent
        WorkoutMirror.Plan q = WorkoutMirrorTest.plan(1, timed);
        assertFalse(WorkoutWatch.state(q, WorkoutMirrorTest.started(q).state(), T0 + 1_000, 1).containsKey("mv"));
    }

    // ---- sync v4: parse ws, t0, sid, cs (D38, design §5.2) ---------------------------------------

    @Test
    public void parseReadsABatchTolerantly() {
        List<Object> cs = new ArrayList<>();
        cs.add(Arrays.asList(1, "start", 1, 0, 60_000, "", 1_000)); // valid
        cs.add(new Object[] {2L, "log", 1.0, 8.0f, 64_000.0, "", 5_000}); // numbers of any kind, an Object[]
        cs.add(Arrays.asList(3, "jump", 1, 0, 0, "", 0)); // unknown command: kept, invalid
        cs.add(Arrays.asList(4, "undo", 1, 0, 0, "l")); // too short: kept, invalid
        cs.add(Arrays.asList(5, "log", 1.5, 0, 0, "", 0)); // sk not whole: invalid
        cs.add(Arrays.asList(6, "log", -2, 0, 0, "", 0)); // sk below -1: invalid
        cs.add(Arrays.asList(7, "log", -1, Double.NaN, 0, "", 0)); // v not finite: invalid
        cs.add(Arrays.asList(0, "start", 1, 0, 0, "", 0)); // q 0: dropped
        cs.add(Arrays.asList("8", "start", 1, 0, 0, "", 0)); // q not a number: dropped
        cs.add("junk"); // not an array: dropped
        cs.add(Arrays.asList(9, "undo", 1, 0, -1, "s", 9_000)); // pt -1 (no clock)
        WorkoutWatch.Message m = WorkoutWatch.parse(msg("t", "cmd", "p", 1, "ws", 77, "t0", 10_000, "rv", 5, "sid", "s1", "cs", cs));
        assertTrue(m.isCmd());
        assertTrue(m.isBatch());
        assertNull(m.c);
        assertEquals(Long.valueOf(77), m.ws);
        assertEquals(Long.valueOf(10_000), m.t0);
        assertEquals("s1", m.sid);
        assertEquals(5, m.rv);
        assertEquals(8, m.cs.size());
        WorkoutWatch.Entry a = m.cs.get(0);
        assertTrue(a.valid);
        assertEquals(1, a.q);
        assertEquals("start", a.c);
        assertEquals(1, a.sk);
        assertEquals(60_000, a.pt);
        assertEquals(1_000, a.pl);
        WorkoutWatch.Entry b = m.cs.get(1);
        assertTrue(b.valid);
        assertEquals(8.0, b.v, 0);
        assertEquals(64_000, b.pt);
        for (int k = 2; k <= 6; k++) assertFalse("entry " + k, m.cs.get(k).valid);
        assertEquals(Arrays.asList(3L, 4L, 5L, 6L, 7L), Arrays.asList(m.cs.get(2).q, m.cs.get(3).q, m.cs.get(4).q, m.cs.get(5).q, m.cs.get(6).q));
        WorkoutWatch.Entry u = m.cs.get(7);
        assertTrue(u.valid);
        assertEquals(9, u.q);
        assertEquals("s", u.x);
        assertEquals(-1, u.pt);
    }

    @Test
    public void parseBatchEdges() {
        // cs that is not an array: an empty batch, still answered
        WorkoutWatch.Message m = WorkoutWatch.parse(msg("t", "cmd", "p", 1, "ws", 3, "cs", "x"));
        assertTrue(m.isBatch());
        assertTrue(m.cs.isEmpty());
        assertEquals("", m.sid);
        assertNull(m.t0);
        // cs without ws: not a batch; with no c it is no command at all
        assertNull(WorkoutWatch.parse(msg("t", "cmd", "p", 1, "cs", new ArrayList<>())));
        // a legacy command from a level-4 watch keeps its parse and carries ws / t0
        WorkoutWatch.Message log = WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "log", "sk", 1, "ws", 3, "t0", 99));
        assertFalse(log.isBatch());
        assertEquals(WorkoutMirror.C_LOG, log.c);
        assertEquals(Long.valueOf(3), log.ws);
        assertEquals(Long.valueOf(99), log.t0);
        // ws / t0 on hello, hr and rec; a fractional one reads as absent
        WorkoutWatch.Message hello = WorkoutWatch.parse(msg("t", "hello", "p", 1, "av", 4, "ws", 12, "t0", 5_000));
        assertEquals(Integer.valueOf(4), hello.av);
        assertEquals(Long.valueOf(12), hello.ws);
        assertEquals(Long.valueOf(5_000), hello.t0);
        WorkoutWatch.Message rec = WorkoutWatch.parse(msg("t", "rec", "p", 1, "sid", "s1", "st", "started", "ws", 12.5, "t0", 6_000));
        assertNull(rec.ws);
        assertEquals(Long.valueOf(6_000), rec.t0);
        WorkoutWatch.Message hr = WorkoutWatch.parse(msg("t", "hr", "p", 1, "sid", "s1", "g", 1, "o", 0, "e", 10, "h", Arrays.asList(90, 91), "ws", 12, "t0", 7_000));
        assertEquals(Long.valueOf(12), hr.ws);
        assertEquals(Long.valueOf(7_000), hr.t0);
        WorkoutWatch.Message old = WorkoutWatch.parse(msg("t", "hello", "p", 1, "av", 3));
        assertNull(old.ws);
        assertNull(old.t0);
    }

    // ---- 3.2.0: the watch's language (lg) and French -----------------------------------------------

    /** benchCurl with French names and labels on bench only (curl has none: an older JS build). */
    static WorkoutMirror.Plan frenchBenchCurl(String watchLanguage) {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        p.locale = "fr";
        p.watchLanguage = watchLanguage;
        for (WorkoutMirror.Step st : p.steps) {
            if (!"Bench".equals(st.exercise.en)) continue;
            st.exercise = new WorkoutMirror.Text(st.exercise.he, st.exercise.en, "Développé couché");
            st.weightLabel = new WorkoutMirror.Text(st.weightLabel.he, st.weightLabel.en, st.weightLabel.en.replace('.', ','));
        }
        return p;
    }

    @Test
    public void everyNonIdleStateCarriesTheWatchLanguage() {
        for (String lang : new String[] { "he", "en", "fr" }) {
            WorkoutMirror.Plan p = frenchBenchCurl(lang);
            WorkoutMirror m = WorkoutMirrorTest.started(p);
            assertEquals(lang, WorkoutWatch.state(p, m.state(), T0, 1).get("lg"));
            m.press(WorkoutMirror.C_START, null, T0, WorkoutMirror.SRC_WATCH);
            assertEquals(lang, WorkoutWatch.state(p, m.state(), T0 + 1_000, 2).get("lg"));
            m.press(WorkoutMirror.C_FINISH, null, T0 + 30_000, WorkoutMirror.SRC_WATCH);
            Map<String, Object> rest = WorkoutWatch.state(p, m.state(), T0 + 31_000, 3);
            assertEquals(lang, rest.get("lg"));
            assertPlainValues(rest);
            // the preview nn takes only its own keys
            Object nn = rest.get("nn");
            if (nn instanceof Map) assertFalse(((Map<?, ?>) nn).containsKey("lg"));
        }
        // without a session id too (every non-idle state), and an unknown language is English
        WorkoutMirror.Plan p = frenchBenchCurl("de");
        p.sessionId = "";
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        Map<String, Object> w = WorkoutWatch.state(p, m.state(), T0, 1);
        assertFalse(w.containsKey("sid"));
        assertEquals("en", w.get("lg"));
        // idle states have none: the watch keeps the last one
        assertFalse(WorkoutWatch.idle(T0, 1).containsKey("lg"));
        assertFalse(WorkoutWatch.idle(T0, 1, "s", "save").containsKey("lg"));
        assertFalse(WorkoutWatch.idleSuspended(T0, 1, "s").containsKey("lg"));
    }

    @Test
    public void aFrenchWatchGetsFrenchNamesAndEnglishWhereJsSentNone() {
        WorkoutMirror.Plan p = frenchBenchCurl("fr");
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        m.press(WorkoutMirror.C_START, null, T0, WorkoutMirror.SRC_WATCH);
        m.press(WorkoutMirror.C_FINISH, null, T0 + 30_000, WorkoutMirror.SRC_WATCH);
        Map<String, Object> rest = WorkoutWatch.state(p, m.state(), T0 + 60_000, 7);
        assertEquals("fr", rest.get("lg"));
        assertEquals("Développé couché", rest.get("ex"));
        assertEquals("80 kg", rest.get("w"));
        assertEquals("Développé couché · 80 kg × 8", rest.get("nx"));
        // the curl has no French: its English name and label
        WorkoutMirror.Step curl = p.steps.get(3);
        assertEquals("Curl · 12.5 kg × 10", WorkoutWatch.nextLine(curl, "fr"));
        // the same plan with "watch in English": English names, lg en
        WorkoutMirror.Plan en = frenchBenchCurl("en");
        WorkoutMirror me = WorkoutMirrorTest.started(en);
        Map<String, Object> ready = WorkoutWatch.state(en, me.state(), T0, 1);
        assertEquals("en", ready.get("lg"));
        assertEquals("Bench", ready.get("ex"));
        assertEquals("40 kg", ready.get("w"));
    }
}
