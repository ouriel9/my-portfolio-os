package app.forma.training;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import org.json.JSONObject;
import org.junit.Test;

/**
 * AC-U4: the Java mirror of {@code liveView()} gets the same result as src/features/focus/liveView.ts
 * on every case of the shared fixture src/features/focus/__fixtures__/liveView.json (format:
 * docs/V3-CONTRACTS.md §11.3), plus the native-only parts (the undo offer needs the newest native
 * undo entry to be that LOG; sets logged natively end GO · intro).
 */
public class WorkoutLiveViewTest {

    static final long T0 = WorkoutMirrorTest.T0;

    /** src/features/focus/__fixtures__/liveView.json from the module directory (android/app) or the repo root. */
    static File fixture() {
        String rel = "src/features/focus/__fixtures__/liveView.json";
        for (String base : new String[] { "../..", "../../workout-app", ".", "workout-app" }) {
            File f = new File(base, rel);
            if (f.isFile()) return f;
        }
        return null;
    }

    @Test
    public void everyCaseOfTheSharedFixtureMatchesTheJsSelector() throws Exception {
        File f = fixture();
        assertNotNull("liveView.json not found", f);
        JSONObject root = new JSONObject(new String(Files.readAllBytes(f.toPath()), StandardCharsets.UTF_8));
        assertEquals(1, root.getInt("version"));
        JSONObject k = root.getJSONObject("constants");
        assertEquals(WorkoutMirror.LOG_GUARD_MS, k.getLong("LOG_GUARD_MS"));
        assertEquals(WorkoutMirror.START_GUARD_MS, k.getLong("START_GUARD_MS"));
        assertEquals(WorkoutMirror.SET_GUARD_MS, k.getLong("SET_GUARD_MS"));
        assertEquals(WorkoutLiveView.LAST10_MS, k.getLong("LAST10_MS"));
        assertEquals(WorkoutLiveView.LATE_MS, k.getLong("LATE_MS"));
        JSONObject plans = root.getJSONObject("plans");
        org.json.JSONArray cases = root.getJSONArray("cases");
        assertTrue(cases.length() >= 50);
        List<String> failures = new ArrayList<>();
        for (int i = 0; i < cases.length(); i++) {
            JSONObject c = cases.getJSONObject(i);
            String name = c.getString("name");
            WorkoutMirror.Plan plan = WorkoutSessionJson.plan(plans.getJSONObject(c.getString("plan")));
            WorkoutMirror.Snapshot snap = WorkoutSessionJson.snapshot(c.getJSONObject("snapshot"));
            assertNotNull(name + ": plan", plan);
            assertNotNull(name + ": snapshot", snap);
            WorkoutLiveView v = WorkoutLiveView.of(plan, snap, c.getLong("now"));
            compare(failures, name, c.getJSONObject("expect"), v);
        }
        assertTrue(String.join("\n", failures), failures.isEmpty());
    }

    /**
     * 3.0.1 (§2.6): the start-then-done guards agree. Each press case starts from the snapshot JS
     * had, replays the card's, the watch's and the music buttons' commands through
     * {@link WorkoutMirror#press} and must reach the view the JS reducer reached with the same
     * commands (liveViewCases.ts PRESS_CASES).
     */
    @Test
    public void everyPressCaseOfTheSharedFixtureReachesTheJsView() throws Exception {
        File f = fixture();
        assertNotNull("liveView.json not found", f);
        JSONObject root = new JSONObject(new String(Files.readAllBytes(f.toPath()), StandardCharsets.UTF_8));
        JSONObject plans = root.getJSONObject("plans");
        org.json.JSONArray presses = root.getJSONArray("presses");
        assertTrue(presses.length() >= 12);
        List<String> failures = new ArrayList<>();
        for (int i = 0; i < presses.length(); i++) {
            JSONObject c = presses.getJSONObject(i);
            String name = c.getString("name");
            WorkoutMirror.Plan plan = WorkoutSessionJson.plan(plans.getJSONObject(c.getString("plan")));
            WorkoutMirror.Snapshot snap = WorkoutSessionJson.snapshot(c.getJSONObject("snapshot"));
            assertNotNull(name + ": plan", plan);
            assertNotNull(name + ": snapshot", snap);
            WorkoutMirror m = new WorkoutMirror();
            assertTrue(name + ": start", m.start(plan, snap));
            org.json.JSONArray cmds = c.getJSONArray("commands");
            for (int k = 0; k < cmds.length(); k++) {
                JSONObject p = cmds.getJSONObject(k);
                Double r = p.has("r") && !p.isNull("r") ? p.getDouble("r") : null;
                String id = p.has("id") && !p.isNull("id") ? p.getString("id") : null;
                assertNotNull(name + ": command " + k, m.press(p.getString("c"), null, id, r, null, false, p.getLong("at"), p.getString("source")));
            }
            compare(failures, name, c.getJSONObject("expect"), WorkoutLiveView.of(m, c.getLong("now")));
        }
        assertTrue(String.join("\n", failures), failures.isEmpty());
    }

    /** D38, sync v4: the watch's commands carry {@code wg} and {@code uk} (design §5.4). */
    @Test
    public void everyV4PressCaseOfTheSharedFixtureReachesTheJsView() throws Exception {
        File f = fixture();
        assertNotNull("liveView.json not found", f);
        JSONObject root = new JSONObject(new String(Files.readAllBytes(f.toPath()), StandardCharsets.UTF_8));
        JSONObject plans = root.getJSONObject("plans");
        org.json.JSONArray presses = root.getJSONArray("pressesV4");
        assertTrue(presses.length() >= 4);
        List<String> failures = new ArrayList<>();
        for (int i = 0; i < presses.length(); i++) {
            JSONObject c = presses.getJSONObject(i);
            String name = c.getString("name");
            WorkoutMirror.Plan plan = WorkoutSessionJson.plan(plans.getJSONObject(c.getString("plan")));
            WorkoutMirror.Snapshot snap = WorkoutSessionJson.snapshot(c.getJSONObject("snapshot"));
            WorkoutMirror m = new WorkoutMirror();
            assertTrue(name + ": start", m.start(plan, snap));
            org.json.JSONArray cmds = c.getJSONArray("commands");
            for (int k = 0; k < cmds.length(); k++) {
                JSONObject p = cmds.getJSONObject(k);
                Double r = p.has("r") && !p.isNull("r") ? p.getDouble("r") : null;
                String id = p.has("id") && !p.isNull("id") ? p.getString("id") : null;
                String uk = p.has("uk") && !p.isNull("uk") ? p.getString("uk") : null;
                boolean wg = p.optInt("wg", 0) == 1;
                assertNotNull(name + ": command " + k, m.press(p.getString("c"), null, id, r, null, false, p.getLong("at"), p.getString("source"), null, wg, uk));
            }
            compare(failures, name, c.getJSONObject("expect"), WorkoutLiveView.of(m, c.getLong("now")));
        }
        assertTrue(String.join("\n", failures), failures.isEmpty());
    }

    private static void compare(List<String> failures, String name, JSONObject e, WorkoutLiveView v) throws Exception {
        check(failures, name, "state", e.getString("state"), v.state);
        check(failures, name, "setId", str(e, "setId"), v.setId);
        check(failures, name, "loggedSetId", str(e, "loggedSetId"), v.loggedSetId);
        check(failures, name, "last10", e.getBoolean("last10"), v.last10);
        check(failures, name, "late", e.getBoolean("late"), v.late);
        check(failures, name, "intro", e.getBoolean("intro"), v.intro);
        check(failures, name, "nextExercise", e.getBoolean("nextExercise"), v.nextExercise);
        check(failures, name, "started", e.getBoolean("started"), v.started);
        check(failures, name, "lastSet", e.getBoolean("lastSet"), v.lastSet);
        check(failures, name, "superset", e.getBoolean("superset"), v.superset);
        check(failures, name, "drop", e.getBoolean("drop"), v.drop);
        check(failures, name, "paused", e.getBoolean("paused"), v.paused);
        check(failures, name, "pr", e.getBoolean("pr"), v.pr);
        check(failures, name, "justLogged", e.getBoolean("justLogged"), v.justLogged);
        check(failures, name, "goAt", lng(e, "goAt"), v.goAt);
        check(failures, name, "restLeftMs", lng(e, "restLeftMs"), v.restLeftMs);
        check(failures, name, "lateMs", lng(e, "lateMs"), v.lateMs);
        if (e.isNull("go")) {
            check(failures, name, "go", null, v.go == null ? null : "values");
        } else {
            JSONObject go = e.getJSONObject("go");
            if (v.go == null) {
                failures.add(name + ": go expected " + go + ", got null");
            } else {
                check(failures, name, "go.reps", go.isNull("reps") ? null : (Object) go.getInt("reps"), v.go.reps);
                Double kg = go.isNull("weightKg") ? null : go.getDouble("weightKg");
                check(failures, name, "go.weightKg", kg, v.go.weightKg);
            }
        }
    }

    private static String str(JSONObject o, String k) throws Exception {
        return o.isNull(k) ? null : o.getString(k);
    }

    private static Long lng(JSONObject o, String k) throws Exception {
        return o.isNull(k) ? null : o.getLong(k);
    }

    private static void check(List<String> failures, String name, String key, Object expected, Object actual) {
        boolean same = expected == null ? actual == null : actual != null && (expected instanceof Number && actual instanceof Number
            ? ((Number) expected).doubleValue() == ((Number) actual).doubleValue()
            : expected.equals(actual));
        if (!same) failures.add(name + ": " + key + " expected " + expected + ", got " + actual);
    }

    // ---- native-only ---------------------------------------------------------------------------

    @Test
    public void theUndoSetNamesTheLoggedSetOnlyWhileTheNewestNativeEntryIsThatLog() {
        WorkoutMirror m = WorkoutMirrorTest.started(WorkoutMirrorTest.benchCurl());
        m.press(WorkoutMirror.C_LOG, null, "w1", null, null, false, T0 + 5_000L, WorkoutMirror.SRC_NOTIFICATION);
        WorkoutLiveView v = WorkoutLiveView.of(m, T0 + 6_000L);
        assertEquals(WorkoutLiveView.REST, v.state);
        assertTrue(v.justLogged);
        assertEquals("w1", v.undoSetId);
        // +30 s is no undo entry (as in machine.ts): the LOG is still the newest
        m.press(WorkoutMirror.C_ADJUST_REST, 30.0, "b1", null, null, false, T0 + 7_000L, WorkoutMirror.SRC_NOTIFICATION);
        v = WorkoutLiveView.of(m, T0 + 8_000L);
        assertEquals("w1", v.undoSetId);
        // a newer native entry that is not that LOG: no set to name
        WorkoutLiveView other = WorkoutLiveView.of(m.plan(), m.state(), T0 + 8_000L, false, null, true);
        assertNull(other.undoSetId);
        // 3.0.1: no 15 s window any more (the card's first action is never undo, §4.7)
        assertEquals("w1", WorkoutLiveView.of(m, T0 + 5_000L + 60_000L).undoSetId);
    }

    @Test
    public void aSetLoggedNativelyEndsTheIntroBeforeJsCountsIt() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        p.exerciseSets = new ArrayList<>();
        p.exerciseSets.add(new WorkoutMirror.ExerciseSets(3, 0));
        p.exerciseSets.add(new WorkoutMirror.ExerciseSets(1, 0));
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        assertTrue(WorkoutLiveView.of(m, T0 + 1_000L).intro);
        m.press(WorkoutMirror.C_LOG, null, "w1", null, null, false, T0 + 5_000L, WorkoutMirror.SRC_NOTIFICATION);
        WorkoutLiveView go = WorkoutLiveView.of(m, T0 + 5_000L + 121_000L); // the rest is over
        assertEquals(WorkoutLiveView.GO, go.state);
        assertTrue(go.late);
        assertFalse(go.intro); // JS still says done 0 for bench, the native log counts
    }

    @Test
    public void aRestWithoutEndIsGoAtOnceAndNeverLate() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        WorkoutMirror m = WorkoutMirrorTest.started(p);
        m.press(WorkoutMirror.C_LOG, null, "w1", null, null, false, T0 + 5_000L, WorkoutMirror.SRC_NOTIFICATION);
        WorkoutMirror.Snapshot s = m.state().copy();
        s.restEndsAt = null;
        WorkoutLiveView v = WorkoutLiveView.of(p, s, T0 + 600_000L);
        assertEquals(WorkoutLiveView.GO, v.state);
        assertFalse(v.late);
        assertNull(v.lateMs);
        assertTrue(v.superset); // a 0 s transition after a logged set; v2 plans say nothing else
    }

    @Test
    public void doneHasNoValues() {
        WorkoutMirror.Plan p = WorkoutMirrorTest.benchCurl();
        WorkoutMirror.Snapshot s = WorkoutMirrorTest.ready(p, 0, 0, T0);
        s.phase = WorkoutMirror.DONE;
        WorkoutLiveView v = WorkoutLiveView.of(p, s, T0);
        assertTrue(v.done());
        assertNull(v.setId);
        assertNull(v.go);
        assertNull(v.goAt);
        assertNull(v.undoSetId);
    }
}
