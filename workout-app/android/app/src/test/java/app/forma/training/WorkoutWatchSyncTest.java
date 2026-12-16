package app.forma.training;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Sync v4 (D38, design §10.2): the phone side of every case in the shared fixture's {@code watch}
 * section (src/features/focus/__fixtures__/liveView.json, built by liveViewCases.ts). Per case:
 * WorkoutSession starts from the case's plan and snapshot with the case's WatchAck for the watch;
 * each batch is handed to {@link WorkoutSession#pressWatchBatch} at its receipt time, and the
 * commands queued, the entries, the ack and the reply the watch gets (GarminLink.outgoing at level
 * 4, compared on every key but {@code ts wt rv}) must equal what JS's resolveWatchBatch and
 * toWatchState / withWatchSync produced. Then {@code js}: JS's snapshot reaches the phone
 * (start(), as JS sends a changed plan) and the ack and the push must match. Legacy cases (a 3.0.1
 * phone) have no batches and are skipped; phone-only cases (a hand-written message) run here.
 */
public class WorkoutWatchSyncTest {

    static final long DEVICE = 1L;
    /** Keys that differ by design: the clock at the moment of the send and the phone's own revision. */
    static final Set<String> IGNORED = new HashSet<>(Arrays.asList("ts", "wt", "rv"));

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

    @Test
    public void everyWatchCaseOfTheSharedFixtureRunsTheSameOnThePhone() throws Exception {
        File f = WorkoutLiveViewTest.fixture();
        assertNotNull("liveView.json not found", f);
        JSONObject root = new JSONObject(new String(Files.readAllBytes(f.toPath()), StandardCharsets.UTF_8));
        JSONObject plans = root.getJSONObject("plans");
        JSONArray cases = root.getJSONObject("watch").getJSONArray("cases");
        assertTrue(cases.length() >= 25);
        List<String> failures = new ArrayList<>();
        int ran = 0;
        int batches = 0;
        for (int i = 0; i < cases.length(); i++) {
            JSONObject c = cases.getJSONObject(i);
            if (c.optBoolean("legacy", false)) continue;
            setUp();
            String name = c.getString("id") + " (" + c.getString("name") + ")";
            batches += run(name, plans.getJSONObject(c.getString("plan")), c, failures);
            ran++;
        }
        assertTrue("cases run: " + ran, ran >= 25);
        assertTrue("batches: " + batches, batches >= 25);
        assertTrue(failures.size() + " differences:\n" + String.join("\n", failures), failures.isEmpty());
    }

    /** One case; returns the number of batches it replayed. */
    private int run(String name, JSONObject plan, JSONObject c, List<String> failures) throws Exception {
        JSONArray bs = c.getJSONArray("batches");
        long first = bs.length() > 0 ? bs.getJSONObject(0).getLong("receivedAt") : c.getJSONObject("snapshot").getLong("updatedAt");
        h.now = first;
        WatchSync.Ack ack = WatchSync.Ack.fromJson(c.optJSONObject("ack"));
        if (ack != null) h.prefs.edit().putString("watchAck." + DEVICE, ack.toJson().toString()).apply();
        if (!WorkoutSession.start(null, plan, c.getJSONObject("snapshot"))) {
            failures.add(name + ": start refused");
            return 0;
        }
        for (int k = 0; k < bs.length(); k++) {
            JSONObject b = bs.getJSONObject(k);
            String at = name + " batch " + k;
            long R = b.getLong("receivedAt");
            h.now = R;
            WorkoutWatch.Message msg = WorkoutWatch.parse(toMap(b.getJSONObject("msg")));
            if (msg == null || !msg.isBatch()) {
                failures.add(at + ": not parsed as a batch");
                continue;
            }
            WatchSync.Result r = WorkoutSession.pressWatchBatch(null, DEVICE, msg, R);
            compareCommands(failures, at, b.getJSONArray("commands"), r.commands);
            compareEntries(failures, at, b.getJSONArray("entries"), r.entries);
            compareAck(failures, at, b.getJSONObject("ack"), WorkoutSession.watchAck(null, DEVICE));
            compareState(failures, at + " reply", b.getJSONObject("reply"), sent(R));
        }
        JSONObject js = c.optJSONObject("js");
        if (js != null) {
            long at = js.getLong("at");
            h.now = at;
            int watches = h.watch.size();
            if (!WorkoutSession.start(null, js.getJSONObject("plan"), js.getJSONObject("snapshot"))) failures.add(name + " js: start refused");
            compareAck(failures, name + " js", js.getJSONObject("ack"), WorkoutSession.watchAck(null, DEVICE));
            if (!js.isNull("push")) {
                if (h.watch.size() == watches) failures.add(name + " js: no state pushed");
                else compareState(failures, name + " js push", js.getJSONObject("push"), outgoing(h.watch.get(h.watch.size() - 1), at));
            }
        }
        return bs.length();
    }

    /** What the watch gets now: the session's state, as GarminLink sends it to a level-4 device. */
    private Map<String, Object> sent(long now) {
        return outgoing(WorkoutSession.watchState(null), now);
    }

    private static Map<String, Object> outgoing(Map<String, Object> state, long now) {
        return GarminLink.outgoing(state, null, WorkoutSession.watchAck(null, DEVICE), WorkoutWatch.SYNC_LEVEL, now);
    }

    // ---- comparisons ---------------------------------------------------------------------------

    private static void compareCommands(List<String> failures, String at, JSONArray want, List<WorkoutMirror.Command> got) throws Exception {
        if (want.length() != got.size()) {
            failures.add(at + ": " + got.size() + " commands, want " + want.length() + " " + want + " got " + WorkoutSessionJson.commands(got));
            return;
        }
        for (int k = 0; k < want.length(); k++) compareJson(failures, at + " command " + k, want.getJSONObject(k), WorkoutSessionJson.command(got.get(k)));
    }

    private static void compareEntries(List<String> failures, String at, JSONArray want, List<WatchSync.EntryResult> got) throws Exception {
        if (want.length() != got.size()) {
            failures.add(at + ": " + got.size() + " entries, want " + want.length());
            return;
        }
        for (int k = 0; k < want.length(); k++) {
            JSONObject w = want.getJSONObject(k);
            WatchSync.EntryResult e = got.get(k);
            JSONObject g = new JSONObject().put("q", e.q).put("applied", e.applied);
            if (e.at != null) g.put("at", e.at);
            compareJson(failures, at + " entry " + k, w, g);
        }
    }

    private static void compareAck(List<String> failures, String at, JSONObject want, WatchSync.Ack got) throws Exception {
        if (got == null) {
            failures.add(at + ": no ack");
            return;
        }
        compareJson(failures, at + " ack", want, got.toJson());
    }

    private static void compareState(List<String> failures, String at, JSONObject want, Map<String, Object> got) throws Exception {
        Map<String, Object> w = toMap(want);
        Map<String, Object> g = new LinkedHashMap<>(got);
        for (String k : IGNORED) {
            w.remove(k);
            g.remove(k);
        }
        // 3.2.0 (lane L1): a fixture built before toWatchState sent lg has none; once it has, lg is compared
        if (!w.containsKey("lg") && got.containsKey("lg")) g.remove("lg");
        diff(failures, at, w, g);
    }

    private static void compareJson(List<String> failures, String at, JSONObject want, JSONObject got) throws Exception {
        diff(failures, at, toMap(want), toMap(got));
    }

    @SuppressWarnings("unchecked")
    private static void diff(List<String> failures, String at, Map<String, Object> want, Map<String, Object> got) {
        Set<String> keys = new TreeSet<>(want.keySet());
        keys.addAll(got.keySet());
        for (String k : keys) {
            Object w = want.get(k);
            Object g = got.get(k);
            if (w instanceof Map && g instanceof Map) {
                diff(failures, at + "." + k, (Map<String, Object>) w, (Map<String, Object>) g);
                continue;
            }
            if (!same(w, g)) failures.add(at + ": " + k + " want " + w + " got " + g);
        }
    }

    private static boolean same(Object a, Object b) {
        if (a == null || b == null) return a == b;
        if (a instanceof Number && b instanceof Number) return ((Number) a).doubleValue() == ((Number) b).doubleValue();
        if (a instanceof List && b instanceof List) {
            List<?> x = (List<?>) a;
            List<?> y = (List<?>) b;
            if (x.size() != y.size()) return false;
            for (int i = 0; i < x.size(); i++) if (!same(x.get(i), y.get(i))) return false;
            return true;
        }
        return a.equals(b);
    }

    /** JSON as the Connect IQ SDK hands a message over: Maps, Lists, Integer / Long / Double, String. */
    static Map<String, Object> toMap(JSONObject o) throws Exception {
        Map<String, Object> m = new LinkedHashMap<>();
        Iterator<String> it = o.keys();
        while (it.hasNext()) {
            String k = it.next();
            Object v = plain(o.get(k));
            if (v != null) m.put(k, v);
        }
        return m;
    }

    private static Object plain(Object v) throws Exception {
        if (v == JSONObject.NULL) return null;
        if (v instanceof JSONObject) return toMap((JSONObject) v);
        if (v instanceof JSONArray) {
            JSONArray a = (JSONArray) v;
            List<Object> out = new ArrayList<>(a.length());
            for (int i = 0; i < a.length(); i++) out.add(plain(a.get(i)));
            return out;
        }
        return v;
    }
}
