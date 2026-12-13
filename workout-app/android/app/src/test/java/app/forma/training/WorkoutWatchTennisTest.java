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
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.Test;

/**
 * WorkoutWatch.parse of the watch's tennis summary (the tennis design §5.2, §5.4): a well-formed one,
 * every malformed shape (still kept, flagged bad), what is not a summary at all, and input that must
 * never throw.
 */
public class WorkoutWatchTennisTest {

    static final String MID = "tw1765432100";

    /** A summary as Connect IQ hands it over: a Map with Integer numbers and Lists. */
    static Map<String, Object> summary() {
        Map<String, Object> m = new HashMap<>();
        m.put("t", "tennis");
        m.put("p", 1);
        m.put("ws", 7);
        m.put("t0", 123_456);
        m.put("m", MID);
        m.put("v", 1);
        m.put("st", "end");
        m.put("a", 1_765_432_100);
        m.put("b", 1_765_437_900);
        m.put("du", 5_680);
        m.put("f", list(3, 1, 1, 1, 0, 0));
        m.put("g", list(list(6, 4, 0, 0, 0), list(3, 6, 0, 0, 0), list(1, 0, 10, 8, 2)));
        m.put("r", 1);
        m.put("pw", list(78, 65));
        m.put("pl", list(22089984, 71635216, 340017153, 5312768, 67191876, 85005585, 340017425, 290525440, 273699140, 321));
        m.put("pn", 143);
        m.put("ps", list(list(1_765_432_100, 1_765_437_900, 1, 1)));
        m.put("pz", list(list(1_765_435_000, 1_765_435_120)));
        m.put("kc", 812);
        m.put("ha", 141);
        m.put("hm", 178);
        return m;
    }

    static List<Object> list(Object... xs) {
        return new ArrayList<>(Arrays.asList(xs));
    }

    static Map<String, Object> with(Object... kv) {
        Map<String, Object> m = summary();
        for (int k = 0; k < kv.length; k += 2) {
            if (kv[k + 1] == REMOVE) m.remove((String) kv[k]);
            else m.put((String) kv[k], kv[k + 1]);
        }
        return m;
    }

    static final Object REMOVE = new Object();

    static WorkoutWatch.Tennis tennis(Map<String, Object> m) {
        WorkoutWatch.Message msg = WorkoutWatch.parse(m);
        return msg != null ? msg.tennis : null;
    }

    @Test
    public void aWellFormedSummaryIsATennisMessageWithItsIdRevisionAndText() throws Exception {
        WorkoutWatch.Message msg = WorkoutWatch.parse(summary());
        assertNotNull(msg);
        assertTrue(msg.isTennis());
        assertFalse(msg.isCmd() || msg.isHr() || msg.isRec() || msg.isHello() || msg.isBye());
        assertEquals(MID, msg.sid);
        assertEquals(Long.valueOf(7), msg.ws);
        assertEquals(Long.valueOf(123_456), msg.t0);
        WorkoutWatch.Tennis t = msg.tennis;
        assertEquals(MID, t.mid);
        assertEquals(1, t.v);
        assertFalse(t.bad, t.isBad());
        JSONObject o = new JSONObject(t.json);
        assertEquals("tennis", o.getString("t"));
        assertEquals(MID, o.getString("m"));
        assertEquals(1_765_437_900L, o.getLong("b"));
        assertEquals("[[6,4,0,0,0],[3,6,0,0,0],[1,0,10,8,2]]", o.getJSONArray("g").toString());
        assertEquals(10, o.getJSONArray("pl").length());
        assertEquals(812, o.getInt("kc"));
    }

    @Test
    public void numbersAsTheWatchMaySendThem_longsFloatsAndWholeDoubles_areRead() throws Exception {
        WorkoutWatch.Tennis t = tennis(with("v", 2.0, "a", 1_765_432_100L, "b", 1.7654379E9, "r", 1.0f, "pw", list(78L, 65.0)));
        assertNotNull(t);
        assertEquals(2, t.v);
        assertNull(t.bad);
        JSONObject o = new JSONObject(t.json);
        assertEquals("a whole double is written as a whole number", "1765437900", o.get("b").toString());
        assertEquals("1", o.get("r").toString());
    }

    @Test
    public void optionalKeysMayBeMissing_andUnknownOnesAreNotKept() throws Exception {
        WorkoutWatch.Tennis t = tennis(with("st", REMOVE, "pl", REMOVE, "pn", REMOVE, "ps", REMOVE, "pz", REMOVE, "du", REMOVE, "kc", REMOVE, "ha", REMOVE, "hm", REMOVE, "zz", "extra"));
        assertNotNull(t);
        assertNull(t.bad);
        JSONObject o = new JSONObject(t.json);
        assertFalse(o.has("zz"));
        assertFalse(o.has("pl"));
        // du, kc, ha, hm of any shape: JS clamps or drops them
        assertNull(tennis(with("du", "long", "kc", -5, "ha", 400, "hm", list(1))).bad);
        // a format list longer than six (a later watch): the first six are the format
        assertNull(tennis(with("f", list(1, 0, 0, 0, 1, 1, 9))).bad);
        // an empty score (a match ended at 0-0)
        assertNull(tennis(with("g", list(), "pw", list(0, 0), "r", 0)).bad);
        // the longest log and the most parts and pauses
        List<Object> pl = new ArrayList<>();
        for (int k = 0; k < 64; k++) pl.add(Integer.MAX_VALUE);
        List<Object> ps = new ArrayList<>();
        List<Object> pz = new ArrayList<>();
        for (int k = 0; k < 8; k++) {
            ps.add(list(1_765_432_100 + k, 1_765_432_100 + k, k + 1, k % 2));
            pz.add(list(1_765_432_200, 1_765_432_200));
        }
        assertNull(tennis(with("pl", pl, "pn", 960, "ps", ps, "pz", pz)).bad);
        // 12 h exactly
        assertNull(tennis(with("b", 1_765_432_100 + 12 * 3600)).bad);
    }

    @Test
    public void aMalformedBodyWithAValidIdAndRevisionIsKeptAndFlagged() throws Exception {
        Object[][] cases = {
            {"a", REMOVE, "a"},
            {"a", 0, "a"},
            {"b", "x", "a"},
            {"b", 1_765_432_100, "b"},
            {"b", 1_765_432_000, "b"},
            {"b", 1_765_432_100 + 7 * 24 * 3600 + 1, "b"},
            {"a", 1.5, "a"},
            {"st", "done", "st"},
            {"st", 1, "st"},
            {"f", REMOVE, "f"},
            {"f", list(2, 1, 1, 1, 0, 0), "f"},
            {"f", list(3, 1, 1, 1, 0), "f"},
            {"f", list(3, 2, 1, 1, 0, 0), "f"},
            {"f", list(3, 1, 1, 1, 0, 3), "f"},
            {"f", "3,1,1,1,0,0", "f"},
            {"g", REMOVE, "g"},
            {"g", list(list(6, 4, 0, 0, 0), list(6, 4, 0, 0, 0), list(6, 4, 0, 0, 0), list(6, 4, 0, 0, 0)), "g"},
            {"g", list(list(6, 4, 0, 0)), "g"},
            {"g", list(list(6, 4, 0, 0, 4)), "g"},
            {"g", list(list(100, 4, 0, 0, 0)), "g"},
            {"g", list(list(-1, 4, 0, 0, 0)), "g"},
            {"g", list("6-4"), "g"},
            {"r", 3, "r"},
            {"r", REMOVE, "r"},
            {"pw", list(78), "pw"},
            {"pw", list(78, 10_000), "pw"},
            {"pl", "x", "pl"},
            {"pl", list(-1), "pl"},
            {"pl", list(2_147_483_648L), "pl"},
            {"pn", 151, "pn"},
            {"pn", -1, "pn"},
            {"ps", list(list(1, 2, 0, 1)), "ps"},
            {"ps", list(list(2, 1, 1, 1)), "ps"},
            {"ps", list(list(1, 2, 1, 2)), "ps"},
            {"ps", list(list(1, 2, 1)), "ps"},
            {"pz", list(list(5, 4)), "pz"},
            {"pz", list(list(5)), "pz"},
        };
        for (Object[] c : cases) {
            WorkoutWatch.Tennis t = tennis(with((String) c[0], c[1]));
            String what = c[0] + "=" + c[1];
            assertNotNull(what, t);
            assertEquals(what, c[2], t.bad);
            assertTrue(what, t.isBad());
            assertEquals(MID, t.mid);
            JSONObject o = new JSONObject(t.json); // still JSON
            assertEquals(what, MID, o.getString("m"));
        }
        // too many log numbers, parts, pauses
        List<Object> pl = new ArrayList<>();
        for (int k = 0; k < 65; k++) pl.add(1);
        assertEquals("pl", tennis(with("pl", pl)).bad);
        List<Object> ps = new ArrayList<>();
        for (int k = 0; k < 9; k++) ps.add(list(1, 2, 1, 1));
        assertEquals("ps", tennis(with("ps", ps)).bad);
        assertEquals("pz", tennis(with("pz", ps)).bad);
    }

    @Test
    public void aMatchContinuedHoursAfterARestoreIsWellFormed_twelveHoursBoundEachPart() throws Exception {
        // Part 1 from 08:00 to 10:00, then the app closed; "continue" at 20:30 (10.5 h on, under the
        // watch's 12 h, so still its default) until 22:00. From start to end is 14 h: a summary
        // flagged bad here is acknowledged, the watch drops its only copy, and JS never logs it.
        int t = 1_765_432_100;
        List<Object> ps = list(list(t, t + 7_200, 1, 1), list(t + 45_000, t + 50_400, 2, 1));
        WorkoutWatch.Tennis ok = tennis(with("a", t, "b", t + 50_400, "ps", ps, "du", 12_480));
        assertNotNull(ok);
        assertNull(ok.bad);
        JSONObject o = new JSONObject(ok.json);
        assertEquals("[[1765432100,1765439300,1,1],[1765477100,1765482500,2,1]]", o.getJSONArray("ps").toString());
        assertEquals(t + 50_400, o.getLong("b"));
        // A part longer than 12 h is malformed.
        assertEquals("ps", tennis(with("b", t + 50_400, "ps", list(list(t, t + 12 * 3600 + 1, 1, 1)))).bad);
        assertNull(tennis(with("b", t + 50_400, "ps", list(list(t, t + 12 * 3600, 1, 1)))).bad);
        // Without parts the match is one part: 12 h at most from start to end.
        assertEquals("b", tennis(with("b", t + 12 * 3600 + 1, "ps", REMOVE)).bad);
        assertEquals("b", tennis(with("b", t + 12 * 3600 + 1, "ps", list())).bad);
        // From start to end, seven days at most.
        int week = 7 * 24 * 3600;
        assertNull(tennis(with("b", t + week, "ps", list(list(t, t + 7_200, 1, 1), list(t + week - 3600, t + week, 2, 1)))).bad);
        assertEquals("b", tennis(with("b", t + week + 1, "ps", list(list(t, t + 7_200, 1, 1), list(t + week - 3600, t + week + 1, 2, 1)))).bad);
    }

    @Test
    public void aMalformedBodyKeepsWhatCameButBounded() throws Exception {
        Map<String, Object> m = with("r", 9, "zz", "extra", "deep", list(list(list(list(list(list(list(1))))))));
        StringBuilder big = new StringBuilder();
        for (int k = 0; k < 1000; k++) big.append('x');
        m.put("long", big.toString());
        WorkoutWatch.Tennis t = tennis(m);
        assertEquals("r", t.bad);
        JSONObject o = new JSONObject(t.json);
        assertEquals("extra", o.getString("zz"));
        assertEquals(9, o.getInt("r"));
        assertTrue("strings are cut", o.getString("long").length() <= 256);
        assertTrue("nesting is cut", o.getJSONArray("deep").toString().length() < 40);
        // a body far too big keeps its id and revision only
        List<Object> huge = new ArrayList<>();
        for (int k = 0; k < 5_000; k++) huge.add(big.substring(0, 200));
        WorkoutWatch.Tennis cut = tennis(with("r", 9, "junk", huge));
        JSONObject c = new JSONObject(cut.json);
        assertEquals(MID, c.getString("m"));
        assertEquals(1, c.getInt("v"));
        assertTrue(c.getInt("cut") > WorkoutWatch.TENNIS_JSON_MAX);
        assertTrue(cut.json.length() < 200);
        // non-finite numbers, non-string keys, nulls
        Map<Object, Object> odd = new HashMap<>(with("r", 9));
        odd.put(5, "five");
        odd.put("nan", Double.NaN);
        odd.put("inf", Float.POSITIVE_INFINITY);
        odd.put("nul", null);
        odd.put("frac", 1.25);
        WorkoutWatch.Tennis o2 = WorkoutWatch.parse(odd).tennis;
        JSONObject j = new JSONObject(o2.json);
        assertTrue(j.isNull("nan"));
        assertTrue(j.isNull("inf"));
        assertTrue(j.isNull("nul"));
        assertEquals(1.25, j.getDouble("frac"), 0.0);
        assertFalse(j.has("5"));
    }

    /** {@code head}'s keys first, then the rest of {@link #summary} (the order a Map may iterate in). */
    static Map<String, Object> first(Object... head) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int k = 0; k < head.length; k += 2) m.put((String) head[k], head[k + 1]);
        for (Map.Entry<String, Object> e : summary().entrySet()) if (!m.containsKey(e.getKey())) m.put(e.getKey(), e.getValue());
        return m;
    }

    @Test
    public void aWellFormedSummaryIsStoredWhole_whateverTheKeysNobodyChecksHold() throws Exception {
        // A summary that passes every check is one JS can read: its text may not lose a key it checks
        // to an oversized value of a key it does not (du kc ha hm ws t0, the format's extra entries),
        // whichever order the watch's Map hands the keys over in.
        List<Object> many = new ArrayList<>();
        for (int k = 0; k < 3_000; k++) many.add(k);
        List<Object> f = list(3, 1, 1, 1, 0, 0);
        f.add(many);
        for (Map<String, Object> m : Arrays.asList(first("kc", many), first("ws", many), first("du", list(many, many)), first("f", f), first("t0", "x"))) {
            WorkoutWatch.Tennis t = tennis(m);
            assertNotNull(t);
            assertNull(t.bad);
            assertTrue("never cut: " + t.json.length(), t.json.length() < WorkoutWatch.TENNIS_JSON_MAX);
            JSONObject o = new JSONObject(t.json);
            assertFalse(o.has("cut"));
            for (String k : new String[] {"t", "p", "m", "v", "st", "a", "b", "f", "g", "r", "pw", "pl", "pn", "ps", "pz"}) assertTrue(k + " in " + t.json, o.has(k));
            assertEquals(MID, o.getString("m"));
            assertEquals("[[6,4,0,0,0],[3,6,0,0,0],[1,0,10,8,2]]", o.getJSONArray("g").toString());
            assertEquals(10, o.getJSONArray("pl").length());
            assertEquals("the format is its first six entries", "[3,1,1,1,0,0]", o.getJSONArray("f").toString());
            for (String k : new String[] {"ws", "t0", "du", "kc", "ha", "hm"}) assertTrue(k + " is a number or absent", !o.has(k) || o.get(k) instanceof Number);
        }
        // the numbers JS reads stay as they came
        JSONObject plain = new JSONObject(tennis(summary()).json);
        assertEquals(5_680, plain.getInt("du"));
        assertEquals(812, plain.getInt("kc"));
        assertEquals(7, plain.getInt("ws"));
        assertEquals(123_456, plain.getInt("t0"));
    }

    @Test
    public void notASummaryAtAll_noValidIdOrRevision_aLiveScore_orAnotherProtocol() {
        assertNull("no id", WorkoutWatch.parse(with("m", REMOVE)));
        assertNull(WorkoutWatch.parse(with("m", "tw12")));
        assertNull(WorkoutWatch.parse(with("m", "tw123456789012")));
        assertNull(WorkoutWatch.parse(with("m", "s1")));
        assertNull(WorkoutWatch.parse(with("m", 1765432100)));
        assertNull("no revision", WorkoutWatch.parse(with("v", REMOVE)));
        assertNull(WorkoutWatch.parse(with("v", 0)));
        assertNull(WorkoutWatch.parse(with("v", 1000)));
        assertNull(WorkoutWatch.parse(with("v", 1.5)));
        assertNull(WorkoutWatch.parse(with("v", "1")));
        assertNull("the v1 phone ignores a live score", WorkoutWatch.parse(with("st", "live")));
        assertNull("p is required", WorkoutWatch.parse(with("p", REMOVE)));
        assertNull(WorkoutWatch.parse(with("p", 2)));
        // the shortest and longest ids, and v 999
        assertNotNull(WorkoutWatch.parse(with("m", "tw123456789")));
        assertNotNull(WorkoutWatch.parse(with("m", "tw12345678901")));
        assertEquals(999, WorkoutWatch.parse(with("v", 999)).tennis.v);
    }

    @Test
    public void theOtherMessagesParseAsBefore() {
        Map<String, Object> hello = new HashMap<>();
        hello.put("t", "hello");
        hello.put("p", 1);
        hello.put("av", 4);
        WorkoutWatch.Message h = WorkoutWatch.parse(hello);
        assertTrue(h.isHello());
        assertNull(h.tennis);
        assertFalse(h.isTennis());
        Map<String, Object> hr = new HashMap<>();
        hr.put("t", "hr");
        hr.put("p", 1);
        hr.put("sid", MID);
        hr.put("g", 1);
        hr.put("o", 0);
        hr.put("e", 5_000);
        hr.put("h", list(120, 121));
        WorkoutWatch.Message b = WorkoutWatch.parse(hr);
        assertTrue("a match's heart rate is an ordinary hr batch", b.isHr());
        assertEquals(MID, b.hr.sid);
        Map<String, Object> rec = new HashMap<>();
        rec.put("t", "rec");
        rec.put("p", 1);
        rec.put("sid", MID);
        rec.put("st", "saved");
        assertTrue(WorkoutWatch.parse(rec).isRec());
        assertTrue(WorkoutWatch.isTennisSid(MID));
        assertTrue(WorkoutWatch.isTennisSid("tw1"));
        assertFalse(WorkoutWatch.isTennisSid("tw"));
        assertFalse(WorkoutWatch.isTennisSid("twa1765432100"));
        assertFalse(WorkoutWatch.isTennisSid("aB3dE5gH7jK9"));
        assertFalse(WorkoutWatch.isTennisSid(null));
    }

    @Test
    public void aMapThatCannotBeReadIsNotAMessage() {
        // a sorted map with keys of another type throws on get("p")
        Map<Object, Object> sorted = new TreeMap<>();
        sorted.put(1, 2);
        assertNull(WorkoutWatch.parse(sorted));
    }

    /** Random values of every shape in every key: parse never throws, and whatever it returns is JSON. */
    @Test
    public void malformedInputNeverThrows() throws Exception {
        Random rnd = new Random(42);
        String[] keys = WorkoutWatch.TENNIS_KEYS.toArray(new String[0]);
        int good = 0;
        int bad = 0;
        for (int n = 0; n < 4_000; n++) {
            Map<String, Object> m = summary();
            int changes = 1 + rnd.nextInt(4);
            for (int c = 0; c < changes; c++) {
                String k = keys[rnd.nextInt(keys.length)];
                if (k.equals("t") || k.equals("p")) continue;
                m.put(k, junk(rnd, 0));
            }
            WorkoutWatch.Message msg = WorkoutWatch.parse(m);
            if (msg == null) continue;
            assertTrue(msg.isTennis());
            new JSONObject(msg.tennis.json);
            if (msg.tennis.isBad()) bad++;
            else good++;
        }
        assertTrue(good > 100);
        assertTrue(bad > 1_000);
        // whole random maps
        for (int n = 0; n < 2_000; n++) {
            Object o = junk(rnd, 0);
            WorkoutWatch.parse(o);
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("t", "tennis");
            m.put("p", 1);
            m.put("m", MID);
            m.put("v", 1);
            for (int c = 0; c < 6; c++) m.put(keys[rnd.nextInt(keys.length)], junk(rnd, 0));
            m.put("t", "tennis");
            m.put("p", 1);
            WorkoutWatch.parse(m);
        }
    }

    static Object junk(Random rnd, int depth) {
        switch (rnd.nextInt(depth > 3 ? 9 : 12)) {
            case 0:
                return null;
            case 1:
                return rnd.nextInt(2000) - 500;
            case 2:
                return rnd.nextLong();
            case 3:
                return rnd.nextDouble() * 1e10 - 1e9;
            case 4:
                return new double[] {Double.NaN, Double.POSITIVE_INFINITY, -0.0, 1e300}[rnd.nextInt(4)];
            case 5:
                return "s" + rnd.nextInt(100);
            case 6:
                return rnd.nextBoolean();
            case 7:
                return (float) rnd.nextGaussian();
            case 8:
                return rnd.nextInt(4);
            case 9: {
                List<Object> l = new ArrayList<>();
                int n = rnd.nextInt(rnd.nextInt(10) == 0 ? 200 : 7);
                for (int k = 0; k < n; k++) l.add(junk(rnd, depth + 1));
                return l;
            }
            case 10: {
                Map<Object, Object> m = new HashMap<>();
                int n = rnd.nextInt(5);
                for (int k = 0; k < n; k++) m.put(rnd.nextBoolean() ? "k" + k : (Object) k, junk(rnd, depth + 1));
                return m;
            }
            default: {
                Object[] a = new Object[rnd.nextInt(6)];
                for (int k = 0; k < a.length; k++) a[k] = junk(rnd, depth + 1);
                return a;
            }
        }
    }

    // ---- the shared golden fixture ---------------------------------------------------------------

    /**
     * The golden fixture's summary (garmin/tools/fixtures/tennis-golden.json, the one fixture every
     * side reads): garmin/tools/tennis-run.test.mjs plays the golden log through the watch app's
     * TennisRun, Recorder, Session and Link and checks that the summary it sends is this one, ws and
     * t0 aside. Null when the file is not found.
     */
    static JSONObject goldenSummary() throws Exception {
        for (String base : new String[] {"../..", "../../workout-app", ".", "workout-app"}) {
            File f = new File(base, "garmin/tools/fixtures/tennis-golden.json");
            if (!f.isFile()) continue;
            JSONObject root = new JSONObject(new String(Files.readAllBytes(f.toPath()), StandardCharsets.UTF_8));
            if (root.has("summary")) return root.getJSONObject("summary");
        }
        return null;
    }

    /** JSON as Connect IQ delivers a Monkey C Dictionary: a Map, Lists, Integers (Longs when too big). */
    static Object watchValue(Object j) {
        if (j instanceof JSONObject) {
            Map<String, Object> m = new HashMap<>();
            JSONObject o = (JSONObject) j;
            for (Iterator<String> it = o.keys(); it.hasNext(); ) {
                String k = it.next();
                m.put(k, watchValue(o.opt(k)));
            }
            return m;
        }
        if (j instanceof JSONArray) {
            List<Object> l = new ArrayList<>();
            JSONArray a = (JSONArray) j;
            for (int k = 0; k < a.length(); k++) l.add(watchValue(a.opt(k)));
            return l;
        }
        if (j instanceof Number) {
            long v = ((Number) j).longValue();
            return v == (int) v ? (Object) (int) v : (Object) v;
        }
        return j;
    }

    @Test
    public void theGoldenSummaryIsWellFormed() throws Exception {
        JSONObject s = goldenSummary();
        assertNotNull("no tennis-golden.json with a summary", s);
        WorkoutWatch.Tennis t = tennis(cast(watchValue(s)));
        assertNotNull(t);
        assertNull(t.bad);
        JSONObject back = new JSONObject(t.json);
        for (String k : new String[] {"m", "v", "a", "b", "du", "f", "g", "r", "pw", "pl", "pn", "ps", "pz", "kc", "ha", "hm"}) {
            assertEquals(k, s.get(k).toString(), back.get(k).toString());
        }
    }

    /**
     * The summary as the watch sends it (TennisRun.resend puts this run's ws and t0 in) parses as a
     * match, not as the watch showing the phone workout; a hello marked tn:1 does not count either.
     */
    @Test
    public void theSummaryAsTheWatchSendsItParses() throws Exception {
        JSONObject s = goldenSummary();
        assertNotNull("no tennis-golden.json with a summary", s);
        Map<String, Object> sent = cast(watchValue(s));
        sent.put("ws", 1765432000);
        sent.put("t0", 123456);
        WorkoutWatch.Message msg = WorkoutWatch.parse(sent);
        assertNotNull(msg);
        assertTrue(msg.isTennis());
        assertNull(msg.tennis.bad);
        assertEquals(Long.valueOf(1765432000L), msg.ws);
        assertEquals(Long.valueOf(123456L), msg.t0);
        assertFalse(msg.tennisOnTop);
        assertFalse(GarminLink.showsWorkout(msg));
        assertEquals("tw1765432100", msg.tennis.mid);

        Map<String, Object> hello = new HashMap<>();
        hello.put("t", "hello");
        hello.put("p", 1);
        hello.put("ws", 1765432000);
        hello.put("tn", 1);
        WorkoutWatch.Message h = WorkoutWatch.parse(hello);
        assertNotNull(h);
        assertTrue(h.tennisOnTop);
        assertFalse(GarminLink.showsWorkout(h));
        hello.remove("tn");
        assertTrue(GarminLink.showsWorkout(WorkoutWatch.parse(hello)));
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> cast(Object o) {
        return (Map<String, Object>) o;
    }
}
