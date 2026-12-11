package app.forma.training;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/** WatchMetrics (Garmin 2b, V3-SPEC §7.3–7.4): anchoring, the ack, the files JS drains. */
public class WatchMetricsTest {

    static final long T = 1_760_000_000_000L; // a phone wall-clock time
    private File dir;

    @Before
    public void setUp() throws IOException {
        dir = Files.createTempDirectory("watch-metrics").toFile();
    }

    @After
    public void tearDown() {
        File[] files = dir.listFiles();
        if (files != null) for (File f : files) f.delete();
        dir.delete();
    }

    static WorkoutWatch.Hr hr(String sid, int g, int o, long e, Integer kc, int... h) {
        return new WorkoutWatch.Hr(sid, g, o, h, e, kc, null);
    }

    static int[] range(int s, int e) {
        return new int[] {s, e};
    }

    static String ranges(List<int[]> r) {
        StringBuilder sb = new StringBuilder();
        for (int[] x : r) sb.append('[').append(x[0]).append(',').append(x[1]).append(')');
        return sb.toString();
    }

    @Test
    public void theLeastDelayedBatchSetsTheAnchor() throws Exception {
        assertEquals(T - 5_000, WatchMetrics.anchorOf(Long.MAX_VALUE, T, 5_000));
        assertEquals(T - 5_000, WatchMetrics.anchorOf(T - 5_000, T + 6_000, 10_000)); // 1 s late: kept
        assertEquals(T - 5_200, WatchMetrics.anchorOf(T - 5_000, T + 4_800, 10_000)); // earlier: wins
        assertEquals(T, WatchMetrics.anchorOf(Long.MAX_VALUE, T, -3)); // a negative e reads 0
    }

    @Test
    public void rangesMergeIdempotentlyAndHnStopsAtTheFirstGap() throws Exception {
        List<int[]> r = new ArrayList<>();
        r = WatchMetrics.merge(r, 0, 5);
        r = WatchMetrics.merge(r, 5, 10); // touching: one range
        assertEquals("[0,10)", ranges(r));
        r = WatchMetrics.merge(r, 15, 20); // a gap (a lost batch)
        assertEquals("[0,10)[15,20)", ranges(r));
        assertEquals(10, WatchMetrics.contiguousEnd(r)); // the watch rewinds to 10
        r = WatchMetrics.merge(r, 0, 5); // a resend of what is stored: nothing changes
        assertEquals("[0,10)[15,20)", ranges(r));
        r = WatchMetrics.merge(r, 10, 15); // the resent gap
        assertEquals("[0,20)", ranges(r));
        assertEquals(20, WatchMetrics.contiguousEnd(r));
        r = WatchMetrics.merge(r, 30, 30); // empty: nothing
        assertEquals("[0,20)", ranges(r));
        assertEquals(0, WatchMetrics.contiguousEnd(new ArrayList<>()));
        List<int[]> back = WatchMetrics.merge(WatchMetrics.merge(new ArrayList<>(), 40, 50), 10, 20);
        assertEquals("[10,20)[40,50)", ranges(back)); // inserted in order
        assertEquals("[5,60)", ranges(WatchMetrics.merge(back, 5, 60))); // covers both
    }

    @Test
    public void aBatchIsStoredAnchoredAndAcked() throws Exception {
        WatchMetrics w = new WatchMetrics(dir);
        // 5 samples at offsets 0..4, sent 5.3 s into the segment, received at T
        WatchMetrics.Update u = w.onHr(hr("abc", 1, 0, 5_300, 3, 90, 91, 0, 93, 0), T);
        assertNotNull(u);
        assertEquals("abc", u.sid);
        assertEquals(1, u.g);
        assertEquals(Integer.valueOf(93), u.bpm); // the newest non-zero sample
        assertEquals(T - 5_300 + 3_000, u.at); // anchor + 3 s
        assertEquals(Integer.valueOf(3), u.kcal);
        assertArrayEquals(new int[] {1, 5}, w.ackFor("abc"));

        JSONObject r = w.read("abc");
        JSONArray lines = r.getJSONArray("lines");
        assertEquals(1, lines.length());
        JSONObject l = lines.getJSONObject(0);
        assertEquals("hr", l.getString("t"));
        assertEquals(1, l.getLong("n"));
        assertEquals(0, l.getInt("o"));
        assertEquals(5, l.getJSONArray("h").length());
        assertEquals(T, l.getLong("at"));
        assertEquals(T - 5_300, l.getLong("a"));
        assertEquals(1, r.getLong("upTo"));
        JSONObject seg = r.getJSONArray("segments").getJSONObject(0);
        assertEquals(1, seg.getInt("g"));
        assertEquals(T - 5_300, seg.getLong("anchor"));
        assertEquals(5, seg.getInt("hn"));
        assertEquals(93, r.getJSONObject("latest").getInt("bpm"));
        assertEquals(3, r.getJSONObject("latest").getInt("kcal"));

        // a second batch, and an ack of the first: one line left, the ack keeps the whole segment
        w.onHr(hr("abc", 1, 5, 10_400, 4, 95, 96), T + 5_000);
        assertArrayEquals(new int[] {1, 7}, w.ackFor("abc"));
        assertEquals(1, w.ack("abc", 1));
        JSONObject after = w.read("abc");
        assertEquals(1, after.getJSONArray("lines").length());
        assertEquals(2, after.getJSONArray("lines").getJSONObject(0).getLong("n"));
        assertEquals(7, after.getJSONArray("segments").getJSONObject(0).getInt("hn"));
        assertEquals(0, w.ack("abc", 2));
        assertFalse(new File(dir, "abc.jsonl").exists()); // nothing left: no file
        assertEquals(0, w.read("abc").getJSONArray("lines").length());
    }

    @Test
    public void aGapHoldsTheAckUntilTheWatchResendsIt() throws Exception {
        WatchMetrics w = new WatchMetrics(dir);
        w.onHr(hr("abc", 1, 0, 5_000, null, 80, 80, 80, 80, 80), T);
        w.onHr(hr("abc", 1, 10, 15_000, null, 82, 82, 82, 82, 82), T + 10_000); // 5..9 lost
        assertArrayEquals(new int[] {1, 5}, w.ackFor("abc"));
        w.onHr(hr("abc", 1, 5, 20_000, null, 81, 81, 81, 81, 81), T + 15_000); // the rewind
        assertArrayEquals(new int[] {1, 15}, w.ackFor("abc"));
    }

    @Test
    public void segmentsAreSeparateAndTheNewestIsAcked() throws Exception {
        WatchMetrics w = new WatchMetrics(dir);
        w.onHr(hr("abc", 1, 0, 3_000, null, 100, 101, 102), T);
        w.onHr(hr("abc", 2, 0, 2_000, null, 110, 111), T + 600_000); // the app was reopened: segment 2
        assertArrayEquals(new int[] {2, 2}, w.ackFor("abc"));
        JSONArray segs = w.read("abc").getJSONArray("segments");
        assertEquals(2, segs.length());
        assertEquals(T - 3_000, segs.getJSONObject(0).getLong("anchor"));
        assertEquals(T + 600_000 - 2_000, segs.getJSONObject(1).getLong("anchor"));
        assertEquals(111, w.read("abc").getJSONObject("latest").getInt("bpm"));
    }

    @Test
    public void theLiveBpmIsFreshFor15Seconds() throws Exception {
        WatchMetrics w = new WatchMetrics(dir);
        assertNull(w.liveBpm("abc", T));
        w.onHr(hr("abc", 1, 0, 1_000, null, 128), T); // sample at T − 1 s
        assertEquals(Integer.valueOf(128), w.liveBpm("abc", T));
        assertEquals(Integer.valueOf(128), w.liveBpm("abc", T - 1_000 + WatchMetrics.FRESH_MS));
        assertNull(w.liveBpm("abc", T - 1_000 + WatchMetrics.FRESH_MS + 1));
        assertNull(w.liveBpm("other", T));
        w.onHr(hr("abc", 1, 1, 2_000, null, 0, 0), T + 1_000); // no reading: the last one stays
        assertEquals(Integer.valueOf(128), w.liveBpm("abc", T + 1_000));
    }

    @Test
    public void ackForAndLiveBpmDoNotWaitWhileJsReadsTheStore() throws Exception {
        // GarminLink and the notification ask under WorkoutSession's LOCK on the main thread; a
        // read or ack of JS holds the store's lock over file IO of up to MAX_LINES lines.
        WatchMetrics w = new WatchMetrics(dir);
        w.onHr(hr("abc", 1, 0, 1_000, null, 90, 91), T);
        assertNull(w.ackFor("none")); // known now as having nothing
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Thread js = new Thread(() -> {
            synchronized (w) { // what read() and ack() hold
                held.countDown();
                try {
                    release.await();
                } catch (InterruptedException ignored) {
                    // the test ends
                }
            }
        });
        js.start();
        ExecutorService main = Executors.newSingleThreadExecutor();
        try {
            assertTrue(held.await(5, TimeUnit.SECONDS));
            assertArrayEquals(new int[] {1, 2}, main.submit(() -> w.ackFor("abc")).get(5, TimeUnit.SECONDS));
            assertEquals(Integer.valueOf(91), main.submit(() -> w.liveBpm("abc", T)).get(5, TimeUnit.SECONDS));
            assertNull(main.submit(() -> w.ackFor("none")).get(5, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            js.join();
            main.shutdownNow();
        }
        // the copy follows every batch, and a dropped session is gone from it
        w.onHr(hr("abc", 1, 2, 1_000, null, 95), T + 1_000);
        assertArrayEquals(new int[] {1, 3}, w.ackFor("abc"));
        assertEquals(Integer.valueOf(95), w.liveBpm("abc", T + 1_000));
        w.drop(new ArrayList<>());
        assertNull(w.ackFor("abc"));
        assertNull(w.liveBpm("abc", T + 1_000));
    }

    @Test
    public void recordingChangesAreKeptWithTheSummary() throws Exception {
        WatchMetrics w = new WatchMetrics(dir);
        WorkoutWatch.Rec rec = new WorkoutWatch.Rec();
        rec.sid = "abc";
        rec.g = 1;
        rec.st = "saved";
        rec.partial = true;
        rec.dur = 1_800_000L;
        rec.kc = 240;
        rec.ha = 118;
        rec.hm = 161;
        rec.laps = 14;
        rec.z = new int[] {95, 114, 133, 152, 171, 190};
        WatchMetrics.Update u = w.onRec(rec, T);
        assertEquals("saved", u.rec);
        assertEquals(Integer.valueOf(240), u.kcal);
        JSONObject r = w.read("abc");
        JSONObject line = r.getJSONArray("lines").getJSONObject(0);
        assertEquals("rec", line.getString("t"));
        assertEquals("saved", line.getString("st"));
        assertTrue(line.getBoolean("partial"));
        assertEquals(1_800_000L, line.getLong("dur"));
        assertEquals(14, line.getInt("laps"));
        assertEquals(6, line.getJSONArray("z").length());
        assertEquals("saved", r.getJSONObject("rec").getString("st"));
        JSONObject ev = u.toJson();
        assertEquals("abc", ev.getString("sid"));
        assertEquals("saved", ev.getString("rec"));
        assertFalse(ev.has("bpm"));
    }

    @Test
    public void survivesARestartAndRebuildsAMissingMeta() throws Exception {
        WatchMetrics w = new WatchMetrics(dir);
        w.onHr(hr("abc", 1, 0, 3_000, 5, 90, 91, 92), T);
        w.onHr(hr("abc", 1, 3, 6_000, 6, 93, 94, 95), T + 3_000);
        // a new process: the same files
        WatchMetrics again = new WatchMetrics(dir);
        assertArrayEquals(new int[] {1, 6}, again.ackFor("abc"));
        assertEquals(Integer.valueOf(95), again.liveBpm("abc", T + 3_000));
        again.onHr(hr("abc", 1, 6, 9_000, null, 96), T + 6_000);
        assertEquals(3, again.read("abc").getLong("upTo")); // line numbers go on

        // the meta lost (process death between the writes): rebuilt from the lines
        assertTrue(new File(dir, "abc.meta.json").delete());
        WatchMetrics rebuilt = new WatchMetrics(dir);
        assertArrayEquals(new int[] {1, 7}, rebuilt.ackFor("abc"));
        rebuilt.onHr(hr("abc", 1, 7, 10_000, null, 97), T + 7_000);
        assertEquals(4, rebuilt.read("abc").getLong("upTo"));

        // a line cut short is skipped
        try (FileWriter f = new FileWriter(new File(dir, "abc.jsonl"), true)) {
            f.write("{\"t\":\"hr\",\"g\":1,\"o\"");
        }
        assertEquals(4, new WatchMetrics(dir).read("abc").getJSONArray("lines").length());
    }

    @Test
    public void dropKeepsOnlyTheNamedSessionsAndRejectsUnsafeIds() throws Exception {
        WatchMetrics w = new WatchMetrics(dir);
        w.onHr(hr("keep1", 1, 0, 1_000, null, 90), T);
        w.onHr(hr("gone1", 1, 0, 1_000, null, 90), T);
        assertEquals(2, w.drop(Collections.singletonList("keep1"))); // gone1.jsonl and gone1.meta.json
        assertTrue(new File(dir, "keep1.jsonl").exists());
        assertFalse(new File(dir, "gone1.jsonl").exists());
        assertNull(w.ackFor("gone1"));
        assertEquals(2, w.drop(new ArrayList<>()));

        assertNull(w.onHr(hr("../x", 1, 0, 1_000, null, 90), T));
        assertNull(w.onHr(hr("", 1, 0, 1_000, null, 90), T));
        assertFalse(WatchMetrics.validSid("a/b"));
        assertTrue(WatchMetrics.validSid("Ab3dE6gH9jK2"));
        assertEquals("Ab3dE6gH9jK2", WatchMetrics.sidOf("Ab3dE6gH9jK2.meta.json"));
        assertNull(WatchMetrics.sidOf("notes.txt"));
        assertEquals(0, w.read("../x").getJSONArray("lines").length());
    }

    @Test
    public void staleFilesArePruned() throws Exception {
        WatchMetrics w = new WatchMetrics(dir);
        w.onHr(hr("old", 1, 0, 1_000, null, 90), T);
        w.onHr(hr("new", 1, 0, 1_000, null, 90), T);
        File old = new File(dir, "old.jsonl");
        // old.meta.json can be written a few ms after old.jsonl: both get the same time, so neither
        // is younger than the stale limit
        long then = old.lastModified();
        assertTrue(new File(dir, "old.meta.json").setLastModified(then));
        long now = then + WatchMetrics.STALE_FILE_MS + 1;
        new File(dir, "new.jsonl").setLastModified(now);
        new File(dir, "new.meta.json").setLastModified(now);
        w.pruneStale(now);
        assertFalse(old.exists());
        assertTrue(new File(dir, "new.jsonl").exists());
        assertEquals(Arrays.asList("new.jsonl", "new.meta.json"), sorted(dir.list()));
    }

    // ---- tennis on the watch (the tennis design §5.5, §5.6) ----------------------------------------

    @Test
    public void aRestoreDropKeepsEveryTennisMatch() throws Exception {
        WatchMetrics w = new WatchMetrics(dir);
        w.onHr(hr("tw1765432100", 1, 0, 1_000, null, 120), T); // a match whose summary has not come
        w.onHr(hr("tw1765500000", 2, 0, 1_000, null, 121), T);
        w.onHr(hr("sess1", 1, 0, 1_000, null, 90), T);
        w.onHr(hr("twx", 1, 0, 1_000, null, 90), T); // not a match id: an ordinary session id
        assertEquals(4, w.drop(Collections.singletonList("keep1")));
        assertTrue(new File(dir, "tw1765432100.jsonl").exists());
        assertTrue(new File(dir, "tw1765500000.meta.json").exists());
        assertFalse(new File(dir, "sess1.jsonl").exists());
        assertFalse(new File(dir, "twx.jsonl").exists());
        assertEquals("its lines are still there for the drain", 1, w.read("tw1765432100").getJSONArray("lines").length());
        assertArrayEquals(new int[] {2, 1}, w.ackFor("tw1765500000"));
    }

    @Test
    public void aMatchsHeartRateIsKeyedByItsIdAndAcknowledgedLikeASessions() throws Exception {
        WatchMetrics w = new WatchMetrics(dir);
        assertNull(w.ackFor("tw1765432100"));
        WatchMetrics.Update u = w.onHr(hr("tw1765432100", 1, 0, 5_000, null, 120, 121, 122), T);
        assertEquals("tw1765432100", u.sid);
        assertArrayEquals(new int[] {1, 3}, w.ackFor("tw1765432100"));
        w.onHr(hr("tw1765432100", 2, 0, 5_000, null, 130), T + 60_000);
        assertArrayEquals("a continued part is segment 2", new int[] {2, 1}, w.ackFor("tw1765432100"));
        JSONObject r = w.read("tw1765432100");
        assertEquals(2, r.getJSONArray("lines").length());
        assertEquals(0, w.ack("tw1765432100", r.getLong("upTo")));
    }

    @Test
    public void aTennisMatchsFilesExpireAfterAWeek_aSessionsAfterAMonth() throws Exception {
        WatchMetrics w = new WatchMetrics(dir);
        w.onHr(hr("tw1765432100", 1, 0, 1_000, null, 120), T);
        w.onHr(hr("sess1", 1, 0, 1_000, null, 90), T);
        long then = new File(dir, "tw1765432100.jsonl").lastModified();
        for (String f : dir.list()) assertTrue(new File(dir, f).setLastModified(then));
        w.pruneStale(then + WatchMetrics.TENNIS_STALE_MS - 1);
        assertEquals(4, dir.list().length);
        w.pruneStale(then + WatchMetrics.TENNIS_STALE_MS + 1);
        assertEquals(Arrays.asList("sess1.jsonl", "sess1.meta.json"), sorted(dir.list()));
        assertNull("its live ack is gone with it", w.ackFor("tw1765432100"));
        assertEquals(WatchMetrics.STALE_FILE_MS, WatchMetrics.staleAfter("sess1"));
        assertEquals(WatchMetrics.TENNIS_STALE_MS, WatchMetrics.staleAfter("tw1"));
        assertTrue(WatchMetrics.TENNIS_STALE_MS > 3L * 24L * 3600_000L); // JS waits 3 days for the summary
    }

    static List<String> sorted(String[] a) {
        List<String> l = new ArrayList<>(Arrays.asList(a));
        Collections.sort(l);
        return l;
    }
}
