package app.forma.training;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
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
 * TennisStore (the tennis design §5.4): the newest revision per match, tombstones, the ack JS gives,
 * and the caps on what JS never takes.
 */
public class TennisStoreTest {

    static final long T = 1_765_440_000_000L; // phone time, epoch ms
    static final String MID = "tw1765432100";
    static final String MID2 = "tw1765500000";
    static final long DAY = 24L * 3600_000L;

    private File dir;
    private Map<String, String> prefs;

    @Before
    public void setUp() throws IOException {
        dir = Files.createTempDirectory("tennis").toFile();
        prefs = new HashMap<>();
    }

    @After
    public void tearDown() {
        File[] files = dir.listFiles();
        if (files != null) for (File f : files) f.delete();
        dir.delete();
    }

    TennisStore store() {
        return new TennisStore(dir, kv());
    }

    TennisStore.Kv kv() {
        return new TennisStore.Kv() {
            @Override
            public String get(String key) {
                return prefs.get(key);
            }

            @Override
            public void put(String key, String value) {
                prefs.put(key, value);
            }
        };
    }

    static WorkoutWatch.Tennis good(String mid, int v) {
        return new WorkoutWatch.Tennis(mid, v, "{\"t\":\"tennis\",\"m\":\"" + mid + "\",\"v\":" + v + "}", null);
    }

    static WorkoutWatch.Tennis bad(String mid, int v) {
        return new WorkoutWatch.Tennis(mid, v, "{\"t\":\"tennis\",\"m\":\"" + mid + "\",\"v\":" + v + ",\"r\":9}", "r");
    }

    static void assertReceived(TennisStore.Received r, boolean ack, int v, boolean stored) {
        assertEquals("ack", ack, r.ack);
        assertEquals("v", v, r.v);
        assertEquals("stored", stored, r.stored);
    }

    @Test
    public void aSummaryIsStoredOnceAndListedWithItsText() throws Exception {
        TennisStore s = store();
        assertReceived(s.receive(good(MID, 1), T), true, 1, true);
        assertTrue(new File(dir, MID + ".json").isFile());
        List<TennisStore.Entry> l = s.list();
        assertEquals(1, l.size());
        assertEquals(MID, l.get(0).mid);
        assertEquals(1, l.get(0).v);
        assertEquals(T, l.get(0).at);
        JSONObject o = s.listJson();
        JSONObject m = o.getJSONArray("matches").getJSONObject(0);
        assertEquals(MID, m.getString("mid"));
        assertEquals(1, m.getInt("v"));
        assertEquals(MID, new JSONObject(m.getString("json")).getString("m"));
        assertFalse(m.has("bad"));
        // the same revision again (a resend: the tk was lost): acknowledged again, JS not told again
        assertReceived(s.receive(good(MID, 1), T + 30_000), true, 1, false);
        assertEquals(1, s.list().size());
        assertEquals("the file is not rewritten", T, s.list().get(0).at);
    }

    @Test
    public void theNewestRevisionIsKept_aLowerOneIsIgnored() throws Exception {
        TennisStore s = store();
        s.receive(good(MID, 1), T);
        assertReceived(s.receive(good(MID, 2), T + 1_000), true, 2, true);
        assertEquals(2, s.list().get(0).v);
        assertReceived("an older resend is acknowledged with what the phone holds", s.receive(good(MID, 1), T + 2_000), true, 2, false);
        assertEquals(2, s.list().get(0).v);
        assertEquals(1, s.list().size());
    }

    static void assertReceived(String msg, TennisStore.Received r, boolean ack, int v, boolean stored) {
        assertEquals(msg, ack, r.ack);
        assertEquals(msg, v, r.v);
        assertEquals(msg, stored, r.stored);
    }

    @Test
    public void theAckDeletesTheFileAndATombstoneReacknowledgesEveryResend() throws Exception {
        TennisStore s = store();
        s.receive(good(MID, 1), T);
        assertTrue(s.ack(MID, 1));
        assertFalse(new File(dir, MID + ".json").exists());
        assertEquals(1, s.tombstone(MID));
        assertTrue(s.list().isEmpty());
        assertReceived(s.receive(good(MID, 1), T + 60_000), true, 1, false);
        assertTrue("not delivered again", s.list().isEmpty());
        // a continued match (v 2) is new
        assertReceived(s.receive(good(MID, 2), T + 3_600_000), true, 2, true);
        assertEquals(1, s.list().size());
        // the tombstone outlives the process (a new store over the same prefs and files)
        TennisStore again = store();
        assertEquals(1, again.tombstone(MID));
        assertTrue(again.ack(MID, 2));
        assertReceived(store().receive(good(MID, 2), T + 4_000_000), true, 2, false);
        assertReceived("a revision below the tombstone", store().receive(good(MID, 1), T + 4_000_000), true, 2, false);
    }

    @Test
    public void theAckDeletesOnlyARevisionAtOrBelowIt() throws Exception {
        TennisStore s = store();
        s.receive(good(MID, 1), T);
        // JS listed v 1; v 2 came before its ack
        s.receive(good(MID, 2), T + 1_000);
        assertTrue(s.ack(MID, 1));
        assertEquals("the newer revision stays", 2, s.list().get(0).v);
        assertEquals(1, s.tombstone(MID));
        assertTrue(s.ack(MID, 2));
        assertTrue(s.list().isEmpty());
        assertEquals(2, s.tombstone(MID));
        // a lower ack never lowers the tombstone
        assertTrue(s.ack(MID, 1));
        assertEquals(2, s.tombstone(MID));
        // an ack with nothing stored still leaves the tombstone
        assertTrue(s.ack(MID2, 3));
        assertEquals(3, s.tombstone(MID2));
    }

    @Test
    public void anInvalidAckIsRefused() {
        TennisStore s = store();
        s.receive(good(MID, 1), T);
        assertFalse(s.ack(null, 1));
        assertFalse(s.ack("s1", 1));
        assertFalse(s.ack("tw12", 1));
        assertFalse(s.ack(MID, 0));
        assertFalse(s.ack(MID, 1000));
        assertEquals(1, s.list().size());
        assertEquals(0, s.tombstone(MID));
    }

    @Test
    public void the201stTombstoneDropsTheOldest() {
        TennisStore s = store();
        for (int k = 0; k < TennisStore.MAX_TOMBS + 1; k++) assertTrue(s.ack("tw" + (1_765_000_000L + k), 1));
        assertEquals("the first one went", 0, s.tombstone("tw1765000000"));
        assertEquals(1, s.tombstone("tw1765000001"));
        assertEquals(1, s.tombstone("tw" + (1_765_000_000L + TennisStore.MAX_TOMBS)));
        TennisStore again = store();
        assertEquals(0, again.tombstone("tw1765000000"));
        assertEquals(1, again.tombstone("tw1765000001"));
        // a re-ack makes a tombstone the newest again
        assertTrue(again.ack("tw1765000001", 1));
        assertTrue(again.ack("tw1765999999", 1));
        assertEquals(1, again.tombstone("tw1765000001"));
        assertEquals(0, again.tombstone("tw1765000002"));
    }

    @Test
    public void brokenTombstonesReadAsNone() {
        prefs.put(TennisStore.K_TOMBS, "not json");
        assertEquals(0, store().tombstone(MID));
        prefs.put(TennisStore.K_TOMBS, "[[\"" + MID + "\",2],[\"s1\",3],[\"" + MID2 + "\",\"x\"],5,[],[\"" + MID2 + "\",-1]]");
        TennisStore s = store();
        assertEquals(2, s.tombstone(MID));
        assertEquals(0, s.tombstone(MID2));
        assertEquals(1, TennisStore.parseTombs(prefs.get(TennisStore.K_TOMBS)).size());
    }

    @Test
    public void aMalformedSummaryIsKeptFlagged_butNeverReplacesAGoodOne() throws Exception {
        TennisStore s = store();
        assertReceived(s.receive(bad(MID, 1), T), true, 1, true);
        JSONObject m = s.listJson().getJSONArray("matches").getJSONObject(0);
        assertTrue(m.getBoolean("bad"));
        assertEquals("r", m.getString("why"));
        // a good revision replaces a bad one
        assertReceived(s.receive(good(MID, 2), T + 1_000), true, 2, true);
        assertFalse(s.listJson().getJSONArray("matches").getJSONObject(0).has("bad"));
        // a bad newer revision does not replace the good one JS has not taken: acknowledged, dropped
        assertReceived(s.receive(bad(MID, 3), T + 2_000), true, 3, false);
        assertEquals(2, s.list().get(0).v);
        assertEquals(null, s.list().get(0).bad);
        // once JS took the good one, the bad revision is stored for diagnostics
        s.ack(MID, 2);
        assertReceived(s.receive(bad(MID, 3), T + 3_000), true, 3, true);
        assertEquals("r", s.list().get(0).bad);
    }

    @Test
    public void malformedSummariesAreCappedAndExpire() throws Exception {
        TennisStore s = store();
        for (int k = 0; k < TennisStore.MAX_BAD + 3; k++) s.receive(bad("tw" + (1_765_000_000L + k), 1), T + k);
        s.receive(good(MID, 1), T + 100);
        List<TennisStore.Entry> l = s.list();
        assertEquals(TennisStore.MAX_BAD + 1, l.size());
        assertEquals("the oldest received went first", 0, store().list().stream().filter(e -> e.mid.equals("tw1765000000")).count());
        assertEquals("and left a tombstone", 1, s.tombstone("tw1765000000"));
        assertEquals(1, s.tombstone("tw1765000002"));
        assertEquals(0, s.tombstone("tw1765000003"));
        // past BAD_KEEP_MS the bad ones go, the good one stays
        s.prune(T + TennisStore.BAD_KEEP_MS + 1_000);
        l = s.list();
        assertEquals(1, l.size());
        assertEquals(MID, l.get(0).mid);
        assertEquals(1, s.tombstone("tw1765000012"));
        // the good one goes after KEEP_MS, with its tombstone
        s.prune(T + TennisStore.KEEP_MS + 1_000);
        assertTrue(s.list().isEmpty());
        assertEquals(1, s.tombstone(MID));
    }

    @Test
    public void atMostMaxFilesAreKept() {
        TennisStore s = store();
        for (int k = 0; k < TennisStore.MAX_FILES + 2; k++) s.receive(good("tw" + (1_765_000_000L + k), 1), T + k);
        assertEquals(TennisStore.MAX_FILES, s.list().size());
        assertEquals(1, s.tombstone("tw1765000000"));
        assertEquals(1, s.tombstone("tw1765000001"));
        assertEquals(0, s.tombstone("tw1765000002"));
    }

    @Test
    public void theListIsTheOldestMatchFirst() {
        TennisStore s = store();
        s.receive(good("tw1765500000", 1), T);
        s.receive(good("tw999999999", 1), T + 1);
        s.receive(good("tw1765432100", 1), T + 2);
        List<TennisStore.Entry> l = s.list();
        assertEquals("tw999999999", l.get(0).mid);
        assertEquals("tw1765432100", l.get(1).mid);
        assertEquals("tw1765500000", l.get(2).mid);
    }

    @Test
    public void brokenFilesAreSkippedAndCleanedUp() throws Exception {
        TennisStore s = store();
        s.receive(good(MID, 1), T);
        write(MID2 + ".json", "{not json");
        write("tw1765600000.json", new JSONObject().put("mid", "tw1765600001").put("v", 1).put("json", "{}").put("at", T).toString());
        write("tw1765700000.json", new JSONObject().put("mid", "tw1765700000").put("v", 0).put("json", "{}").put("at", T).toString());
        write("tw1765800000.json.tmp", "{"); // a cut write: never put in place
        write("notes.txt", "x");
        assertEquals(1, s.list().size());
        // a summary arriving over a broken file replaces it
        assertReceived(s.receive(good(MID2, 1), T + 1), true, 1, true);
        assertEquals(2, s.list().size());
        s.prune(T + 2);
        assertFalse(new File(dir, "tw1765600000.json").exists());
        assertFalse(new File(dir, "tw1765700000.json").exists());
        assertFalse(new File(dir, "tw1765800000.json.tmp").exists());
        assertTrue("files of other names are left alone", new File(dir, "notes.txt").exists());
        assertEquals(2, s.list().size());
    }

    @Test
    public void theRenameIsSyncedBeforeTheWatchIsAcknowledged() throws Exception {
        // tk follows receive() at once and the watch drops its copy: the new name must be on disk
        // too, not only the bytes of the .tmp (a power cut before the next journal commit or
        // checkpoint would leave the .tmp alone)
        List<String> synced = new ArrayList<>();
        TennisStore s = new TennisStore(dir, kv(), d -> synced.add(d.getName() + " " + new File(d, MID + ".json").isFile() + " " + new File(d, MID + ".json.tmp").exists()));
        assertReceived(s.receive(good(MID, 1), T), true, 1, true);
        assertEquals("the directory, once the file has its name", Arrays.asList(dir.getName() + " true false"), synced);
        assertReceived(s.receive(good(MID, 1), T + 1_000), true, 1, false);
        assertEquals("a resend writes nothing", 1, synced.size());
        assertReceived(s.receive(good(MID, 2), T + 2_000), true, 2, true);
        assertEquals(2, synced.size());
    }

    @Test
    public void theDirectorySyncIsBestEffort() {
        // the phone's: an fsync of the directory (a Windows JVM cannot open one; nothing throws)
        TennisStore.FSYNC_DIR.sync(dir);
        TennisStore.FSYNC_DIR.sync(new File(dir, "none"));
        // the store's default: a summary is stored and acknowledged whether the sync could run or not
        assertReceived(store().receive(good(MID, 1), T), true, 1, true);
        assertTrue(new File(dir, MID + ".json").isFile());
    }

    @Test
    public void aWholeSummaryLeftInItsTemporaryFileIsPutInPlace() throws Exception {
        // a power cut after tk, before the rename reached the disk: only the synced .tmp is left, and
        // the watch has dropped its copy
        TennisStore s = store();
        s.receive(good(MID, 1), T);
        write(MID + ".json.tmp", stored(MID, 2, T + 1_000));
        write(MID2 + ".json.tmp", stored(MID2, 1, T + 2_000));
        TennisStore again = store(); // the next process
        again.prune(T + 3_000);
        assertFalse(new File(dir, MID + ".json.tmp").exists());
        assertFalse(new File(dir, MID2 + ".json.tmp").exists());
        List<TennisStore.Entry> l = again.list();
        assertEquals(2, l.size());
        assertEquals("over the older revision", 2, l.get(0).v);
        assertEquals(T + 1_000, l.get(0).at);
        assertEquals(MID, new JSONObject(l.get(0).json).getString("m"));
        assertEquals("where the match had no file yet", MID2, l.get(1).mid);
        // the watch's resend of it (a tk lost too) is acknowledged, not stored again
        assertReceived(again.receive(good(MID, 2), T + 4_000), true, 2, false);
    }

    @Test
    public void aTemporaryFileNoNewerThanWhatTheMatchHoldsGoes() throws Exception {
        TennisStore s = store();
        s.receive(good(MID, 2), T);
        assertTrue(s.ack(MID2, 1));
        write(MID + ".json.tmp", stored(MID, 2, T + 1_000)); // the stored revision
        write(MID2 + ".json.tmp", stored(MID2, 1, T)); // JS finished with it
        write("tw1765600000.json.tmp", stored("tw1765600001", 3, T)); // another match's body
        write("tw1765700000.tmp", stored("tw1765700000", 1, T)); // not a summary's name
        s.prune(T + 2_000);
        for (String name : new String[] {MID + ".json.tmp", MID2 + ".json.tmp", "tw1765600000.json.tmp", "tw1765700000.tmp"}) {
            assertFalse(name, new File(dir, name).exists());
        }
        List<TennisStore.Entry> l = s.list();
        assertEquals(1, l.size());
        assertEquals(2, l.get(0).v);
        assertEquals("the stored file is not replaced", T, l.get(0).at);
        assertFalse(new File(dir, MID2 + ".json").exists());
        assertFalse(new File(dir, "tw1765600000.json").exists());
        assertFalse(new File(dir, "tw1765600001.json").exists());
    }

    @Test
    public void aMissingDirectoryReadsAsEmpty_andAFailedWriteIsNotAcknowledged() throws Exception {
        File none = new File(dir, "sub/none");
        TennisStore s = new TennisStore(none, new TennisStore.Kv() {
            @Override
            public String get(String key) {
                return null;
            }

            @Override
            public void put(String key, String value) {}
        });
        assertTrue(s.list().isEmpty());
        assertEquals(0, s.listJson().getJSONArray("matches").length());
        s.prune(T);
        // a file where the directory should be: nothing can be written
        File blocked = new File(dir, "blocked");
        assertTrue(blocked.createNewFile());
        TennisStore b = new TennisStore(blocked, new TennisStore.Kv() {
            @Override
            public String get(String key) {
                return null;
            }

            @Override
            public void put(String key, String value) {}
        });
        assertReceived(b.receive(good(MID, 1), T), false, 0, false);
        assertReceived(b.receive(null, T), false, 0, false);
        assertReceived(b.receive(new WorkoutWatch.Tennis("x", 1, "{}", null), T), false, 0, false);
        assertTrue(none.getParentFile().delete() || !none.getParentFile().exists());
    }

    @Test
    public void eachEntryOfTheListCarriesTheContractKeys() throws Exception {
        TennisStore s = store();
        s.receive(good(MID, 1), T);
        s.receive(bad(MID2, 4), T);
        JSONArray a = s.listJson().getJSONArray("matches");
        assertEquals(2, a.length());
        for (int k = 0; k < a.length(); k++) {
            JSONObject m = a.getJSONObject(k);
            assertTrue(m.get("mid") instanceof String);
            assertTrue(m.get("v") instanceof Integer);
            assertTrue("json is text", m.get("json") instanceof String);
        }
        assertTrue(a.getJSONObject(1).getBoolean("bad"));
    }

    /** A stored summary's file, as TennisStore writes it. */
    static String stored(String mid, int v, long at) throws Exception {
        return new JSONObject().put("mid", mid).put("v", v).put("at", at).put("json", good(mid, v).json).toString();
    }

    private void write(String name, String text) throws IOException {
        try (FileWriter w = new FileWriter(new File(dir, name))) {
            w.write(text);
        }
    }
}
