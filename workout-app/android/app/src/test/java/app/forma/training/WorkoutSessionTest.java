package app.forma.training;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import android.app.Notification;
import android.content.SharedPreferences;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * The session's outputs through a fake host (V3-WORKOUT-UX.md AC-U12, AC-U13):
 * <ul>
 *   <li>AC-U12: a re-post of the card (screen on, the LIVE tick, the undo window's end) posts
 *       only 7401: no watch message, no rv change, no alarm, no media update; at most 12 posts a
 *       minute.</li>
 *   <li>AC-U13: each native-save trigger (the DONE card's save, its dismissal, 10 minutes in DONE,
 *       the stale path, a press on a stale card) keeps plan, snapshot and queue; only stop() with
 *       an acknowledging nativeSeq clears them.</li>
 * </ul>
 */
public class WorkoutSessionTest {

    static final long T0 = 1_800_000_000_000L;

    // ---- fakes ---------------------------------------------------------------------------------

    /** SharedPreferences in a map; apply() and commit() write at once. */
    static final class FakePrefs implements SharedPreferences {
        final Map<String, Object> values = new HashMap<>();
        private static final Object REMOVED = new Object();

        @Override public Map<String, ?> getAll() { return new HashMap<>(values); }
        @Override public String getString(String k, String d) { Object v = values.get(k); return v instanceof String ? (String) v : d; }
        @SuppressWarnings("unchecked")
        @Override public Set<String> getStringSet(String k, Set<String> d) { Object v = values.get(k); return v instanceof Set ? (Set<String>) v : d; }
        @Override public int getInt(String k, int d) { Object v = values.get(k); return v instanceof Integer ? (Integer) v : d; }
        @Override public long getLong(String k, long d) { Object v = values.get(k); return v instanceof Long ? (Long) v : d; }
        @Override public float getFloat(String k, float d) { Object v = values.get(k); return v instanceof Float ? (Float) v : d; }
        @Override public boolean getBoolean(String k, boolean d) { Object v = values.get(k); return v instanceof Boolean ? (Boolean) v : d; }
        @Override public boolean contains(String k) { return values.containsKey(k); }
        @Override public void registerOnSharedPreferenceChangeListener(OnSharedPreferenceChangeListener l) {}
        @Override public void unregisterOnSharedPreferenceChangeListener(OnSharedPreferenceChangeListener l) {}

        @Override
        public Editor edit() {
            final Map<String, Object> pending = new LinkedHashMap<>();
            final boolean[] clear = { false };
            return new Editor() {
                @Override public Editor putString(String k, String v) { pending.put(k, v == null ? REMOVED : v); return this; }
                @Override public Editor putStringSet(String k, Set<String> v) { pending.put(k, v == null ? REMOVED : new HashSet<>(v)); return this; }
                @Override public Editor putInt(String k, int v) { pending.put(k, v); return this; }
                @Override public Editor putLong(String k, long v) { pending.put(k, v); return this; }
                @Override public Editor putFloat(String k, float v) { pending.put(k, v); return this; }
                @Override public Editor putBoolean(String k, boolean v) { pending.put(k, v); return this; }
                @Override public Editor remove(String k) { pending.put(k, REMOVED); return this; }
                @Override public Editor clear() { clear[0] = true; return this; }
                @Override public boolean commit() { apply(); return true; }
                @Override
                public void apply() {
                    if (clear[0]) values.clear();
                    for (Map.Entry<String, Object> e : pending.entrySet()) {
                        if (e.getValue() == REMOVED) values.remove(e.getKey());
                        else values.put(e.getKey(), e.getValue());
                    }
                }
            };
        }
    }

    /** Records every output; timers run when the test fires them. */
    static final class FakeHost implements WorkoutSession.Host {
        final FakePrefs prefs = new FakePrefs();
        long now = T0;
        boolean appVisible;
        boolean watchAppOpen;
        boolean interactive = true;
        boolean live;
        Boolean promoted;
        boolean serviceRunning;

        final List<Integer> posted = new ArrayList<>();
        final List<Integer> cancelled = new ArrayList<>();
        final List<String> calls = new ArrayList<>();
        final List<Map<String, Object>> watch = new ArrayList<>();
        final List<String> cards = new ArrayList<>();
        final Map<String, Runnable> timers = new HashMap<>();
        final Map<String, Long> timerDelay = new HashMap<>();
        int alarms;
        /** The end-of-rest alarm as the AlarmManager would hold it: its time, or null when cancelled. */
        Long alarmAt;
        int media;
        int saved;
        int alerts;
        int emitted;
        /** The derived state the newest card was built from (what the shade shows). */
        WorkoutLiveView view;

        void forget() {
            posted.clear();
            cancelled.clear();
            calls.clear();
            watch.clear();
            cards.clear();
            alarms = 0;
            media = 0;
            saved = 0;
            alerts = 0;
            emitted = 0;
        }

        /** Runs the pending timer {@code key} (as the Handler would); false when none is pending. */
        boolean fire(String key) {
            Runnable r = timers.remove(key);
            timerDelay.remove(key);
            if (r == null) return false;
            r.run();
            return true;
        }

        int posts(int id) {
            int n = 0;
            for (int p : posted) if (p == id) n++;
            return n;
        }

        @Override public SharedPreferences prefs() { return prefs; }
        @Override public long now() { return now; }
        @Override public boolean appVisible() { return appVisible; }
        @Override public boolean watchAppOpen() { return watchAppOpen; }
        @Override public boolean watchKnown() { return true; }
        @Override public boolean interactive() { return interactive; }
        @Override public boolean headset() { return false; }
        @Override public boolean canPost() { return true; }
        @Override public boolean liveEligible(String style, boolean forceLive) { return live; }
        @Override public boolean promotable(Notification n) { return true; }
        @Override public Boolean promoted(int id) { return promoted; }
        @Override public Notification card(WorkoutLiveView v, boolean live, boolean requestPromotion, boolean fgs, boolean noRecording) { view = v; calls.add(live ? "card:live" : "card:classic"); return null; }
        @Override public Notification done(WorkoutLiveView v, boolean fgs) { view = v; calls.add("card:done"); return null; }
        @Override public Notification saved(WorkoutMirror.Plan plan, WorkoutMirror.Snapshot snap) { saved++; return null; }
        @Override public void alert(WorkoutLiveView v, boolean loud) { alerts++; }
        @Override public void post(int id, Notification n) { posted.add(id); }
        @Override public void cancel(int id) { cancelled.add(id); }
        @Override public boolean serviceRunning() { return serviceRunning; }
        @Override public void startService() { serviceRunning = true; calls.add("startService"); }
        @Override public void stopService(boolean detach) { serviceRunning = false; calls.add(detach ? "stopService:detach" : "stopService"); }
        @Override public void armAlarm(long endsAt) { alarms++; alarmAt = endsAt; }
        @Override public void cancelAlarm() { alarms++; alarmAt = null; }
        @Override public void armStale(long at) { calls.add("armStale"); }
        @Override public void cancelStale() { calls.add("cancelStale"); }
        @Override public void schedule(String key, long delayMs, Runnable r) { timers.put(key, r); timerDelay.put(key, delayMs); }
        @Override public void unschedule(String key) { timers.remove(key); timerDelay.remove(key); }
        @Override public void media(WorkoutLiveView v) { media++; }
        @Override public void mediaRelease() { media++; }
        @Override public void watch(Map<String, Object> msg, boolean active) { watch.add(msg); }
        @Override public void emit(List<WorkoutMirror.Command> commands) { emitted += commands.size(); }
        @Override public void emitCard(String liveCard) { cards.add(liveCard); }
        @Override public long restTimerActiveEndsAt() { return -1L; }
        @Override public void restTimerRefresh() {}
        @Override public void chime() {}
        @Override public void log(String msg) {}
    }

    FakeHost h;

    @Before
    public void setUp() {
        WorkoutSession.resetForTest();
        h = new FakeHost();
        WorkoutSession.testHost = h;
    }

    @After
    public void tearDown() {
        WorkoutSession.testHost = null;
        WorkoutSession.resetForTest();
    }

    // ---- JSON as JS sends it -------------------------------------------------------------------

    static JSONObject step(String id, int setNo, int rest) throws Exception {
        return new JSONObject()
            .put("setId", id)
            .put("exerciseIndex", 0)
            .put("setIndex", setNo - 1)
            .put("exerciseId", "bench")
            .put("exercise", new JSONObject().put("he", "לחיצת חזה").put("en", "Bench Press"))
            .put("exerciseNo", 1)
            .put("exerciseCount", 1)
            .put("setNo", setNo)
            .put("setCount", 2)
            .put("kind", "normal")
            .put("weightKg", 80)
            .put("weightLabel", new JSONObject().put("he", "80 ק״ג").put("en", "80 kg"))
            .put("reps", 8)
            .put("restAfterSec", rest);
    }

    static JSONObject plan(String sid) throws Exception {
        return new JSONObject()
            .put("sessionId", sid)
            .put("title", "A")
            .put("startedAt", T0 - 60_000L)
            .put("units", "kg")
            .put("locale", "he")
            .put("watchLanguage", "he")
            .put("mediaControl", true)
            .put("garmin", true)
            .put("steps", new JSONArray().put(step(sid + "-1", 1, 90)).put(step(sid + "-2", 2, 0)))
            .put("setsTotal", 2)
            .put("exerciseCount", 1)
            .put("exerciseSets", new JSONArray().put(new JSONObject().put("total", 2).put("done", 0)));
    }

    static JSONObject ready(long at) throws Exception {
        return new JSONObject().put("rev", 1).put("nativeSeq", 0).put("phase", "ready").put("stepIndex", 0).put("phaseStartedAt", at).put("setsTotal", 2);
    }

    void start(String sid) throws Exception {
        assertTrue(WorkoutSession.start(null, plan(sid), ready(h.now)));
    }

    int pressLog(String setId) {
        return WorkoutSession.pressFromCard(null, WorkoutMirror.C_LOG, null, setId, null, null, false, null);
    }

    /**
     * s1: set 1 logged (REST), then set 2 logged after the rest: DONE. Two commands in the queue.
     * Ends past the save's bounce guard (LOG_GUARD_MS after the last log), as a real Save comes.
     */
    void walkToDone() throws Exception {
        start("s1");
        h.now += 60_000L;
        pressLog("s1-1");
        h.now += 100_000L;
        pressLog("s1-2");
        assertTrue("DONE card", h.calls.contains("card:done"));
        h.now += WorkoutMirror.LOG_GUARD_MS;
    }

    JSONObject restore() {
        return WorkoutSession.restore(null);
    }

    void assertKept(int commands) throws Exception {
        assertTrue("plan kept", h.prefs.contains("plan"));
        assertTrue("snapshot kept", h.prefs.contains("snapshot"));
        assertEquals("queue kept", commands, new JSONArray(h.prefs.getString("queue", "[]")).length());
        JSONObject r = restore();
        assertTrue(r.getBoolean("pendingSave"));
        assertFalse(r.getBoolean("active"));
        assertEquals("s1", r.getString("sessionId"));
        assertNotNull(r.optJSONObject("plan"));
        assertNotNull(r.optJSONObject("snapshot"));
        assertEquals(commands, r.getJSONArray("commands").length());
    }

    // ---- AC-U12 --------------------------------------------------------------------------------

    @Test
    public void aRepostOnlyPostsTheCard() throws Exception {
        start("s1");
        h.now += 60_000L;
        pressLog("s1-1"); // REST, undo window
        long rv = h.prefs.getLong("rv", -1L);
        h.forget();
        for (int k = 0; k < 10; k++) {
            h.now += 3_000L;
            WorkoutSession.onScreen(null, false);
        }
        assertEquals(10, h.posts(WorkoutNotifications.ID_ONGOING));
        assertEquals("no watch message", 0, h.watch.size());
        assertEquals("rv unchanged", rv, h.prefs.getLong("rv", -1L));
        assertEquals("no alarm", 0, h.alarms);
        assertEquals("no media update", 0, h.media);
        assertEquals("nothing queued for JS", 0, h.emitted);
        assertFalse(h.calls.contains("startService"));
    }

    @Test
    public void liveTicksOnlyRepostTheCardAndNoUndoWindowIsTimed() throws Exception {
        h.live = true;
        h.promoted = Boolean.TRUE;
        start("s1");
        h.now += 60_000L;
        pressLog("s1-1");
        // 3.0.1 (§4.7): the card offers no undo after a log, so nothing re-posts it when a window would end
        assertFalse("no undo window to end", h.timers.containsKey("undoWindow"));
        long rv = h.prefs.getLong("rv", -1L);
        h.forget();
        for (int k = 0; k < 10; k++) {
            h.now += WorkoutSession.LIVE_TICK_MS;
            assertTrue("tick " + k, h.fire(WorkoutSession.T_LIVE));
        }
        assertEquals(10, h.posts(WorkoutNotifications.ID_ONGOING));
        assertTrue(h.calls.contains("card:live"));
        assertEquals(0, h.watch.size());
        assertEquals(rv, h.prefs.getLong("rv", -1L));
        assertEquals(0, h.alarms);
        assertEquals(0, h.media);
        assertEquals(0, h.emitted);
    }

    @Test
    public void theScreenOffStopsTheLiveTick() throws Exception {
        h.live = true;
        h.promoted = Boolean.TRUE;
        start("s1");
        h.forget();
        h.interactive = false;
        h.now += WorkoutSession.LIVE_TICK_MS;
        assertTrue(h.fire(WorkoutSession.T_LIVE));
        assertEquals(0, h.posts(WorkoutNotifications.ID_ONGOING));
        assertFalse("not re-armed with the screen off", h.timers.containsKey(WorkoutSession.T_LIVE));
    }

    @Test
    public void repostsAreLimitedTo12AMinute() throws Exception {
        start("s1"); // 1 post
        h.forget();
        for (int k = 0; k < 15; k++) {
            h.now += 1_000L;
            WorkoutSession.onScreen(null, false);
        }
        assertEquals(11, h.posts(WorkoutNotifications.ID_ONGOING));
        assertTrue("the rest waits", h.timers.containsKey(WorkoutSession.T_REPOST));
        h.now += 60_000L;
        assertTrue(h.fire(WorkoutSession.T_REPOST));
        assertEquals(12, h.posts(WorkoutNotifications.ID_ONGOING));
    }

    @Test
    public void aPressIsNeverRateLimited() throws Exception {
        start("s1");
        for (int k = 0; k < 15; k++) {
            h.now += 1_000L;
            WorkoutSession.onScreen(null, false);
        }
        h.forget();
        h.now += 1_000L;
        pressLog("s1-1");
        assertEquals(1, h.posts(WorkoutNotifications.ID_ONGOING));
        assertEquals("the watch hears of a press", 1, h.watch.size());
        assertEquals(1, h.emitted);
    }

    // ---- AC-U13 --------------------------------------------------------------------------------

    @Test
    public void theDoneCardsSaveKeepsPlanSnapshotAndQueue() throws Exception {
        walkToDone();
        h.forget();
        int fb = WorkoutSession.pressFromCard(null, WorkoutCopy.C_SAVE, null, "save", null, null, false, "s1");
        assertEquals(WorkoutSession.FEEDBACK_CLICK, fb);
        assertKept(2);
        assertEquals("SAVED card", 1, h.saved);
        assertTrue("the service lets go of the card", h.calls.contains("stopService:detach"));
        Map<String, Object> idle = h.watch.get(h.watch.size() - 1);
        assertEquals("s1", idle.get("ls"));
        assertEquals("save", idle.get("le"));
        assertTrue(WorkoutSession.isSaved(null) || h.prefs.getBoolean("pendingSave", false));
    }

    @Test
    public void aServiceStartThatRacesTheSaveRemovesOnlyItsPlaceholder() throws Exception {
        // startForegroundService() ran (a press on DONE), then the save came before onStartCommand
        walkToDone();
        h.forget();
        WorkoutSession.pressFromCard(null, WorkoutCopy.C_SAVE, null, "save", null, null, false, "s1");
        assertEquals("SAVED card", 1, h.saved);
        int savedId = h.posted.get(h.posted.size() - 1);
        assertEquals(WorkoutNotifications.ID_ONGOING, savedId);
        assertFalse("the service gets nothing to show", h.serviceRunning);
        // onStartCommand: the placeholder goes up and is removed (STOP_FOREGROUND_REMOVE) under its own id
        int fgs = WorkoutSessionService.foregroundId(true);
        assertEquals(WorkoutNotifications.ID_PLACEHOLDER, fgs);
        assertNotEquals("removing the placeholder leaves the SAVED card", savedId, fgs);
        assertEquals("a live card stays the service's own", WorkoutNotifications.ID_ONGOING, WorkoutSessionService.foregroundId(false));
    }

    @Test
    public void aBounceFromTheLastSetsDoneOntoSaveDoesNotSave() throws Exception {
        // 3.0.1 (§2.6, §4.12): the last set's "✓ done" re-renders the pill as [שמירה] under the
        // finger. Its bounce must not save the workout: Save waits LOG_GUARD_MS after the last log.
        start("s1");
        h.now += 60_000L;
        pressLog("s1-1");
        h.now += 100_000L;
        pressLog("s1-2");
        assertTrue("DONE card", h.calls.contains("card:done"));
        h.forget();
        h.now += 300L;
        int fb = WorkoutSession.pressFromCard(null, WorkoutCopy.C_SAVE, null, "save", null, null, false, "s1");
        assertEquals("a guarded press does not vibrate", WorkoutSession.FEEDBACK_NONE, fb);
        assertEquals("not saved", 0, h.saved);
        assertFalse(h.prefs.getBoolean("pendingSave", false));
        assertTrue(restore().getBoolean("active"));
        h.now += WorkoutMirror.LOG_GUARD_MS - 300L;
        fb = WorkoutSession.pressFromCard(null, WorkoutCopy.C_SAVE, null, "save", null, null, false, "s1");
        assertEquals(WorkoutSession.FEEDBACK_CLICK, fb);
        assertEquals(1, h.saved);
    }

    @Test
    public void theDoneCardsDismissalSaves() throws Exception {
        walkToDone();
        int fb = WorkoutSession.pressFromCard(null, WorkoutCopy.C_SAVE, null, "dismissed", null, null, false, "s1");
        assertEquals("no vibration for a swipe", WorkoutSession.FEEDBACK_NONE, fb);
        assertKept(2);
    }

    @Test
    public void tenMinutesInDoneSaves() throws Exception {
        walkToDone();
        assertEquals(Long.valueOf(WorkoutSession.DONE_AUTOSAVE_MS), h.timerDelay.get(WorkoutSession.T_DONE));
        h.appVisible = true; // the app's DONE screen is the surface: it waits
        h.now += WorkoutSession.DONE_AUTOSAVE_MS;
        assertTrue(h.fire(WorkoutSession.T_DONE));
        assertFalse(h.prefs.getBoolean("pendingSave", false));
        assertTrue(h.timers.containsKey(WorkoutSession.T_DONE));
        h.appVisible = false;
        h.now += WorkoutSession.DONE_AUTOSAVE_MS;
        assertTrue(h.fire(WorkoutSession.T_DONE));
        assertKept(2);
    }

    @Test
    public void theStaleAlarmSavesAndKeepsEverything() throws Exception {
        start("s1");
        h.now += 60_000L;
        pressLog("s1-1");
        assertTrue(h.calls.contains("armStale"));
        h.now += WorkoutSession.STALE_SESSION_MS + WorkoutSession.STALE_ALARM_SLACK_MS;
        WorkoutSession.onStaleAlarm(null);
        assertKept(1);
        assertEquals("save", h.prefs.getString("idleEnd", null));
    }

    @Test
    public void aStaleSessionWithNothingLoggedEndsAsADiscardForTheWatch() throws Exception {
        start("s1");
        h.now += WorkoutSession.STALE_SESSION_MS + WorkoutSession.STALE_ALARM_SLACK_MS;
        WorkoutSession.onStaleAlarm(null);
        assertKept(0);
        assertEquals("discard", h.prefs.getString("idleEnd", null));
    }

    @Test
    public void aPressOnAStaleCardSavesInsteadOfApplying() throws Exception {
        start("s1");
        h.now += 60_000L;
        pressLog("s1-1");
        h.now += WorkoutSession.STALE_SESSION_MS + 1L;
        assertEquals(WorkoutSession.PRESS_SAVE, WorkoutSession.pressGate(true, false, h.now - WorkoutSession.STALE_SESSION_MS - 1L, h.now));
        h.forget();
        assertEquals(WorkoutSession.FEEDBACK_NONE, pressLog("s1-2"));
        assertEquals("the press is not applied", 0, h.emitted);
        assertKept(1);
    }

    @Test
    public void theSavedCardWaitsForTheWatchWhileItsAppIsOpen() throws Exception {
        walkToDone();
        h.watchAppOpen = true;
        h.forget();
        WorkoutSession.pressFromCard(null, WorkoutCopy.C_SAVE, null, "save", null, null, false, "s1");
        assertEquals("not yet", 0, h.saved);
        assertEquals(Long.valueOf(WorkoutSession.SAVE_GRACE_MS), h.timerDelay.get(WorkoutSession.T_GRACE));
        WorkoutSession.onWatchRec(null, "s1", "saved");
        assertEquals(1, h.saved);
        assertFalse("the grace is over", h.timers.containsKey(WorkoutSession.T_GRACE));
        assertKept(2);
    }

    @Test
    public void aTennisMatchsRecordingDoesNotTouchTheSession() throws Exception {
        // the tennis design §5.4: a match's rec goes to WatchMetrics only; the session waits for its own
        walkToDone();
        h.watchAppOpen = true;
        WorkoutSession.pressFromCard(null, WorkoutCopy.C_SAVE, null, "save", null, null, false, "s1");
        h.forget();
        for (String st : new String[] {"started", "saved", "discarded", "failed"}) WorkoutSession.onWatchRec(null, "tw1765432100", st);
        assertEquals("the session is not saved by a match's rec", 0, h.saved);
        assertTrue("its grace still runs", h.timers.containsKey(WorkoutSession.T_GRACE));
        assertKept(2);
        WorkoutSession.onWatchRec(null, "s1", "saved");
        assertEquals(1, h.saved);
        // after the save: the idle keys of s1 are not ended by a match's rec either
        long until = h.prefs.getLong("idleUntil", 0L);
        WorkoutSession.onWatchRec(null, "tw1765432100", "saved");
        assertEquals(until, h.prefs.getLong("idleUntil", 0L));
    }

    @Test
    public void theSaveGraceEndsWithTheSavedCard() throws Exception {
        walkToDone();
        h.watchAppOpen = true;
        WorkoutSession.pressFromCard(null, WorkoutCopy.C_SAVE, null, "save", null, null, false, "s1");
        h.now += WorkoutSession.SAVE_GRACE_MS;
        assertTrue(h.fire(WorkoutSession.T_GRACE));
        assertEquals(1, h.saved);
    }

    @Test
    public void onlyAnAcknowledgingStopClearsTheData() throws Exception {
        walkToDone();
        WorkoutSession.pressFromCard(null, WorkoutCopy.C_SAVE, null, "save", null, null, false, "s1");
        // JS has seen only the first command
        WorkoutSession.stop(null, 1L, "save");
        assertTrue(h.prefs.getBoolean("held", false));
        assertKept(2);
        // a stop without a nativeSeq (v2) does not clear either
        WorkoutSession.stop(null, null, "save");
        assertKept(2);
        WorkoutSession.stop(null, 2L, "save");
        assertFalse(h.prefs.contains("plan"));
        assertFalse(h.prefs.contains("snapshot"));
        assertFalse(h.prefs.contains("queue"));
        JSONObject r = restore();
        assertFalse(r.getBoolean("active"));
        assertFalse(r.getBoolean("pendingSave"));
    }

    @Test
    public void aProcessRestartKeepsTheSavedWorkout() throws Exception {
        walkToDone();
        WorkoutSession.pressFromCard(null, WorkoutCopy.C_SAVE, null, "save", null, null, false, "s1");
        WorkoutSession.resetForTest(); // a new process: only the prefs remain
        h.forget();
        WorkoutSession.onBoot(null);
        assertEquals("the SAVED card again", 1, h.saved);
        assertKept(2);
    }

    @Test
    public void jsStartingTheSavedSessionAgainTakesItBack() throws Exception {
        walkToDone();
        WorkoutSession.pressFromCard(null, WorkoutCopy.C_SAVE, null, "save", null, null, false, "s1");
        JSONObject r = restore();
        JSONObject snap = new JSONObject().put("rev", 5).put("nativeSeq", 2).put("phase", "done").put("stepIndex", -1).put("phaseStartedAt", h.now).put("setsDone", 2).put("setsTotal", 2);
        assertTrue(WorkoutSession.start(null, r.getJSONObject("plan"), snap));
        assertFalse(h.prefs.getBoolean("pendingSave", true));
        assertTrue(restore().getBoolean("active"));
    }

    @Test
    public void aNewSessionArchivesAnUnacknowledgedQueue() throws Exception {
        start("s1");
        h.now += 60_000L;
        pressLog("s1-1");
        h.now += 60_000L;
        start("s2"); // JS skipped restore()
        assertTrue(h.prefs.contains("archive"));
        WorkoutSession.stop(null, 0L, "save"); // s2 ends with nothing in its queue
        JSONObject r = restore();
        assertTrue(r.getBoolean("pendingSave"));
        assertEquals("s1", r.getString("sessionId"));
        assertEquals(1, r.getJSONArray("commands").length());
        WorkoutSession.stop(null, 1L, "save"); // the replay of the archive is acknowledged
        assertFalse(h.prefs.contains("archive"));
    }

    @Test
    public void aPressOfAnEarlierWorkoutIsIgnored() throws Exception {
        start("s1");
        h.forget();
        assertEquals(WorkoutSession.FEEDBACK_NONE, WorkoutSession.pressFromCard(null, WorkoutMirror.C_LOG, null, "x-1", null, null, false, "s0"));
        assertEquals(0, h.emitted);
        assertNull(h.prefs.getString("idleEnd", null));
    }

    // ---- a set is logged once (pipeline s20 and s22, run 48377454917) ----------------------------

    /** Three sets of one exercise, 90 s rests: a press on a stale set 2 could otherwise log set 3. */
    static JSONObject plan3(String sid) throws Exception {
        JSONObject p = plan(sid);
        p.put("steps", new JSONArray().put(step(sid + "-1", 1, 90)).put(step(sid + "-2", 2, 90)).put(step(sid + "-3", 3, 0)));
        for (int i = 0; i < 3; i++) p.getJSONArray("steps").getJSONObject(i).put("setCount", 3);
        p.put("setsTotal", 3).put("exerciseSets", new JSONArray().put(new JSONObject().put("total", 3).put("done", 0)));
        return p;
    }

    /**
     * What the persisted queue logs when replayed on the persisted snapshot: what JS's reducer
     * does with it (the same rows, machine.ts LOG / UNDO) and what a process restart rebuilds.
     */
    WorkoutMirror.Snapshot replayed() throws Exception {
        JSONObject r = restore();
        WorkoutMirror m = new WorkoutMirror();
        m.restore(WorkoutSessionJson.plan(r.getJSONObject("plan")), WorkoutSessionJson.snapshot(r.getJSONObject("snapshot")), WorkoutSessionJson.commands(r.getJSONArray("commands")), 0L);
        return m.state();
    }

    int queued(String c) throws Exception {
        JSONArray q = restore().getJSONArray("commands");
        int n = 0;
        for (int i = 0; i < q.length(); i++) if (c.equals(q.getJSONObject(i).optString("c"))) n++;
        return n;
    }

    /** s22: the watch logs set 2; 2.5 s later (past the 2 s guard) the old card's pill for set 2 fires: nothing more is logged. */
    @Test
    public void aStaleCardsLogAfterTheWatchLoggedTheSetLogsNothing() throws Exception {
        assertTrue(WorkoutSession.start(null, plan3("s"), ready(h.now)));
        h.now += 60_000L;
        pressLog("s-1"); // REST before set 2
        h.now += 100_000L;
        WorkoutSession.press(null, WorkoutMirror.C_LOG, null, "s-2", null, null, false, WorkoutMirror.SRC_WATCH, "s");
        assertEquals("set 2 logged by the watch", 2, replayed().setsDone);
        assertEquals("s-3", h.view.setId);
        h.now += 2_500L;
        assertEquals("the stale press changes nothing (no vibration)", WorkoutSession.FEEDBACK_NONE, pressLog("s-2"));
        h.now += 60_000L;
        assertEquals(WorkoutSession.FEEDBACK_NONE, pressLog("s-2")); // and a minute later
        assertEquals("every press is queued (JS decides)", 4, queued(WorkoutMirror.C_LOG));
        WorkoutMirror.Snapshot s = replayed();
        assertEquals("two sets logged, not three", 2, s.setsDone);
        assertEquals(WorkoutMirror.REST, s.phase);
        assertEquals("s-2", s.logged.setId);
        assertEquals("the card still offers set 3", "s-3", h.view.setId);
        assertEquals(2, h.view.snap.setsDone);
    }

    int pressStart(String setId) {
        return WorkoutSession.pressFromCard(null, WorkoutMirror.C_START, null, setId, null, null, false, null);
    }

    /**
     * s20, 3.0.1 (§2.6): the first tap on "▶ set 2" starts it and re-posts the card with "✓ set 2"
     * under the finger; the second tap (120 ms later) lands on it inside SET_GUARD_MS: nothing is
     * logged and the phone does not vibrate. A tap after 3 s logs set 2, once.
     */
    @Test
    public void aDoubleTapOnTheStartPillStartsTheSetAndLogsNothing() throws Exception {
        assertTrue(WorkoutSession.start(null, plan3("s"), ready(h.now)));
        h.now += 60_000L;
        pressStart("s-1");
        h.now += 30_000L;
        pressLog("s-1");
        h.now += 200_000L; // the rest is over: GO on set 2
        assertFalse(h.view.started);
        assertEquals(WorkoutSession.FEEDBACK_CLICK, pressStart("s-2"));
        assertTrue("in set 2", h.view.started);
        h.now += 120L;
        assertEquals("the second tap is dropped", WorkoutSession.FEEDBACK_NONE, pressLog("s-2"));
        WorkoutMirror.Snapshot s = replayed();
        assertEquals(1, s.setsDone);
        assertEquals(WorkoutMirror.WORKING, s.phase);
        assertEquals("s-2", h.view.setId);
        assertTrue(h.view.started);
        // a deliberate "✓ set 2 done" after the guard logs it, once
        h.now += WorkoutMirror.SET_GUARD_MS;
        assertEquals(WorkoutSession.FEEDBACK_CLICK, pressLog("s-2"));
        h.now += 120L;
        assertEquals(WorkoutSession.FEEDBACK_NONE, pressLog("s-2"));
        s = replayed();
        assertEquals(2, s.setsDone);
        assertEquals("s-2", s.logged.setId);
        assertEquals("s-3", h.view.setId);
        assertEquals(0, queued(WorkoutMirror.C_UNDO));
    }

    /**
     * s20, 3.0.1: the "✓ set 2 done" tap re-posts the card with "▶ set 3" under the finger (the rest
     * before it); the bouncy second tap 120 ms later lands on it inside START_GUARD_MS: the rest
     * keeps running and set 3 does not start. The card offers no undo (§4.7); a deliberate start
     * 2 s after the log starts set 3.
     */
    @Test
    public void aDoubleTapOnDoneThatLandsOnTheNextStartStartsNothing() throws Exception {
        assertTrue(WorkoutSession.start(null, plan3("s"), ready(h.now)));
        h.now += 60_000L;
        pressLog("s-1"); // the watch-like one-step LOG is still accepted from the card
        h.now += 200_000L;
        pressStart("s-2");
        h.now += 40_000L;
        assertEquals(WorkoutSession.FEEDBACK_CLICK, pressLog("s-2"));
        assertEquals("REST before set 3", WorkoutLiveView.REST, h.view.state);
        assertEquals("s-3", h.view.setId);
        h.now += 120L;
        assertEquals(WorkoutSession.FEEDBACK_NONE, pressStart("s-3"));
        WorkoutMirror.Snapshot s = replayed();
        assertEquals("set 2 stays logged", 2, s.setsDone);
        assertEquals(WorkoutMirror.REST, s.phase);
        assertEquals("s-2", s.logged.setId);
        assertFalse(h.view.started);
        // the start pressed on purpose, after the guard, cuts the rest short and starts set 3
        h.now += WorkoutMirror.START_GUARD_MS;
        assertEquals(WorkoutSession.FEEDBACK_CLICK, pressStart("s-3"));
        s = replayed();
        assertEquals(WorkoutMirror.WORKING, s.phase);
        assertTrue(h.view.started);
        assertEquals("s-3", h.view.setId);
        // the undo with an id keeps its own 2 s guard (DONE's "undo last set", the app, the watch)
        assertEquals(0, queued(WorkoutMirror.C_UNDO));
    }

    // ---- watch sync v4 (D38, design §5.4-5.6) --------------------------------------------------

    static final long DEVICE = 42L;

    /** A v4 batch from run {@code ws}, sent at watch time {@code t0}. */
    static WorkoutWatch.Message batch(long ws, long t0, String sid, Object[]... cs) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("t", "cmd");
        m.put("p", 1);
        m.put("ws", ws);
        m.put("t0", t0);
        m.put("rv", 1);
        m.put("sid", sid);
        List<Object> list = new ArrayList<>();
        for (Object[] e : cs) list.add(java.util.Arrays.asList(e));
        m.put("cs", list);
        return WorkoutWatch.parse(m);
    }

    @Test
    public void aWatchBatchIsAppliedBackDatedUnderOneRefresh() throws Exception {
        start("s1"); // plan started at T0 - 60 s; READY s1-1 (sk 0)
        int watches = h.watch.size();
        long R = h.now + 5_000L;
        h.now = R;
        // pressed 2 s before it was sent (pl 8 000, t0 10 000): pt = the same moment on the phone's clock
        long pt = R - 2_000L - (T0 - 60_000L);
        WatchSync.Result r = WorkoutSession.pressWatchBatch(null, DEVICE, batch(9, 10_000, "s1", new Object[] {1, "log", 0, 0, pt, "", 8_000}, new Object[] {2, "reps", 1, 6, pt + 1_000, "", 9_000}), R);
        assertNotNull(r);
        assertEquals(2, r.commands.size());
        assertEquals(R - 2_000L, r.commands.get(0).at);
        assertTrue(r.commands.get(0).wg);
        assertEquals(2, r.ack.lastQ);
        assertEquals(1, h.watch.size() - watches); // one refresh for the batch
        assertEquals("rest", h.watch.get(h.watch.size() - 1).get("ph"));
        assertEquals(2, h.emitted);
        // the queue keeps wg; the ack is persisted for the device and read without the lock
        JSONArray q = new JSONArray(h.prefs.getString("queue", "[]"));
        assertEquals(1, q.getJSONObject(0).getInt("wg"));
        assertEquals(r.ack, WorkoutSession.watchAck(null, DEVICE));
        assertNotNull(h.prefs.getString("watchAck." + DEVICE, null));
        WorkoutSession.resetForTest(); // a new process
        assertEquals(r.ack, WorkoutSession.watchAck(null, DEVICE));
        assertNull(WorkoutSession.watchAck(null, DEVICE + 1));
    }

    @Test
    public void aBatchWithNothingNewStillUpdatesTheAckButDoesNotRefresh() throws Exception {
        start("s1");
        WorkoutWatch.Message msg = batch(9, 10_000, "s1", new Object[] {1, "log", 1, 0, 70_000, "", 8_000}); // s1-2: not the cursor
        int watches = h.watch.size();
        WatchSync.Result r = WorkoutSession.pressWatchBatch(null, DEVICE, msg, h.now);
        assertTrue(r.commands.isEmpty());
        assertFalse(r.entries.get(0).applied);
        assertEquals(1, WorkoutSession.watchAck(null, DEVICE).lastQ);
        assertEquals(watches, h.watch.size()); // GarminLink's forced reply answers it
        assertEquals(0, h.emitted);
    }

    @Test
    public void noSessionToApplyTo_rejectsTheBatchAndAcknowledgesIt() throws Exception {
        WatchSync.Result r = WorkoutSession.pressWatchBatch(null, DEVICE, batch(9, 10_000, "s1", new Object[] {1, "start", 0, 0, 70_000, "", 8_000}), h.now);
        assertTrue(r.commands.isEmpty());
        assertEquals(1, r.ack.lastQ);
        start("s1");
        h.now += WorkoutSession.STALE_SESSION_MS + 1; // nobody touched it for 3 h: saved natively, not revived
        r = WorkoutSession.pressWatchBatch(null, DEVICE, batch(9, 11_000, "s1", new Object[] {2, "start", 0, 0, 70_000, "", 8_000}), h.now);
        assertTrue(r.commands.isEmpty());
        assertEquals(2, r.ack.lastQ);
        assertTrue(h.prefs.getBoolean("pendingSave", false));
        assertNull(WorkoutSession.pressWatchBatch(null, DEVICE, WorkoutWatch.parse(msg("t", "cmd", "p", 1, "c", "start")), h.now));
    }

    @Test
    public void anyV4MessageEchoesItsT0AndANewRunResetsTheAck() throws Exception {
        start("s1");
        WorkoutSession.pressWatchBatch(null, DEVICE, batch(9, 10_000, "s1", new Object[] {1, "log", 1, 0, 70_000, "", 8_000}), h.now);
        WorkoutSession.onWatchMessage(null, DEVICE, 9L, 20_000L, h.now + 1_000L);
        WatchSync.Ack a = WorkoutSession.watchAck(null, DEVICE);
        assertEquals(1, a.lastQ);
        assertEquals(Long.valueOf(20_000L), a.echoT0);
        assertEquals(Long.valueOf(h.now + 1_000L), a.echoAt);
        WorkoutSession.onWatchMessage(null, DEVICE, null, 30_000L, h.now); // a v3 message: nothing
        assertEquals(a, WorkoutSession.watchAck(null, DEVICE));
        WorkoutSession.onWatchMessage(null, DEVICE, 10L, null, h.now + 2_000L); // the watch app restarted
        a = WorkoutSession.watchAck(null, DEVICE);
        assertEquals(10, a.ws);
        assertEquals(0, a.lastQ);
        assertNull(a.echoT0);
    }

    @Test
    public void aWatchPressKeepsTheWorkoutFresh() throws Exception {
        // nothing but the watch for almost 3 h (the phone app asleep): its presses count as touches,
        // so the next one is applied instead of the workout being saved as forgotten
        start("s1");
        h.now += WorkoutSession.STALE_SESSION_MS - 60_000L;
        WatchSync.Result r = WorkoutSession.pressWatchBatch(null, DEVICE, batch(9, 10_000, "s1", new Object[] {1, "start", 0, 0, h.now - (T0 - 60_000L), "", 10_000}), h.now);
        assertEquals(1, r.commands.size());
        h.now += 120_000L;
        r = WorkoutSession.pressWatchBatch(null, DEVICE, batch(9, 20_000, "s1", new Object[] {2, "log", 0, 0, h.now - (T0 - 60_000L), "", 20_000}), h.now);
        assertEquals(1, r.commands.size());
        assertFalse(h.prefs.getBoolean("pendingSave", false));
    }

    @Test
    public void theEchoAloneIsNotWrittenToDisk() throws Exception {
        // every watch message moves the echo (an hr batch every 5 s): it stays in memory, and the
        // prefs file with the plan, the snapshot and the queue is rewritten only when the ack moves
        start("s1");
        WorkoutSession.onWatchMessage(null, DEVICE, 9L, 10_000L, h.now);
        String stored = h.prefs.getString("watchAck." + DEVICE, null);
        assertNotNull("a new run is written", stored);
        for (int i = 1; i <= 3; i++) WorkoutSession.onWatchMessage(null, DEVICE, 9L, 10_000L + i * 5_000L, h.now + i * 5_000L);
        assertEquals(Long.valueOf(25_000L), WorkoutSession.watchAck(null, DEVICE).echoT0);
        assertEquals(stored, h.prefs.getString("watchAck." + DEVICE, null));
        WorkoutSession.pressWatchBatch(null, DEVICE, batch(9, 30_000, "s1", new Object[] {1, "log", 1, 0, 70_000, "", 29_000}), h.now + 20_000L);
        assertNotEquals("lastQ moved", stored, h.prefs.getString("watchAck." + DEVICE, null));
        WorkoutSession.resetForTest(); // a new process
        assertEquals(1, WorkoutSession.watchAck(null, DEVICE).lastQ);
    }

    static Map<String, Object> msg(Object... kv) {
        Map<String, Object> m = new HashMap<>();
        for (int i = 0; i + 1 < kv.length; i += 2) m.put((String) kv[i], kv[i + 1]);
        return m;
    }

    /** s1-1 logged at {@code at} (in the JS snapshot): REST before s1-2 (sk 1) for 90 s. */
    static JSONObject restAfterFirst(long at, long rev, long nativeSeq) throws Exception {
        JSONObject logged = new JSONObject()
            .put("setId", "s1-1")
            .put("exercise", new JSONObject().put("he", "לחיצת חזה").put("en", "Bench Press"))
            .put("setNo", 1)
            .put("setCount", 2)
            .put("exerciseIndex", 0)
            .put("reps", 8)
            .put("weightKg", 80);
        return ready(at).put("rev", rev).put("nativeSeq", nativeSeq).put("phase", "rest").put("stepIndex", 1).put("restEndsAt", at + 90_000L).put("restSec", 90)
            .put("pendingReps", 8).put("pendingWeightKg", 80).put("setsDone", 1).put("logged", logged).put("lastLogAt", at).put("updatedAt", at);
    }

    @Test
    public void anUndoJsMustApplyIsDeferredUntilASnapshotCoversIt() throws Exception {
        assertTrue(WorkoutSession.start(null, plan("s1"), restAfterFirst(h.now, 2, 0)));
        long R = h.now + 3_000L;
        h.now = R;
        long pt = R - 1_000L - (T0 - 60_000L);
        WatchSync.Result r = WorkoutSession.pressWatchBatch(null, DEVICE, batch(9, 10_000, "s1", new Object[] {1, "undo", 1, 0, pt, "l", 9_000}), R);
        assertEquals(1, r.commands.size());
        assertEquals("s1-1", r.commands.get(0).id);
        assertEquals("rest", WorkoutSession.watchState(null).get("ph")); // the native undo stack is empty: JS decides
        WatchSync.Ack a = WorkoutSession.watchAck(null, DEVICE);
        assertEquals(1, a.dq);
        assertEquals(1, a.dseq);
        // a snapshot that does not cover the undo yet keeps it deferred
        h.now += 500L;
        assertEquals(WorkoutSession.UpdateResult.ACCEPTED, WorkoutSession.update(null, restAfterFirst(T0, 3, 0)));
        assertEquals(1, WorkoutSession.watchAck(null, DEVICE).dq);
        // JS replayed it (nativeSeq 1): READY s1-1 again; the deferral ends and the watch gets the state
        int watches = h.watch.size();
        assertEquals(WorkoutSession.UpdateResult.ACCEPTED, WorkoutSession.update(null, ready(T0).put("rev", 4).put("nativeSeq", 1)));
        a = WorkoutSession.watchAck(null, DEVICE);
        assertEquals(0, a.dq);
        assertEquals(0, a.dseq);
        assertEquals(1, a.lastQ);
        assertEquals(watches + 1, h.watch.size());
        assertEquals("ready", h.watch.get(h.watch.size() - 1).get("ph"));
        WorkoutSession.resetForTest(); // persisted
        assertEquals(0, WorkoutSession.watchAck(null, DEVICE).dq);
    }

    @Test
    public void aStateBuiltBeforeTheDeferralSettledKeepsItsAd() throws Exception {
        // update() settles the deferral on the plugin thread; the state that shows the undo reaches
        // the main thread after it. A send of the older state in between must not tell the watch the
        // undo is over ("Not undone"): it keeps ad, and the newer state goes without.
        assertTrue(WorkoutSession.start(null, plan("s1"), restAfterFirst(h.now, 2, 0)));
        long R = h.now + 3_000L;
        h.now = R;
        long pt = R - 1_000L - (T0 - 60_000L);
        WorkoutSession.pressWatchBatch(null, DEVICE, batch(9, 10_000, "s1", new Object[] {1, "undo", 1, 0, pt, "l", 9_000}), R);
        Map<String, Object> before = h.watch.get(h.watch.size() - 1);
        Map<String, Object> reply = WorkoutSession.watchState(null); // a reply or heartbeat built meanwhile
        assertEquals(WorkoutSession.UpdateResult.ACCEPTED, WorkoutSession.update(null, ready(T0).put("rev", 4).put("nativeSeq", 1)));
        Map<String, Object> after = h.watch.get(h.watch.size() - 1);
        WatchSync.Ack live = WorkoutSession.watchAck(null, DEVICE);
        assertEquals(0, live.dq);
        Map<String, Object> old = GarminLink.outgoingTo(DEVICE, before, null, live, 4, h.now);
        assertEquals("rest", old.get("ph"));
        assertEquals(1, old.get("aq"));
        assertEquals(1, old.get("ad"));
        Map<String, Object> next = GarminLink.outgoingTo(DEVICE, after, null, live, 4, h.now);
        assertEquals("ready", next.get("ph"));
        assertFalse(next.containsKey("ad"));
        assertEquals(1, GarminLink.outgoingTo(DEVICE, reply, null, live, 4, h.now).get("ad"));
        Map<String, Object> now = WorkoutSession.watchState(null);
        assertFalse(GarminLink.outgoingTo(DEVICE, now, null, live, 4, h.now).containsKey("ad"));
    }

    @Test
    public void aDeferredUndoAlsoEndsWithStart_andAnotherSessionEndsIt() throws Exception {
        assertTrue(WorkoutSession.start(null, plan("s1"), restAfterFirst(h.now, 2, 0)));
        h.now += 3_000L;
        WorkoutSession.pressWatchBatch(null, DEVICE, batch(9, 10_000, "s1", new Object[] {1, "undo", 1, 0, h.now - (T0 - 60_000L), "l", 10_000}), h.now);
        assertEquals(1, WorkoutSession.watchAck(null, DEVICE).dq);
        // a new process: the ack is loaded with the session, before the watch says anything
        WorkoutSession.resetForTest();
        // JS's plan changed with the undo, so the covering snapshot comes with start()
        assertTrue(WorkoutSession.start(null, plan("s1"), ready(T0).put("rev", 4).put("nativeSeq", 1)));
        assertEquals(0, WorkoutSession.watchAck(null, DEVICE).dq);

        WorkoutSession.pressWatchBatch(null, DEVICE, batch(9, 11_000, "s1", new Object[] {2, "undo", -1, 0, -1, "l", 11_000}), h.now); // not DONE: rejected
        assertEquals(0, WorkoutSession.watchAck(null, DEVICE).dq);
        assertTrue(WorkoutSession.start(null, plan("s1"), restAfterFirst(h.now, 5, 1)));
        WorkoutSession.pressWatchBatch(null, DEVICE, batch(9, 12_000, "s1", new Object[] {3, "undo", 1, 0, -1, "l", 12_000}), h.now + 100L);
        assertEquals(3, WorkoutSession.watchAck(null, DEVICE).dq);
        assertTrue(WorkoutSession.start(null, plan("s2"), ready(h.now))); // another workout
        assertEquals(0, WorkoutSession.watchAck(null, DEVICE).dq);
        assertEquals(3, WorkoutSession.watchAck(null, DEVICE).lastQ);
    }
}
