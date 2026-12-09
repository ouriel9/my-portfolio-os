package app.forma.training;

import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import android.app.Instrumentation;
import android.app.KeyguardManager;
import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.app.UiAutomation;
import android.content.Context;
import android.content.Intent;
import android.content.res.Configuration;
import android.content.res.Resources;
import android.graphics.Bitmap;
import android.graphics.Rect;
import android.graphics.drawable.Icon;
import android.media.MediaMetadata;
import android.media.session.MediaSession;
import android.media.session.PlaybackState;
import android.os.Build;
import android.os.Bundle;
import android.os.SystemClock;
import android.service.notification.StatusBarNotification;
import android.util.Log;
import androidx.test.ext.junit.runners.AndroidJUnit4;
import androidx.test.platform.app.InstrumentationRegistry;
import androidx.test.uiautomator.By;
import androidx.test.uiautomator.BySelector;
import androidx.test.uiautomator.Configurator;
import androidx.test.uiautomator.Direction;
import androidx.test.uiautomator.UiDevice;
import androidx.test.uiautomator.UiObject2;
import java.io.File;
import java.io.FileOutputStream;
import java.io.FileWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.io.Writer;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.function.BooleanSupplier;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.MethodSorters;

/**
 * Screenshots of the REAL workout notifications (not a mock-up): each state is posted through the
 * code paths the app uses (WorkoutSession.start with a plan / snapshot shaped like
 * src/features/focus/sessionPlan.ts sends them, the foreground service, the end-of-rest alarm,
 * RestTimerNotifications for the classic rest timer), then UiAutomator photographs the status
 * bar, the shade (collapsed and expanded), the lock screen and the heads-up "rest over" alert.
 *
 * <p>Not a regression test: nothing is asserted about the pixels. Run by
 * .github/workflows/notification-shots.yml on an emulator, once per (system language, plan
 * language, theme); the workflow switches the system language and the dark theme between runs.
 *
 * <p>Instrumentation arguments (all optional):
 * <ul>
 *   <li>{@code plan}: he | en, the plan's language (default he)</li>
 *   <li>{@code theme}: light | dark, only for the file names; the workflow sets the theme
 *       before the run (cmd uimode night yes|no), this test sets it too when it differs</li>
 *   <li>{@code sys}: a label of the system language for the file names (default: the system's)</li>
 *   <li>{@code run}: a run number for the file names (orders the files)</li>
 *   <li>{@code states}: comma list of state numbers or names to capture (default all), e.g. 01,03,06</li>
 * </ul>
 *
 * <p>Output: PNGs + manifest_*.tsv + info_*.txt in /sdcard/Android/media/app.forma.training/notif-shots/
 * (falls back to the app's external files dir).
 */
@RunWith(AndroidJUnit4.class)
@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class NotificationShotsTest {

    private static final String TAG = "NotifShots";
    private static final String SYSUI = "com.android.systemui";
    private static final String MUSIC_CHANNEL = "notif_shots_music";
    private static final int MUSIC_ID = 9901;

    private static Instrumentation instr;
    private static Context ctx;
    private static UiDevice device;
    private static NotificationManager nm;
    private static KeyguardManager km;
    private static File outDir;
    private static String plan;
    private static String theme;
    private static String sys;
    private static String run;
    private static String[] onlyStates;
    private static float density;
    private static long rev = 1;

    private static MediaSession music;

    /** Notes of the current state (info_*.txt). */
    private final StringBuilder notes = new StringBuilder();
    private String state = "";

    // =========================================================================================
    // Setup
    // =========================================================================================

    @BeforeClass
    public static void setUpClass() throws Exception {
        instr = InstrumentationRegistry.getInstrumentation();
        ctx = instr.getTargetContext();
        device = UiDevice.getInstance(instr);
        nm = (NotificationManager) ctx.getSystemService(Context.NOTIFICATION_SERVICE);
        km = (KeyguardManager) ctx.getSystemService(Context.KEYGUARD_SERVICE);
        density = ctx.getResources().getDisplayMetrics().density;

        Bundle args = InstrumentationRegistry.getArguments();
        plan = "en".equals(args.getString("plan")) ? "en" : "he";
        theme = "dark".equals(args.getString("theme")) ? "dark" : "light";
        String sysArg = args.getString("sys");
        sys = sysArg != null && !sysArg.isEmpty() ? sysArg : Resources.getSystem().getConfiguration().getLocales().get(0).getLanguage();
        sys = sys.replace("iw", "he").replaceAll("[^A-Za-z0-9-]", "");
        String runArg = args.getString("run");
        run = runArg != null && runArg.matches("[0-9]{1,2}") ? runArg : "0";
        String statesArg = args.getString("states");
        onlyStates = statesArg != null && !statesArg.trim().isEmpty() ? statesArg.trim().split("\\s*,\\s*") : new String[0];

        outDir = outputDir();

        String pkg = ctx.getPackageName();
        sh("pm grant " + pkg + " android.permission.POST_NOTIFICATIONS");
        if (Build.VERSION.SDK_INT >= 33) {
            try {
                ua().grantRuntimePermission(pkg, "android.permission.POST_NOTIFICATIONS");
            } catch (RuntimeException e) {
                Log.w(TAG, "grantRuntimePermission", e);
            }
        }
        // The foreground service starts from the test (the app is not on screen): the battery
        // allowlist is one of the documented exemptions from the background-start rule.
        sh("cmd deviceidle whitelist +" + pkg);
        sh("cmd notification set_dnd off");
        sh("settings put global heads_up_notifications_enabled 1");
        sh("settings put system screen_off_timeout 1800000");
        sh("cmd lock_settings set-disabled false");
        sh("am broadcast -a android.intent.action.CLOSE_SYSTEM_DIALOGS");

        // The workflow sets the theme before the run; set it here too when it differs.
        boolean night = (ctx.getResources().getConfiguration().uiMode & Configuration.UI_MODE_NIGHT_MASK) == Configuration.UI_MODE_NIGHT_YES;
        if (night != "dark".equals(theme)) {
            sh("cmd uimode night " + ("dark".equals(theme) ? "yes" : "no"));
            SystemClock.sleep(3000);
        }

        cleanupNotifications();
        unlock();
        device.pressHome();
        device.waitForIdle(2000);

        appendFile(infoFile(), "# notification shots: api " + Build.VERSION.SDK_INT + " (Android " + Build.VERSION.RELEASE + ", "
            + Build.MODEL + "), system locale " + Resources.getSystem().getConfiguration().getLocales().toLanguageTags()
            + ", plan " + plan + ", theme " + theme + " (night=" + nightNow() + "), display " + device.getDisplayWidth() + "x"
            + device.getDisplayHeight() + " @" + density + ", promoted-permission " + reflect(nm, "canPostPromotedNotifications") + "\n");
    }

    @SuppressWarnings("deprecation") // getExternalMediaDirs: still the one app folder adb can always pull (AGP uses it too)
    private static File outputDir() {
        File base = null;
        File[] media = ctx.getExternalMediaDirs();
        if (media != null && media.length > 0 && media[0] != null) base = media[0];
        if (base == null) base = ctx.getExternalFilesDir(null);
        if (base == null) base = ctx.getFilesDir();
        File dir = new File(base, "notif-shots");
        if (!dir.isDirectory() && !dir.mkdirs()) Log.w(TAG, "mkdirs failed: " + dir);
        Log.i(TAG, "output: " + dir.getAbsolutePath());
        return dir;
    }

    @Before
    public void setUp() throws Exception {
        cleanupNotifications();
        closeShade();
        unlock();
        device.pressHome();
        device.waitForIdle(1500);
    }

    @After
    public void tearDown() throws Exception {
        try {
            if (!state.isEmpty()) appendFile(infoFile(), "\n## " + state + "\n" + notes + "\n");
        } catch (IOException e) {
            Log.w(TAG, "info", e);
        }
        closeShade();
        unlock();
        cleanupNotifications();
        device.pressHome();
    }

    private static void cleanupNotifications() {
        try {
            WorkoutSession.stop(ctx);
        } catch (RuntimeException e) {
            Log.w(TAG, "WorkoutSession.stop", e);
        }
        try {
            RestTimerNotifications.stop(ctx, false, true, null);
        } catch (RuntimeException e) {
            Log.w(TAG, "RestTimerNotifications.stop", e);
        }
        stopMusic();
        nm.cancelAll();
        SystemClock.sleep(400);
    }

    // =========================================================================================
    // The states
    // =========================================================================================

    /** Working on set 2/4 of the bench press (80 kg × 8), 25 s into the set. */
    @Test
    public void s01_working() throws Exception {
        begin("01-working");
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, 0, 2, 1), Workout.snapshot("working", now - 25_000L, null, null, 8, 80.0, null, 1, 1, now));
        captureAll(ongoingTitle(), true);
    }

    /** Ready for set 2/4 (the workout clock runs, [Start set]). */
    @Test
    public void s02_ready() throws Exception {
        begin("02-ready");
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, 0, 2, 1), Workout.snapshot("ready", now, null, null, 8, 80.0, null, 1, 1, now));
        captureAll(ongoingTitle(), false);
    }

    /** Rest 1:30 after set 2/4, counting down; next: set 3/4. */
    @Test
    public void s03_rest() throws Exception {
        begin("03-rest");
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, 0, 3, 2), Workout.restSnapshot(now, 90, 0, 2, 2));
        captureAll(ongoingTitle(), true);
    }

    /** Rest 2:00 after the last bench set; next: the first set of the next exercise. */
    @Test
    public void s04_restNextExercise() throws Exception {
        begin("04-rest-next-exercise");
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, 1, 1, 4), Workout.restSnapshot(now, 120, 0, 4, 4));
        captureAll(ongoingTitle(), false);
    }

    /** The rest of 03 while music plays (a media session + MediaStyle notification, as a player posts). */
    @Test
    public void s05_restWithMusic() throws Exception {
        begin("05-rest-music");
        startMusic();
        SystemClock.sleep(1000);
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, 0, 3, 2), Workout.restSnapshot(now, 90, 0, 2, 2));
        captureAll(ongoingTitle(), true);
    }

    /**
     * The rest ends through the real end-of-rest alarm: (a) on the home screen, the heads-up alert,
     * then the shade / lock screen with the overtime notification + the alert; (b) the same rest
     * end while the phone is locked with the screen off (what is on the lock screen on waking it).
     */
    @Test
    public void s06_restOver() throws Exception {
        begin("06-rest-over");
        long now = System.currentTimeMillis();
        long endsAt = now + 8_000L;
        startSession(Workout.plan(plan, now, 0, 3, 2), Workout.restSnapshotEnding(now, endsAt, 90, 0, 2, 2));
        waitForAlert(WorkoutNotifications.ID_ALERT, endsAt, true);
        String alertTitle = titleOf(WorkoutNotifications.ID_ALERT);
        step("headsup", () -> captureHeadsUp(alertTitle));
        waitHeadsUpGone();
        captureAll(ongoingTitle(), true);

        // (b) arrival while locked
        cleanupNotifications();
        unlock();
        device.pressHome();
        now = System.currentTimeMillis();
        endsAt = now + 8_000L;
        startSession(Workout.plan(plan, now, 0, 3, 2), Workout.restSnapshotEnding(now, endsAt, 90, 0, 2, 2));
        device.sleep();
        waitForAlert(WorkoutNotifications.ID_ALERT, endsAt, true);
        SystemClock.sleep(1500);
        device.wakeUp();
        SystemClock.sleep(1800);
        note("lock-arrival: keyguard locked=" + km.isKeyguardLocked());
        step("lock-arrival", () -> {
            Bitmap b = shot();
            if (b != null) saveLock(b, "lock-arrival", titleOf(WorkoutNotifications.ID_ALERT));
        });
    }

    /** Every set logged (all sets done, waiting for the finish in the app). */
    @Test
    public void s07_done() throws Exception {
        begin("07-done");
        long now = System.currentTimeMillis();
        startSession(Workout.donePlan(plan, now), Workout.doneSnapshot(now));
        captureAll(ongoingTitle(), false);
    }

    /** The rest timer on its own (the classic workout view): 1:30 countdown with −15 / +15 / Skip. */
    @Test
    public void s08_timer() throws Exception {
        begin("08-timer");
        RestTimerNotifications.start(ctx, Workout.timerPatch(plan, System.currentTimeMillis() + 90_000L, 90));
        waitForNotification(RestTimerNotifications.ID_COUNTDOWN, 4000);
        note(describeActive());
        captureAll(titleOf(RestTimerNotifications.ID_COUNTDOWN), true);
    }

    /** The rest timer's own "rest over" alert (heads-up, then shade and lock screen). */
    @Test
    public void s09_timerOver() throws Exception {
        begin("09-timer-over");
        long endsAt = System.currentTimeMillis() + 8_000L;
        RestTimerNotifications.start(ctx, Workout.timerPatch(plan, endsAt, 90));
        waitForAlert(RestTimerNotifications.ID_FINISHED, endsAt, false);
        String alertTitle = titleOf(RestTimerNotifications.ID_FINISHED);
        step("headsup", () -> captureHeadsUp(alertTitle));
        waitHeadsUpGone();
        captureAll(titleOf(RestTimerNotifications.ID_FINISHED), false);
    }

    // =========================================================================================
    // Posting
    // =========================================================================================

    private void begin(String name) {
        boolean wanted = onlyStates.length == 0;
        for (String s : onlyStates) {
            if (!s.isEmpty() && name.startsWith(s)) wanted = true;
        }
        assumeTrue("state " + name + " not requested", wanted);
        state = name;
        notes.setLength(0);
        Log.i(TAG, "state " + name);
    }

    /** WorkoutSession.start (the JS bridge's start) + the foreground service, as while Spotter is on screen. */
    private void startSession(JSONObject planJson, JSONObject snapJson) {
        assertTrue("WorkoutSession.start refused the plan / snapshot", WorkoutSession.start(ctx, planJson, snapJson));
        // In the app the service starts while Spotter is visible and keeps running with the phone
        // locked; on Android 8-15 its notification is then the colourised one.
        WorkoutSessionService.start(ctx);
        boolean fgs = waitFor(WorkoutSessionService::isRunning, 6000);
        note("foreground service running: " + fgs + (fgs ? "" : " (the notification is the plain, non-colourised post)"));
        waitForNotification(WorkoutNotifications.ID_ONGOING, 4000);
        SystemClock.sleep(700);
        note(describeActive());
    }

    /** Waits for the end-of-rest alarm to post the alert; calls the alarm handler itself if it does not come. */
    private void waitForAlert(int id, long endsAt, boolean session) {
        long wait = Math.max(0L, endsAt - System.currentTimeMillis()) + 20_000L;
        boolean posted = waitFor(() -> active(id) != null, wait);
        if (!posted) {
            note("the alarm did not post the alert within " + (wait / 1000) + " s: calling the alarm handler directly");
            if (session) WorkoutSession.onAlarm(ctx, endsAt);
            else RestTimerNotifications.onAlarm(ctx, RestTimerNotifications.load(ctx).sessionId);
            posted = waitFor(() -> active(id) != null, 4000);
        } else {
            note("alert posted by the real alarm, " + (System.currentTimeMillis() - endsAt) + " ms after the rest end (polling)");
        }
        note("alert posted: " + posted);
        note(describeActive());
    }

    private static void startMusic() {
        instr.runOnMainSync(() -> {
            music = new MediaSession(ctx, "notif-shots-music");
            music.setMetadata(
                new MediaMetadata.Builder()
                    .putString(MediaMetadata.METADATA_KEY_TITLE, "Workout Mix")
                    .putString(MediaMetadata.METADATA_KEY_ARTIST, "Gym Playlist")
                    .putLong(MediaMetadata.METADATA_KEY_DURATION, 214_000L)
                    .build()
            );
            music.setPlaybackState(
                new PlaybackState.Builder()
                    .setState(PlaybackState.STATE_PLAYING, 63_000L, 1f)
                    .setActions(
                        PlaybackState.ACTION_PLAY |
                        PlaybackState.ACTION_PAUSE |
                        PlaybackState.ACTION_PLAY_PAUSE |
                        PlaybackState.ACTION_SKIP_TO_NEXT |
                        PlaybackState.ACTION_SKIP_TO_PREVIOUS |
                        PlaybackState.ACTION_SEEK_TO
                    )
                    .build()
            );
            music.setActive(true);
        });
        NotificationChannel ch = new NotificationChannel(MUSIC_CHANNEL, "Music (screenshot test)", NotificationManager.IMPORTANCE_LOW);
        nm.createNotificationChannel(ch);
        PendingIntent noop = PendingIntent.getBroadcast(
            ctx,
            MUSIC_ID,
            new Intent("app.forma.training.test.NOOP").setPackage(ctx.getPackageName()),
            PendingIntent.FLAG_IMMUTABLE
        );
        Notification n = new Notification.Builder(ctx, MUSIC_CHANNEL)
            .setSmallIcon(android.R.drawable.ic_media_play)
            .setContentTitle("Workout Mix")
            .setContentText("Gym Playlist")
            .setOngoing(true)
            .addAction(new Notification.Action.Builder(Icon.createWithResource("android", android.R.drawable.ic_media_previous), "Previous", noop).build())
            .addAction(new Notification.Action.Builder(Icon.createWithResource("android", android.R.drawable.ic_media_pause), "Pause", noop).build())
            .addAction(new Notification.Action.Builder(Icon.createWithResource("android", android.R.drawable.ic_media_next), "Next", noop).build())
            .setStyle(new Notification.MediaStyle().setMediaSession(music.getSessionToken()).setShowActionsInCompactView(0, 1, 2))
            .build();
        nm.notify(MUSIC_ID, n);
    }

    private static void stopMusic() {
        if (nm != null) nm.cancel(MUSIC_ID);
        final MediaSession s = music;
        music = null;
        if (s == null) return;
        instr.runOnMainSync(() -> {
            try {
                s.setActive(false);
                s.release();
            } catch (RuntimeException ignored) {
                // released already
            }
        });
    }

    // =========================================================================================
    // Capturing
    // =========================================================================================

    /** Status bar (home screen), shade collapsed + expanded, lock screen (+ expanded on it). */
    private void captureAll(String title, boolean lockToggle) throws Exception {
        String marker = marker(title);
        note("row marker: " + printable(marker));
        step("statusbar", this::captureStatusBar);
        step("shade", () -> captureShade(marker));
        step("lock", () -> captureLock(marker, lockToggle));
    }

    private interface Step {
        void run() throws Exception;
    }

    /** One capture step; a failure is noted and the next step still runs. */
    private void step(String name, Step s) {
        try {
            s.run();
        } catch (Throwable t) {
            Log.e(TAG, state + " " + name, t);
            note("ERROR in " + name + ": " + t);
            closeShade();
            try {
                unlock();
            } catch (Exception ignored) {
                // next step
            }
        }
    }

    private void captureStatusBar() throws Exception {
        closeShade();
        device.pressHome();
        device.waitForIdle(1000);
        SystemClock.sleep(600);
        Bitmap b = shot();
        if (b == null) return;
        int h = Math.min(b.getHeight(), Math.max(statusBarHeight(), dp(32)) + dp(16));
        save(crop(b, 0, 0, b.getWidth(), h), "statusbar");
    }

    private void captureShade(String marker) throws Exception {
        if (!device.openNotification()) sh("cmd statusbar expand-notifications");
        UiObject2 row = findRow(marker, 6000);
        SystemClock.sleep(900);
        Rect r1 = row != null ? bounds(row) : null;
        Bitmap first = shot();
        int bottom1 = first != null && r1 != null ? shadeBottom(first, r1) : 0;
        if (row == null || r1 == null) {
            note("shade: notification row NOT found (full screenshot saved as shade-open)");
            if (first != null) save(first, "shade-open");
            return;
        }
        note("shade: row " + describeRow(row) + " h=" + r1.height());
        boolean toggled = toggle(row);
        SystemClock.sleep(1000);
        UiObject2 row2 = findRow(marker, 3000);
        Rect r2 = row2 != null ? bounds(row2) : null;
        Bitmap second = shot();
        int bottom2 = second != null && r2 != null ? shadeBottom(second, r2) : 0;
        if (!toggled || r2 == null || second == null || r2.height() == r1.height()) {
            note("shade: expand toggle had no visible effect (" + (toggled ? "toggled" : "no expand button") + ", h2="
                + (r2 != null ? r2.height() : -1) + "); one state saved as shade-open");
            if (first != null) save(crop(first, 0, 0, first.getWidth(), bottom1), "shade-open");
            return;
        }
        boolean openWasExpanded = r1.height() > r2.height();
        note("shade: on opening the shade the notification is " + (openWasExpanded ? "EXPANDED" : "COLLAPSED") + " (h=" + r1.height()
            + " vs " + r2.height() + " after the toggle)");
        if (first != null) save(crop(first, 0, 0, first.getWidth(), bottom1), openWasExpanded ? "shade-expanded" : "shade-collapsed");
        save(crop(second, 0, 0, second.getWidth(), bottom2), openWasExpanded ? "shade-collapsed" : "shade-expanded");
        closeShade();
    }

    private void captureLock(String marker, boolean toggle) throws Exception {
        closeShade();
        device.pressHome();
        device.sleep();
        SystemClock.sleep(1200);
        device.wakeUp();
        SystemClock.sleep(1800);
        note("lock: keyguard locked=" + km.isKeyguardLocked());
        Bitmap b = shot();
        if (b == null) return;
        saveLock(b, "lock", marker);
        if (toggle) {
            UiObject2 row = findRow(marker, 2000);
            if (row != null && toggle(row)) {
                SystemClock.sleep(1000);
                Bitmap t = shot();
                if (t != null) saveLock(t, "lock-toggled", marker);
            } else {
                note("lock: no row / expand button to toggle");
            }
        }
        unlock();
    }

    /** Lock screen: the whole screen at half size + the notification area at full size. */
    private void saveLock(Bitmap b, String name, String markerOrTitle) throws IOException {
        save(Bitmap.createScaledBitmap(b, b.getWidth() / 2, b.getHeight() / 2, true), name + "-half");
        String marker = marker(markerOrTitle);
        List<UiObject2> rows = rows();
        Rect area = null;
        for (UiObject2 r : rows) {
            Rect rb = bounds(r);
            if (rb == null || rb.height() <= 0) continue;
            if (area == null) area = new Rect(rb);
            else area.union(rb);
        }
        if (area == null) {
            UiObject2 row = findRow(marker, 1000);
            area = row != null ? bounds(row) : null;
        }
        if (area == null) {
            note(name + ": no notification rows found on the lock screen");
            return;
        }
        note(name + ": " + rows.size() + " row(s) on the lock screen, area " + area.toShortString());
        int top = Math.max(0, area.top - dp(24));
        int bottom = Math.min(b.getHeight(), area.bottom + dp(24));
        save(crop(b, 0, top, b.getWidth(), bottom - top), name + "-rows");
    }

    private void captureHeadsUp(String title) throws Exception {
        SystemClock.sleep(500);
        Bitmap b = shot();
        if (b == null) return;
        UiObject2 row = findRow(marker(title), 800);
        Rect r = row != null ? bounds(row) : null;
        int bottom = r != null ? Math.min(b.getHeight(), r.bottom + dp(24)) : b.getHeight() * 2 / 5;
        note("heads-up: row " + (row != null && r != null ? describeRow(row) + " " + r.toShortString() : "not found (top of the screen saved)"));
        save(crop(b, 0, 0, b.getWidth(), bottom), "headsup");
    }

    /** The heads-up banner goes back into the shade after a few seconds. */
    private void waitHeadsUpGone() {
        boolean gone = waitFor(() -> rows().isEmpty(), 12_000);
        if (!gone) note("heads-up still on screen after 12 s");
        SystemClock.sleep(500);
    }

    // =========================================================================================
    // UiAutomator helpers
    // =========================================================================================

    private static BySelector rowSelector() {
        return By.res(SYSUI, "expandableNotificationRow");
    }

    private static List<UiObject2> rows() {
        try {
            return device.findObjects(rowSelector());
        } catch (RuntimeException e) {
            return new ArrayList<>();
        }
    }

    /** The notification row (ExpandableNotificationRow) that shows {@code marker}. */
    private static UiObject2 findRow(String marker, long timeoutMs) {
        if (marker == null || marker.isEmpty()) return null;
        long end = SystemClock.uptimeMillis() + timeoutMs;
        do {
            try {
                UiObject2 row = device.findObject(rowSelector().hasDescendant(By.textContains(marker)));
                if (row != null) return row;
                UiObject2 text = device.findObject(By.textContains(marker));
                if (text != null) {
                    UiObject2 cur = text;
                    UiObject2 content = null;
                    for (int i = 0; i < 14 && cur != null; i++) {
                        String rn = cur.getResourceName();
                        if (rn != null && rn.endsWith("expandableNotificationRow")) return cur;
                        if (rn != null && rn.endsWith("status_bar_latest_event_content") && content == null) content = cur;
                        cur = cur.getParent();
                    }
                    return content != null ? content : text;
                }
            } catch (RuntimeException ignored) {
                // stale while the shade animates: retry
            }
            SystemClock.sleep(250);
        } while (SystemClock.uptimeMillis() < end);
        return null;
    }

    /** Clicks the row's expand button (never the row itself: that would open the app). */
    private static boolean toggle(UiObject2 row) {
        try {
            UiObject2 btn = row.findObject(By.res("android", "expand_button"));
            if (btn == null) btn = row.findObject(By.res("android", "expand_button_touch_container"));
            if (btn != null) {
                btn.click();
                return true;
            }
            // No button found: the shade's own drag-down-to-expand gesture on the row.
            row.swipe(Direction.DOWN, 0.5f);
            return true;
        } catch (RuntimeException e) {
            Log.w(TAG, "toggle", e);
            return false;
        }
    }

    private static Rect bounds(UiObject2 o) {
        try {
            return o.getVisibleBounds();
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static String describeRow(UiObject2 o) {
        try {
            return o.getResourceName() + " " + o.getClassName();
        } catch (RuntimeException e) {
            return "?";
        }
    }

    /** Bottom of the lowest notification row in the shade (+ margin): the shot ends there. */
    private int shadeBottom(Bitmap b, Rect primary) {
        int bottom = primary.bottom;
        for (UiObject2 r : rows()) {
            Rect rb = bounds(r);
            if (rb != null) bottom = Math.max(bottom, rb.bottom);
        }
        return Math.min(b.getHeight(), bottom + dp(40));
    }

    private static void closeShade() {
        try {
            sh("cmd statusbar collapse");
        } catch (RuntimeException ignored) {
            // best effort
        }
        SystemClock.sleep(300);
    }

    private static void unlock() throws Exception {
        if (!device.isScreenOn()) {
            device.wakeUp();
            SystemClock.sleep(800);
        }
        if (!km.isKeyguardLocked()) return;
        sh("wm dismiss-keyguard");
        if (waitFor(() -> !km.isKeyguardLocked(), 2500)) return;
        int w = device.getDisplayWidth();
        int h = device.getDisplayHeight();
        device.swipe(w / 2, h * 4 / 5, w / 2, h / 5, 12);
        sh("input keyevent 82");
        if (!waitFor(() -> !km.isKeyguardLocked(), 2500)) Log.w(TAG, "keyguard still locked");
    }

    // =========================================================================================
    // Screenshots and files
    // =========================================================================================

    private static UiAutomation ua() {
        // The same flags as UiDevice, so this does not replace (and disconnect) UiDevice's connection.
        return instr.getUiAutomation(Configurator.getInstance().getUiAutomationFlags());
    }

    private static Bitmap shot() {
        Bitmap b = null;
        for (int i = 0; i < 3 && b == null; i++) {
            b = ua().takeScreenshot();
            if (b == null) SystemClock.sleep(400);
        }
        if (b == null) {
            Log.w(TAG, "takeScreenshot returned null");
            return null;
        }
        if (Build.VERSION.SDK_INT >= 26 && b.getConfig() == Bitmap.Config.HARDWARE) b = b.copy(Bitmap.Config.ARGB_8888, false);
        return b;
    }

    private static Bitmap crop(Bitmap b, int x, int y, int w, int h) {
        int cx = Math.max(0, Math.min(x, b.getWidth() - 1));
        int cy = Math.max(0, Math.min(y, b.getHeight() - 1));
        int cw = Math.max(1, Math.min(w, b.getWidth() - cx));
        int ch = Math.max(1, Math.min(h, b.getHeight() - cy));
        if (cx == 0 && cy == 0 && cw == b.getWidth() && ch == b.getHeight()) return b;
        return Bitmap.createBitmap(b, cx, cy, cw, ch);
    }

    private void save(Bitmap b, String shotName) throws IOException {
        String name = String.format(
            Locale.US,
            "a%d_r%s_sys-%s_plan-%s_%s_%s_%s.png",
            Build.VERSION.SDK_INT,
            run,
            sys,
            plan,
            theme,
            state,
            shotName
        );
        File f = new File(outDir, name);
        try (OutputStream out = new FileOutputStream(f)) {
            if (!b.compress(Bitmap.CompressFormat.PNG, 100, out)) throw new IOException("PNG encoding failed: " + name);
        }
        appendFile(new File(outDir, String.format(Locale.US, "manifest_a%d_r%s.tsv", Build.VERSION.SDK_INT, run)),
            name + "\t" + b.getWidth() + "x" + b.getHeight() + "\t" + f.length() + "\n");
        Log.i(TAG, "saved " + name);
    }

    private static File infoFile() {
        return new File(outDir, String.format(Locale.US, "info_a%d_r%s.txt", Build.VERSION.SDK_INT, run));
    }

    private static void appendFile(File f, String text) throws IOException {
        try (Writer w = new FileWriter(f, true)) {
            w.write(text);
        }
    }

    private void note(String s) {
        notes.append(s).append('\n');
        Log.i(TAG, state + ": " + s);
    }

    // =========================================================================================
    // Notification inspection
    // =========================================================================================

    private static StatusBarNotification active(int id) {
        try {
            for (StatusBarNotification sbn : nm.getActiveNotifications()) {
                if (sbn.getId() == id) return sbn;
            }
        } catch (RuntimeException ignored) {
            // binder hiccup: poll again
        }
        return null;
    }

    private static void waitForNotification(int id, long timeoutMs) {
        if (!waitFor(() -> active(id) != null, timeoutMs)) Log.w(TAG, "notification " + id + " not posted");
    }

    private static String titleOf(int id) {
        StatusBarNotification sbn = active(id);
        if (sbn == null) return "";
        CharSequence t = sbn.getNotification().extras.getCharSequence(Notification.EXTRA_TITLE);
        return t != null ? t.toString() : "";
    }

    private static String ongoingTitle() {
        return titleOf(WorkoutNotifications.ID_ONGOING);
    }

    /**
     * A search string for the row: the start of the title, cut before any bidi control or
     * no-break space (the accessibility text keeps them, but a plain prefix is the safest match).
     */
    private static String marker(String title) {
        if (title == null) return "";
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < title.length() && sb.length() < 18; i++) {
            char c = title.charAt(i);
            if ((c >= '⁦' && c <= '⁩') || c == '‎' || c == '‏' || c == ' ' || c == '‪' || c == '‬') break;
            sb.append(c);
        }
        return sb.toString().trim();
    }

    /** Every notification of this app: what the shade was given (bidi controls made visible). */
    private static String describeActive() {
        StringBuilder sb = new StringBuilder("active notifications:\n");
        int promotedFlag = staticInt(Notification.class, "FLAG_PROMOTED_ONGOING");
        for (StatusBarNotification sbn : nm.getActiveNotifications()) {
            Notification n = sbn.getNotification();
            Bundle x = n.extras;
            sb.append("  id=").append(sbn.getId());
            if (Build.VERSION.SDK_INT >= 26) {
                String channel = n.getChannelId();
                NotificationChannel ch = channel != null ? nm.getNotificationChannel(channel) : null;
                sb.append(" channel=").append(channel).append(" importance=").append(ch != null ? ch.getImportance() : -1);
            }
            sb.append(" ongoing=").append((n.flags & Notification.FLAG_ONGOING_EVENT) != 0);
            sb.append(" fgs=").append((n.flags & Notification.FLAG_FOREGROUND_SERVICE) != 0);
            sb.append(" flags=0x").append(Integer.toHexString(n.flags));
            sb.append(" promoted=").append(promotedFlag != 0 ? String.valueOf((n.flags & promotedFlag) != 0) : "n/a");
            sb.append(" promotable=").append(reflect(n, "hasPromotableCharacteristics"));
            sb.append(" category=").append(n.category);
            sb.append(" template=").append(x.getString("android.template"));
            sb.append(" colorized=").append(x.getBoolean("android.colorized"));
            sb.append(" chronometer=").append(x.getBoolean(Notification.EXTRA_SHOW_CHRONOMETER));
            sb.append("\n    title=").append(printable(x.getCharSequence(Notification.EXTRA_TITLE)));
            sb.append("\n    text=").append(printable(x.getCharSequence(Notification.EXTRA_TEXT)));
            CharSequence sub = x.getCharSequence(Notification.EXTRA_SUB_TEXT);
            if (sub != null) sb.append("\n    subText=").append(printable(sub));
            if (n.actions != null && n.actions.length > 0) {
                sb.append("\n    actions=");
                for (Notification.Action a : n.actions) sb.append('[').append(printable(a.title)).append(']');
            }
            sb.append('\n');
        }
        return sb.toString();
    }

    /** Bidi controls and no-break spaces written out, so the info file shows exactly what was posted. */
    private static String printable(CharSequence cs) {
        if (cs == null) return "null";
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < cs.length(); i++) {
            char c = cs.charAt(i);
            switch (c) {
                case '⁦':
                    sb.append("<LRI>");
                    break;
                case '⁧':
                    sb.append("<RLI>");
                    break;
                case '⁨':
                    sb.append("<FSI>");
                    break;
                case '⁩':
                    sb.append("<PDI>");
                    break;
                case '‎':
                    sb.append("<LRM>");
                    break;
                case '‏':
                    sb.append("<RLM>");
                    break;
                case ' ':
                    sb.append("<NBSP>");
                    break;
                default:
                    sb.append(c);
            }
        }
        return sb.toString();
    }

    /** A public method that newer platforms have (36.1+), called by name so this compiles against 36. */
    private static String reflect(Object target, String method) {
        try {
            Method m = target.getClass().getMethod(method);
            return String.valueOf(m.invoke(target));
        } catch (ReflectiveOperationException | RuntimeException e) {
            return "n/a";
        }
    }

    private static int staticInt(Class<?> c, String field) {
        try {
            Field f = c.getField(field);
            return f.getInt(null);
        } catch (ReflectiveOperationException | RuntimeException e) {
            return 0;
        }
    }

    // =========================================================================================
    // Small helpers
    // =========================================================================================

    private static String sh(String cmd) {
        try {
            String out = device.executeShellCommand(cmd);
            Log.i(TAG, "$ " + cmd + (out != null && !out.trim().isEmpty() ? " -> " + out.trim() : ""));
            return out;
        } catch (IOException | RuntimeException e) {
            Log.w(TAG, "$ " + cmd + " failed", e);
            return "";
        }
    }

    private static boolean waitFor(BooleanSupplier condition, long timeoutMs) {
        long end = SystemClock.uptimeMillis() + timeoutMs;
        while (true) {
            try {
                if (condition.getAsBoolean()) return true;
            } catch (RuntimeException ignored) {
                // retry
            }
            if (SystemClock.uptimeMillis() >= end) return false;
            SystemClock.sleep(150);
        }
    }

    private static int dp(int v) {
        return Math.round(v * density);
    }

    private static int statusBarHeight() {
        Resources r = Resources.getSystem();
        int id = r.getIdentifier("status_bar_height", "dimen", "android");
        return id > 0 ? r.getDimensionPixelSize(id) : dp(24);
    }

    private static boolean nightNow() {
        return (ctx.getResources().getConfiguration().uiMode & Configuration.UI_MODE_NIGHT_MASK) == Configuration.UI_MODE_NIGHT_YES;
    }

    // =========================================================================================
    // The workout (plan + snapshots as src/features/focus/sessionPlan.ts builds them)
    // =========================================================================================

    static final class Workout {

        private Workout() {}

        /** he, en, sets, kg (null = none), per hand, reps (null = timed), seconds (timed), rest after each set. */
        private static final Object[][] EXERCISES = {
            { "לחיצת חזה במוט על ספסל שטוח", "Flat barbell bench press", 4, 80.0, false, 8, null, 90 },
            { "לחיצת כתפיים עם משקולות", "Dumbbell shoulder press", 3, 22.0, true, 10, null, 75 },
            { "חתירה בכבל בישיבה", "Seated cable row", 3, 60.0, false, 12, null, 75 },
            { "פולי עליון באחיזה רחבה", "Wide-grip lat pulldown", 3, 55.0, false, 10, null, 75 },
            { "כפיפת מרפקים עם מוט", "Barbell curl", 3, 30.0, false, 12, null, 60 },
            { "פלאנק", "Plank", 3, null, false, null, 45, 45 },
        };
        /** Rest between two exercises. */
        private static final int REST_BETWEEN = 120;
        private static final String KG_HE = "ק״ג";

        static int setsTotal() {
            int n = 0;
            for (Object[] e : EXERCISES) n += (Integer) e[2];
            return n;
        }

        static JSONObject text(String he, String en) {
            JSONObject o = new JSONObject();
            put(o, "he", he);
            put(o, "en", en);
            return o;
        }

        /** weightLabel(): "80 ק״ג" / "80 kg", "22 ק״ג לכל יד" / "22 kg/hand", "" for none. */
        static JSONObject weightLabel(Double kg, boolean perHand) {
            if (kg == null) return text("", "");
            String n = kg == Math.floor(kg) ? String.valueOf(kg.longValue()) : String.valueOf(kg);
            return text(n + " " + KG_HE + (perHand ? " לכל יד" : ""), n + " kg" + (perHand ? "/hand" : ""));
        }

        /**
         * The remaining walk from exercise {@code fromEx} (0-based), set {@code fromSet} (1-based):
         * the cursor set first. {@code setsDone} sets are logged (all before the cursor).
         */
        static JSONObject plan(String locale, long now, int fromEx, int fromSet, int setsDone) {
            JSONArray steps = new JSONArray();
            for (int e = fromEx; e < EXERCISES.length; e++) {
                Object[] ex = EXERCISES[e];
                int count = (Integer) ex[2];
                for (int s = e == fromEx ? fromSet : 1; s <= count; s++) {
                    boolean lastOfExercise = s == count;
                    boolean last = lastOfExercise && e == EXERCISES.length - 1;
                    JSONObject st = new JSONObject();
                    put(st, "setId", "e" + e + "s" + s);
                    put(st, "exerciseIndex", e);
                    put(st, "setIndex", s - 1);
                    put(st, "exerciseId", "ex" + e);
                    put(st, "exercise", text((String) ex[0], (String) ex[1]));
                    put(st, "exerciseNo", e + 1);
                    put(st, "exerciseCount", EXERCISES.length);
                    put(st, "setNo", s);
                    put(st, "setCount", count);
                    put(st, "kind", "normal");
                    put(st, "weightKg", ex[3] != null ? ex[3] : JSONObject.NULL);
                    put(st, "weightLabel", weightLabel((Double) ex[3], (Boolean) ex[4]));
                    put(st, "reps", ex[5] != null ? ex[5] : JSONObject.NULL);
                    put(st, "durationSec", ex[6] != null ? ex[6] : JSONObject.NULL);
                    put(st, "restAfterSec", last ? 0 : lastOfExercise ? REST_BETWEEN : (Integer) ex[7]);
                    steps.put(st);
                }
            }
            return planWith(locale, now, steps, setsDone);
        }

        /** All sets logged: no steps left. */
        static JSONObject donePlan(String locale, long now) {
            return planWith(locale, now, new JSONArray(), setsTotal());
        }

        private static JSONObject planWith(String locale, long now, JSONArray steps, int setsDone) {
            JSONObject p = new JSONObject();
            put(p, "v", 1);
            put(p, "sessionId", "notif-shots-" + now);
            put(p, "title", "he".equals(locale) ? "אימון A" : "Workout A");
            put(p, "startedAt", now - 18L * 60_000L);
            put(p, "units", "kg");
            put(p, "locale", locale);
            put(p, "watchLanguage", locale);
            put(p, "steps", steps);
            put(p, "setsTotal", setsTotal());
            put(p, "exerciseCount", EXERCISES.length);
            put(p, "mediaControl", false);
            put(p, "garmin", false);
            JSONArray sets = new JSONArray();
            int left = setsDone;
            for (Object[] ex : EXERCISES) {
                int total = (Integer) ex[2];
                int done = Math.min(total, left);
                left -= done;
                JSONObject o = new JSONObject();
                put(o, "total", total);
                put(o, "done", done);
                sets.put(o);
            }
            put(p, "exerciseSets", sets);
            return p;
        }

        static JSONObject snapshot(
            String phase,
            long phaseStartedAt,
            Long restEndsAt,
            Integer restSec,
            Integer pendingReps,
            Double pendingWeightKg,
            JSONObject logged,
            int setsDone,
            int exerciseNo,
            long now
        ) {
            JSONObject s = new JSONObject();
            put(s, "rev", rev++);
            put(s, "nativeSeq", 0);
            put(s, "phase", phase);
            put(s, "stepIndex", "done".equals(phase) ? -1 : 0);
            put(s, "phaseStartedAt", phaseStartedAt);
            put(s, "restEndsAt", restEndsAt != null ? restEndsAt : JSONObject.NULL);
            put(s, "restSec", restSec != null ? restSec : JSONObject.NULL);
            put(s, "pendingReps", pendingReps != null ? pendingReps : JSONObject.NULL);
            put(s, "pendingWeightKg", pendingWeightKg != null ? pendingWeightKg : JSONObject.NULL);
            put(s, "logged", logged != null ? logged : JSONObject.NULL);
            put(s, "setsDone", setsDone);
            put(s, "setsTotal", setsTotal());
            put(s, "exerciseNo", exerciseNo);
            put(s, "updatedAt", now);
            return s;
        }

        /** Rest of {@code restSec} starting now, after set {@code loggedSet} of exercise {@code loggedEx}. */
        static JSONObject restSnapshot(long now, int restSec, int loggedEx, int loggedSet, int setsDone) {
            return restSnapshotEnding(now, now + restSec * 1000L, restSec, loggedEx, loggedSet, setsDone);
        }

        static JSONObject restSnapshotEnding(long now, long endsAt, int restSec, int loggedEx, int loggedSet, int setsDone) {
            Object[] ex = EXERCISES[loggedEx];
            JSONObject logged = new JSONObject();
            put(logged, "setId", "e" + loggedEx + "s" + loggedSet);
            put(logged, "exercise", text((String) ex[0], (String) ex[1]));
            put(logged, "setNo", loggedSet);
            put(logged, "setCount", (Integer) ex[2]);
            put(logged, "durationSec", JSONObject.NULL);
            // The cursor is the upcoming set: the next one of this exercise, or the next exercise.
            int cursorEx = loggedSet < (Integer) ex[2] ? loggedEx : loggedEx + 1;
            return snapshot("rest", now, endsAt, restSec, (Integer) ex[5], (Double) ex[3], logged, setsDone, cursorEx + 1, now);
        }

        static JSONObject doneSnapshot(long now) {
            return snapshot("done", now, null, null, null, null, null, setsTotal(), EXERCISES.length, now);
        }

        /**
         * The rest timer as src/features/timer/sync.ts starts it from the classic workout view:
         * title "Rest · {exercise}", body = the next set (nextSetText, bidi-wrapped in Hebrew),
         * the localized button labels and the alert mode "standard".
         */
        static RestTimerNotifications.Patch timerPatch(String locale, long endsAt, int totalSec) {
            boolean he = "he".equals(locale);
            String lri = "⁦";
            String rli = "⁧";
            String pdi = "⁩";
            String nbsp = " ";
            RestTimerNotifications.Patch p = new RestTimerNotifications.Patch();
            p.endsAt = endsAt;
            p.totalSec = totalSec;
            p.title = he ? "מנוחה · " + EXERCISES[0][0] : "Rest · " + EXERCISES[0][1];
            p.body = he
                ? "סט 3 · " + rli + lri + "80" + pdi + nbsp + KG_HE + nbsp + "×" + nbsp + "8" + pdi
                : "Set 3 · 80" + nbsp + "kg" + nbsp + "×" + nbsp + "8";
            p.alertMode = RestTimerNotifications.MODE_STANDARD;
            p.vibrate = true;
            p.stepSec = 15;
            p.accentColor = "#f6d236";
            JSONObject s = new JSONObject();
            if (he) {
                put(s, "minus", lri + "−15" + pdi + " שנ׳");
                put(s, "plus", lri + "+15" + pdi + " שנ׳");
                put(s, "skip", "דילוג");
                put(s, "finishedTitle", "המנוחה הסתיימה");
                put(s, "channelCountdown", "טיימר מנוחה");
                put(s, "channelCountdownDesc", "ספירה לאחור חיה בזמן המנוחה");
                put(s, "channelDone", "סוף המנוחה");
                put(s, "channelDoneDesc", "צליל ורטט בסוף המנוחה, לפי מצב הצלצול");
            } else {
                put(s, "minus", lri + "−15 s" + pdi);
                put(s, "plus", lri + "+15 s" + pdi);
                put(s, "skip", "Skip");
                put(s, "finishedTitle", "Rest over");
                put(s, "channelCountdown", "Rest timer");
                put(s, "channelCountdownDesc", "Live countdown while you rest");
                put(s, "channelDone", "Rest over");
                put(s, "channelDoneDesc", "Sound and vibration when rest ends; follows the ringer mode");
            }
            p.strings = s;
            return p;
        }

        private static void put(JSONObject o, String k, Object v) {
            try {
                o.put(k, v);
            } catch (JSONException e) {
                throw new IllegalStateException(e);
            }
        }
    }
}
