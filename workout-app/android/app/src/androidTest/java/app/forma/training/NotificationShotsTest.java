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
 * <p>v3 (V3-WORKOUT-UX §5.2): states s01–s26, s27–s29 for the stretch auto pace (V3-CONTRACTS §14.4), and s30 for the
 * owner's rest display (requests §9). Each state also checks what it promises (channel,
 * icon, actions, the queue after a press through the real shade, the s21 sizes of the owner
 * directive) and fails when a check fails; nothing is asserted about the pixels. Run by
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
 *   <li>{@code style}: auto | card | live, the plan's notificationStyle for every state</li>
 *   <li>{@code s16}: arm, the first half of s16 (the workflow kills the process, waits for the
 *       real alarm and reads {@code dumpsys notification})</li>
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
    /** Android 16's lifetime for a notification posted without a timeout (NotificationManagerService NOTIFICATION_TTL, 3 days). */
    private static final long PLATFORM_TTL_MS = 3L * 24L * 60L * 60L * 1000L;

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
    /** {@code style}: auto | card | live, the plan's notificationStyle (default: each state's own). */
    private static String styleArg;
    /** {@code s16}: "arm" runs the first half of s16 (the workflow kills the process and checks). */
    private static String s16Phase;
    /** s16: the session stays for the workflow's process kill. */
    private static boolean keepSession;
    private static String activitySid;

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
        String styleIn = args.getString("style");
        styleArg = "card".equals(styleIn) || "live".equals(styleIn) || "auto".equals(styleIn) ? styleIn : null;
        s16Phase = args.getString("s16");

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
        if (keepSession) return;
        try {
            // an acknowledging stop: the test's queue and a native save are cleared for the next state
            WorkoutSession.stop(ctx, Long.MAX_VALUE, null);
        } catch (RuntimeException e) {
            Log.w(TAG, "WorkoutSession.stop", e);
        }
        try {
            if (activitySid != null) LiveActivityNotifications.stop(ctx, activitySid);
            activitySid = null;
        } catch (RuntimeException e) {
            Log.w(TAG, "LiveActivityNotifications.stop", e);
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
    // The states (V3-WORKOUT-UX §5.2). Each posts through the real code path, checks what the
    // state promises (collected in `fails`, written to the info file, asserted at the end) and
    // photographs it.
    // =========================================================================================

    /** WORKING: the plank hold, 10 s in (counting down to 0:45). */
    @Test
    public void s01_hold() throws Exception {
        begin("01-hold");
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, Workout.PLANK, 1), Workout.working(now - 10_000L, Workout.PLANK, 1, now));
        expectIcon(WorkoutNotifications.ID_ONGOING, "ic_stat_hold");
        captureAll(ongoingTitle(), true);
        verdict();
    }

    /** GO · intro: the first set of the workout, with a memo and the weight steps. */
    @Test
    public void s02_first() throws Exception {
        begin("02-first");
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, Workout.BENCH, 1), Workout.ready(now, Workout.BENCH, 1, now));
        expectTitleStarts(WorkoutNotifications.ID_ONGOING, "he".equals(plan) ? "עכשיו: " : "Now: ");
        expectTextContains(WorkoutNotifications.ID_ONGOING, Workout.memo(Workout.BENCH));
        // 3.0.1 (§4.6, §4.7): the workout's first set starts like every other, then ends with ✓
        check(cardShows(string("ws_action_start_set", 1)), "GO · intro offers " + printable(string("ws_action_start_set", 1)));
        check(!cardShows(string("ws_action_log", 1)), "GO · intro offers no ✓ (start first)");
        captureAll(ongoingTitle(), true);
        verdict();
    }

    /** REST after set 2 of 4 (3:00), the GO target set 3. Channel, importance, icon, lock row. */
    @Test
    public void s03_rest() throws Exception {
        begin("03-rest");
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, Workout.BENCH, 3), Workout.rest(now, 180, Workout.BENCH, 2, 8, now));
        expectChannel(WorkoutNotifications.ID_ONGOING, WorkoutNotifications.CH_SESSION, NotificationManager.IMPORTANCE_DEFAULT);
        expectIcon(WorkoutNotifications.ID_ONGOING, "ic_stat_rest");
        expectBigButtons();
        // 3.0.1 (§4.7): the big button starts set 3; no undo on the REST card, even right after the log
        check(cardShows(string("ws_action_start_set", 3)), "REST offers " + printable(string("ws_action_start_set", 3)));
        check(!cardShows(string("ws_action_log", 2)) && !cardShows(string("ws_action_log", 3)), "REST offers no ✓ (start first)");
        check(pillText(ongoingTitle()).equals(string("ws_pill_start", 3)), "the pill starts set 3 (" + printable(pillText(ongoingTitle())) + ")");
        captureAll(ongoingTitle(), true);
        verdict();
    }

    /** REST · next exercise: the bench is done, the reverse fly (with its memo) is next. */
    @Test
    public void s04_restNextExercise() throws Exception {
        begin("04-rest-next-exercise");
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, Workout.FLY, 1), Workout.rest(now, 120, Workout.BENCH, 4, 8, now));
        expectTitleStarts(WorkoutNotifications.ID_ONGOING, "he".equals(plan) ? "הבא: " : "Next: ");
        captureAll(ongoingTitle(), false);
        verdict();
    }

    /** The rest of 03 while music plays (a media session + MediaStyle notification). */
    @Test
    public void s05_restWithMusic() throws Exception {
        begin("05-rest-music");
        startMusic();
        SystemClock.sleep(1000);
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, Workout.BENCH, 3), Workout.rest(now, 180, Workout.BENCH, 2, 8, now));
        captureAll(ongoingTitle(), true);
        verdict();
    }

    /**
     * The rest ends through the real alarm: 7302 heads-up with one action (+30 s) and a 15 s
     * timeout; 7401 turns GO; 16 s later 7302 is gone. Then the same end while locked.
     */
    @Test
    public void s06_restOver() throws Exception {
        begin("06-rest-over");
        long now = System.currentTimeMillis();
        long endsAt = now + 8_000L;
        startSession(Workout.plan(plan, now, Workout.BENCH, 3), Workout.restEnding(now, endsAt, 180, Workout.BENCH, 2, 8, now));
        waitForAlert(WorkoutNotifications.ID_ALERT, endsAt, true);
        StatusBarNotification alert = active(WorkoutNotifications.ID_ALERT);
        check(alert != null, "7302 posted");
        if (alert != null) {
            Notification a = alert.getNotification();
            check(a.getTimeoutAfter() == 15_000L, "7302 timeoutAfter 15 s (" + a.getTimeoutAfter() + ")");
            Notification.WearableExtender w = new Notification.WearableExtender(a);
            check(w.getActions().size() == 1, "7302 has one (wearable) action, got " + w.getActions().size());
            check(a.headsUpContentView != null, "7302 has a custom heads-up view");
        }
        expectIcon(WorkoutNotifications.ID_ONGOING, "ic_stat_go");
        String alertTitle = titleOf(WorkoutNotifications.ID_ALERT);
        step("headsup", () -> captureHeadsUp(alertTitle));
        waitHeadsUpGone();
        captureAll(ongoingTitle(), true);
        long since = System.currentTimeMillis() - endsAt;
        if (since < 17_000L) SystemClock.sleep(17_000L - since);
        check(active(WorkoutNotifications.ID_ALERT) == null, "7302 gone 16 s after the rest end");
        // 3.0.1 (§4.6): GO starts set 3; ✓ only once it is under way. On API 34 the card can stay
        // collapsed after the alert's group (its expanded state is the system's), so the collapsed
        // row's pill counts as the offer too.
        check(cardShows(string("ws_action_start_set", 3)) || cardShows(string("ws_pill_start", 3)), "GO offers " + printable(string("ws_action_start_set", 3)) + " or its pill");
        check(!cardShows(string("ws_action_log", 3)) && !cardShows(string("ws_pill_log", 3)), "GO offers no ✓ (start first)");

        // (b) arrival while locked
        cleanupNotifications();
        unlock();
        device.pressHome();
        now = System.currentTimeMillis();
        endsAt = now + 8_000L;
        startSession(Workout.plan(plan, now, Workout.BENCH, 3), Workout.restEnding(now, endsAt, 180, Workout.BENCH, 2, 8, now));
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
        verdict();
    }

    /**
     * DONE: the foreground-service card, no timeout, not promoted, in CLASSIC's big-button views
     * (owner directive 1): the check, [שמירה] full width and [↶ ביטול סט אחרון] beside it as views,
     * the dismissal still the native save. The last plank hold is logged through the mirror, so a
     * native undo exists. Then the s21 sizes of the expanded card and the collapsed row.
     */
    @Test
    public void s07_done() throws Exception {
        begin("07-done");
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, 3, 3), Workout.working(now - 45_000L, 3, 3, now));
        WorkoutSession.press(ctx, WorkoutMirror.C_LOG, null, "e3s3", null, null, false, WorkoutMirror.SRC_NOTIFICATION, sessionId());
        SystemClock.sleep(1500);
        note(describeActive());
        StatusBarNotification sbn = active(WorkoutNotifications.ID_ONGOING);
        Notification n = sbn != null ? sbn.getNotification() : null;
        check(n != null && (n.flags & Notification.FLAG_FOREGROUND_SERVICE) != 0, "DONE keeps the foreground service");
        // The app sets no timeout on DONE (the card the app builds, below). Android 16 gives every
        // notification posted without one a 3-day lifetime (NotificationManagerService.fixNotification,
        // flag allNotifsNeedTtl): the posted copy then reads 259200000. That is the platform's, not a
        // DONE timeout (run 48377454917 failed the old "== 0" check on API 36 for this reason).
        long ttl = n != null ? n.getTimeoutAfter() : -1L;
        note("DONE timeoutAfter as posted: " + ttl + " ms");
        check(n != null && (ttl == 0L || (Build.VERSION.SDK_INT >= 36 && ttl >= PLATFORM_TTL_MS)), "DONE has no timeout of its own (posted " + ttl + ")");
        Notification built = builtDone();
        check(built != null && built.getTimeoutAfter() == 0L, "the DONE card the app builds has no timeout (" + (built != null ? built.getTimeoutAfter() : -1L) + ")");
        check(n != null && (n.flags & Notification.FLAG_ONGOING_EVENT) != 0, "DONE is ongoing");
        check(n != null && n.deleteIntent != null, "DONE's dismissal is the native save (deleteIntent)");
        check(n != null && n.contentView != null && n.bigContentView != null, "DONE is the big-button card (custom views)");
        check(n != null && (n.actions == null || n.actions.length == 0), "DONE has no small system buttons");
        expectIcon(WorkoutNotifications.ID_ONGOING, "ic_stat_done");
        expectBigButtonLabels(WorkoutNotifications.ID_ONGOING, "ws_action_save", "ws_action_undo_last");
        captureAll(ongoingTitle(), false);
        measure("07-done", Resources.getSystem().getDisplayMetrics().density);
        verdict();
    }

    /** The rest timer on its own: channel v2, the big buttons, no "808" (B8). */
    @Test
    public void s08_timer() throws Exception {
        begin("08-timer");
        RestTimerNotifications.start(ctx, Workout.timerPatch(plan, System.currentTimeMillis() + 90_000L, 90));
        waitForNotification(RestTimerNotifications.ID_COUNTDOWN, 4000);
        note(describeActive());
        expectChannel(RestTimerNotifications.ID_COUNTDOWN, RestTimerNotifications.CH_COUNTDOWN, NotificationManager.IMPORTANCE_DEFAULT);
        expectIcon(RestTimerNotifications.ID_COUNTDOWN, "ic_stat_rest");
        StatusBarNotification sbn = active(RestTimerNotifications.ID_COUNTDOWN);
        String text = sbn != null ? String.valueOf(sbn.getNotification().extras.getCharSequence(Notification.EXTRA_TEXT)) : "";
        check(!text.contains("808"), "no 808 in the text (" + printable(text) + ")");
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c >= '⁦' && c <= '⁩') {
                fail("a bidi isolate in the timer text: " + printable(text));
                break;
            }
        }
        expectBigButtonLabels(RestTimerNotifications.ID_COUNTDOWN, "rt_action_more", "rt_action_less", "rt_action_end");
        captureAll(titleOf(RestTimerNotifications.ID_COUNTDOWN), true);
        verdict();
    }

    /** The rest timer's OVER alert: one action, 15 s, ic_stat_go. */
    @Test
    public void s09_timerOver() throws Exception {
        begin("09-timer-over");
        long endsAt = System.currentTimeMillis() + 8_000L;
        RestTimerNotifications.start(ctx, Workout.timerPatch(plan, endsAt, 90));
        waitForAlert(RestTimerNotifications.ID_FINISHED, endsAt, false);
        StatusBarNotification sbn = active(RestTimerNotifications.ID_FINISHED);
        check(sbn != null, "7302 posted by the timer");
        if (sbn != null) {
            Notification n = sbn.getNotification();
            check(n.getTimeoutAfter() == 15_000L, "timeoutAfter 15 s (" + n.getTimeoutAfter() + ")");
            check(new Notification.WearableExtender(n).getActions().size() == 1, "one action");
        }
        expectIcon(RestTimerNotifications.ID_FINISHED, "ic_stat_go");
        String alertTitle = titleOf(RestTimerNotifications.ID_FINISHED);
        step("headsup", () -> captureHeadsUp(alertTitle));
        waitHeadsUpGone();
        captureAll(alertTitle, false);
        verdict();
    }

    /**
     * GO · late: the rest ended 2 min ago; the hero counts the overtime up from the rest's end
     * ("+02:00", the system chronometer with the format "+%s", requests §16, D63); no second alert.
     */
    @Test
    public void s10_goLate() throws Exception {
        begin("10-go-late");
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, Workout.BENCH, 3), Workout.restEnding(now - 300_000L, now - 120_000L, 180, Workout.BENCH, 2, 8, now));
        SystemClock.sleep(1500);
        check(active(WorkoutNotifications.ID_ALERT) == null, "no 7302 for a rest that ended 2 min ago");
        expectIcon(WorkoutNotifications.ID_ONGOING, "ic_stat_go");
        // 3.0.1: GO starts the set (two taps per set); +30 s stays while late; log fewer is in the set
        check(cardShows(string("ws_action_start_set", 3)), "GO offers " + printable(string("ws_action_start_set", 3)));
        check(cardShows(string("ws_action_more")), "GO · late keeps " + printable(string("ws_action_more")));
        check(!cardShows(string("ws_action_log", 3)), "GO offers no ✓ before the set starts");
        check(cardShowsPrefix("+0"), "the hero counts the overtime with a \"+\"");
        captureAll(ongoingTitle(), true);
        verdict();
    }

    /**
     * 3.2.0 (requests §9, D57, D63): REST with the owner's rest display (rd 3): the count goes up
     * from the rest's start and the expanded card shows the length under it, "/ 03:00".
     */
    @Test
    public void s30_restCountUpTotal() throws Exception {
        begin("30-rest-count-up-total");
        long now = System.currentTimeMillis();
        JSONObject p = Workout.plan(plan, now, Workout.BENCH, 3);
        Workout.put(p, "restDisplay", WorkoutCopy.RD_UP | WorkoutCopy.RD_TOTAL);
        startSession(p, Workout.rest(now - 40_000L, 180, Workout.BENCH, 2, 8, now));
        expectIcon(WorkoutNotifications.ID_ONGOING, "ic_stat_rest");
        check(cardShows("/ 03:00"), "the expanded card shows the length \"/ 03:00\"");
        check(cardShowsPrefix("00:4"), "the count goes up from the rest's start (about 00:40)");
        captureAll(ongoingTitle(), true);
        verdict();
    }

    /** REST after a record: "שיא חדש" first. */
    @Test
    public void s11_pr() throws Exception {
        begin("11-pr");
        long now = System.currentTimeMillis();
        JSONObject snap = Workout.rest(now, 180, Workout.BENCH, 2, 8, now);
        Workout.put(snap.optJSONObject("logged"), "pr", true);
        Workout.put(snap.optJSONObject("logged"), "moment", "pr");
        startSession(Workout.plan(plan, now, Workout.BENCH, 3), snap);
        expectTextContains(WorkoutNotifications.ID_ONGOING, "he".equals(plan) ? "שיא חדש" : "New record");
        captureAll(ongoingTitle(), false);
        verdict();
    }

    /** REST: press "סט 2: רק 7" in the shade; the logged set gets 7 reps and the action reads "רק 6". */
    @Test
    public void s12_repsFromShadeRest() throws Exception {
        begin("12-reps-from-shade");
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, Workout.BENCH, 3), Workout.rest(now, 180, Workout.BENCH, 2, 8, now));
        String label = string("ws_action_reps", 2, 7);
        boolean pressed = pressInShade(ongoingTitle(), label);
        check(pressed, "pressed " + printable(label));
        SystemClock.sleep(1200);
        check(hasCommand(WorkoutMirror.C_REPS, "e0s2", 7.0), "a reps command for set 2 with 7");
        check(!hasCommand(WorkoutMirror.C_REPS, "e0s3", null), "set 3 untouched");
        check(cardShows(string("ws_action_reps", 2, 6)), "the action now reads " + printable(string("ws_action_reps", 2, 6)));
        captureAll(ongoingTitle(), false);
        verdict();
    }

    /**
     * The pill on a secure keyguard (PIN 1111): the press must work without an unlock; a tap on the
     * card's content must raise the bouncer. 3.0.1 (§4.7): the REST pill is "▶ סט 3": the first press
     * starts set 3, and 3.5 s later (past SET_GUARD_MS) the same pill, now "✓ סט 3", logs it once.
     * The rest began 20 s ago, so START_GUARD_MS is long over.
     */
    @Test
    public void s13_logFromLock() throws Exception {
        begin("13-log-from-lock");
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, Workout.BENCH, 3), Workout.rest(now - 20_000L, 180, Workout.BENCH, 2, 8, now));
        String pillBefore = string("ws_pill_start", 3);
        sh("locksettings set-pin 1111");
        try {
            device.sleep();
            SystemClock.sleep(1500);
            device.wakeUp();
            SystemClock.sleep(2000);
            check(km.isDeviceLocked(), "the device is locked (PIN) before the press");
            UiObject2 pill = device.wait(androidx.test.uiautomator.Until.findObject(By.res(ctx.getPackageName(), "ws_pill_box")), 4000);
            check(pill != null, "the pill is on the lock screen");
            step("lock-pin", () -> {
                Bitmap b = shot();
                if (b != null) saveLock(b, "lock-pin", ongoingTitle());
            });
            if (pill != null) {
                UiObject2 label = pill.findObject(By.res(ctx.getPackageName(), "ws_pill"));
                String shown = label != null ? label.getText() : null;
                check(pillBefore.equals(shown), "the pill offers " + printable(pillBefore) + " (" + printable(shown) + ")");
                int before = setsLogged();
                pill.click();
                long startedAt = System.currentTimeMillis();
                SystemClock.sleep(1500);
                check(hasCommand(WorkoutMirror.C_START, "e0s3", null), "the pill started set 3 on the keyguard");
                startedAt = Math.max(startedAt, commandAt(WorkoutMirror.C_START, "e0s3"));
                check(setsLogged() == before && WorkoutMirror.WORKING.equals(phaseNow()), "set 3 is under way, nothing logged (" + phaseNow() + ")");
                UiObject2 again = device.wait(androidx.test.uiautomator.Until.findObject(By.res(ctx.getPackageName(), "ws_pill_box")), 4000);
                UiObject2 doneLabel = again != null ? again.findObject(By.res(ctx.getPackageName(), "ws_pill")) : null;
                String doneShown = doneLabel != null ? doneLabel.getText() : null;
                check(string("ws_pill_log", 3).equals(doneShown), "the pill now ends set 3 (" + printable(doneShown) + ")");
                long wait = startedAt + 3_500L - System.currentTimeMillis();
                if (wait > 0) SystemClock.sleep(wait);
                if (again != null) again.click();
                SystemClock.sleep(1500);
                check(hasCommand(WorkoutMirror.C_LOG, "e0s3", null), "the pill logged set 3 on the keyguard");
                check(setsLogged() == before + 1, "set 3 is logged once (" + before + " → " + setsLogged() + ")");
                check(km.isDeviceLocked(), "still locked after the pill");
                UiObject2 title = device.findObject(By.res(ctx.getPackageName(), "ws_title"));
                if (title != null) {
                    title.click();
                    SystemClock.sleep(1500);
                    boolean bouncer = device.hasObject(By.res(SYSUI, "pinEntry")) || device.hasObject(By.res(SYSUI, "keyguard_pin_view")) || device.hasObject(By.res(SYSUI, "bouncer_root"));
                    check(bouncer, "a content tap raises the bouncer");
                    step("bouncer", () -> {
                        Bitmap b = shot();
                        if (b != null) save(Bitmap.createScaledBitmap(b, b.getWidth() / 2, b.getHeight() / 2, true), "bouncer-half");
                    });
                }
            }
        } finally {
            sh("locksettings clear --old 1111");
            device.pressBack();
            unlock();
        }
        verdict();
    }

    /** 36.1+: the promotion switch off in the system settings → CLASSIC within one re-post. */
    @Test
    public void s14_liveOff() throws Exception {
        begin("14-live-off");
        assumeTrue("LIVE needs canPostPromotedNotifications (36.1+)", WorkoutNotifications.canPostPromoted(ctx));
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, Workout.BENCH, 3, "live"), Workout.rest(now, 180, Workout.BENCH, 2, 8, now));
        note("before: liveCard=" + WorkoutSession.liveCard(ctx));
        String action = staticString(android.provider.Settings.class, "ACTION_APP_NOTIFICATION_PROMOTION_SETTINGS");
        if (action == null) action = android.provider.Settings.ACTION_APP_NOTIFICATION_SETTINGS;
        ctx.startActivity(new Intent(action).putExtra(android.provider.Settings.EXTRA_APP_PACKAGE, ctx.getPackageName()).addFlags(Intent.FLAG_ACTIVITY_NEW_TASK));
        SystemClock.sleep(2500);
        UiObject2 sw = device.findObject(By.checkable(true).checked(true));
        check(sw != null, "the promotion switch is on the settings page");
        if (sw != null) sw.click();
        SystemClock.sleep(1000);
        device.pressBack();
        device.pressHome();
        String card = WorkoutSession.refreshCard(ctx);
        check(WorkoutSession.CARD_CLASSIC.equals(card), "liveCard = classic after the switch (" + card + ")");
        captureAll(ongoingTitle(), false);
        verdict();
    }

    /** notificationStyle 'card': CLASSIC, also where LIVE could be promoted. */
    @Test
    public void s15_cardForced() throws Exception {
        begin("15-card-forced");
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, Workout.BENCH, 3, "card"), Workout.rest(now, 180, Workout.BENCH, 2, 8, now));
        check(WorkoutSession.CARD_CLASSIC.equals(WorkoutSession.liveCard(ctx)), "liveCard classic");
        StatusBarNotification sbn = active(WorkoutNotifications.ID_ONGOING);
        check(sbn != null && sbn.getNotification().bigContentView != null, "a custom (big-button) card");
        captureAll(ongoingTitle(), false);
        verdict();
    }

    /**
     * Recovery after a real process death (§4.12): phase "arm" posts a 20 s rest; the workflow
     * kills the process (kill -9 as root) and reads `dumpsys notification` after the real alarm.
     * The check cannot run here: this test runs in the app's own process.
     */
    @Test
    public void s16_recovered() throws Exception {
        begin("16-recovered");
        assumeTrue("s16 runs only as the workflow's arm phase (-e s16 arm)", "arm".equals(s16Phase));
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, Workout.BENCH, 3), Workout.rest(now, 20, Workout.BENCH, 2, 8, now));
        check(WorkoutSessionService.isRunning(), "foreground service before the kill");
        keepSession = true; // the workflow kills the process; tearDown must not stop the session
        SystemClock.sleep(2000); // SharedPreferences.apply() reaches the disk before the process dies
        verdict();
    }

    /** A live activity (run) and the same paused: 7404, channel, chronometer or frozen time, two buttons. */
    @Test
    public void s17_activity() throws Exception {
        begin("17-activity");
        startActivityCard(false);
        captureAll(titleOf(LiveActivityNotifications.ID_CARD), true);
        verdict();
    }

    @Test
    public void s18_activityPaused() throws Exception {
        begin("18-activity-paused");
        startActivityCard(true);
        captureAll(titleOf(LiveActivityNotifications.ID_CARD), true);
        verdict();
    }

    /**
     * GO on set 3 (set 2 logged with 8): "▶ התחלת סט 3", then in the set "✓ רק 7 חזרות" (3.0.1: log
     * fewer moved into the set, §4.6); set 3 is logged with 7, set 2 keeps 8.
     */
    @Test
    public void s19_goFewer() throws Exception {
        begin("19-go-fewer");
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, Workout.BENCH, 3), Workout.restEnding(now - 200_000L, now - 20_000L, 180, Workout.BENCH, 2, 8, now));
        String label = new WorkoutNotifications.AndroidStrings(ctx, plan).plural("ws_action_log_fewer", 7, 7);
        check(!cardShows(label), "GO offers no " + printable(label) + " before the set starts");
        String start = string("ws_action_start_set", 3);
        check(pressInShade(ongoingTitle(), start), "pressed " + printable(start));
        long startedAt = System.currentTimeMillis();
        SystemClock.sleep(1200);
        check(hasCommand(WorkoutMirror.C_START, "e0s3", null), "set 3 started");
        startedAt = Math.max(startedAt, commandAt(WorkoutMirror.C_START, "e0s3"));
        long wait = startedAt + 3_500L - System.currentTimeMillis();
        if (wait > 0) SystemClock.sleep(wait);
        check(pressInShade(ongoingTitle(), label), "pressed " + printable(label));
        SystemClock.sleep(1200);
        check(hasCommand(WorkoutMirror.C_LOG, "e0s3", 7.0), "set 3 logged with 7");
        check(!hasCommand(WorkoutMirror.C_REPS, "e0s2", null), "set 2 unchanged");
        check("e0s3".equals(loggedSetId()), "set 3 is the logged set (" + loggedSetId() + ")");
        captureAll(ongoingTitle(), false);
        verdict();
    }

    /**
     * 3.0.1 (§2.6, §4.7): the pill's two-tap cycle and its bounce guards, counted on the derived state
     * (the queue replayed on the snapshot, as JS and a restart do), not on queue entries: every press
     * is queued, a dropped one too (WorkoutMirror.press, "JS decides").
     * (a) GO on set 3: "▶ סט 3" starts it; more than 3 s later "✓ סט 3" logs exactly one set.
     * (b) REST before set 4, 2.5 s after that log: a double tap 300 ms apart starts set 4 and logs
     *     nothing (the second tap lands on "✓ סט 4" inside SET_GUARD_MS).
     * (c) In set 4, 3.5 s after its start: a double tap 300 ms apart logs set 4 once and starts
     *     nothing (the second tap lands on the next "▶" inside START_GUARD_MS).
     * No undo is offered on the pill at any point.
     */
    @Test
    public void s20_startDonePill() throws Exception {
        begin("20-start-done-pill");
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, Workout.BENCH, 3), Workout.restEnding(now - 200_000L, now - 20_000L, 180, Workout.BENCH, 2, 8, now));
        int base = setsLogged();
        // (a)
        String offered = pillText(ongoingTitle());
        check(offered.equals(string("ws_pill_start", 3)), "GO: the pill starts set 3 (" + printable(offered) + ")");
        check(pressPill(ongoingTitle()), "pill pressed (start set 3)");
        long startedAt = System.currentTimeMillis();
        SystemClock.sleep(1200);
        check(hasCommand(WorkoutMirror.C_START, "e0s3", null), "start of set 3 queued");
        startedAt = Math.max(startedAt, commandAt(WorkoutMirror.C_START, "e0s3"));
        check(setsLogged() == base && WorkoutMirror.WORKING.equals(phaseNow()), "set 3 under way, nothing logged (" + setsLogged() + ", " + phaseNow() + ")");
        offered = pillText(ongoingTitle());
        check(offered.equals(string("ws_pill_log", 3)), "in set 3: the pill ends it (" + printable(offered) + ")");
        long wait = startedAt + 3_500L - System.currentTimeMillis();
        if (wait > 0) SystemClock.sleep(wait);
        check(pressPill(ongoingTitle()), "pill pressed (set 3 done)");
        long loggedAt = System.currentTimeMillis();
        SystemClock.sleep(1200);
        check(setsLogged() == base + 1, "start then done logs exactly one set (" + base + " → " + setsLogged() + ")");
        loggedAt = Math.max(loggedAt, commandAt(WorkoutMirror.C_LOG, "e0s3"));
        check("e0s3".equals(loggedSetId()) && "e0s4".equals(cursorSetId()) && WorkoutMirror.REST.equals(phaseNow()), "set 3 logged, the rest before set 4 runs (" + loggedSetId() + ", " + cursorSetId() + ", " + phaseNow() + ")");
        offered = pillText(ongoingTitle());
        check(offered.equals(string("ws_pill_start", 4)), "REST: the pill starts set 4, no undo (" + printable(offered) + ")");
        captureAll(ongoingTitle(), false);
        // (b)
        wait = loggedAt + 2_500L - System.currentTimeMillis();
        if (wait > 0) SystemClock.sleep(wait);
        check(doubleTapPill(ongoingTitle(), 300L), "the pill double-tapped 300 ms apart (REST)");
        long tappedAt = System.currentTimeMillis();
        SystemClock.sleep(1500);
        note("double tap in REST: queue " + countCommands(WorkoutMirror.C_START) + " START, " + countCommands(WorkoutMirror.C_LOG) + " LOG (every press is queued)");
        check(setsLogged() == base + 1, "a double tap 300 ms apart logs nothing (" + setsLogged() + ")");
        check("e0s4".equals(cursorSetId()) && WorkoutMirror.WORKING.equals(phaseNow()), "the first tap started set 4 (" + cursorSetId() + ", " + phaseNow() + ")");
        tappedAt = Math.max(tappedAt, commandAt(WorkoutMirror.C_START, "e0s4"));
        // (c)
        wait = tappedAt + 3_500L - System.currentTimeMillis();
        if (wait > 0) SystemClock.sleep(wait);
        check(doubleTapPill(ongoingTitle(), 300L), "the pill double-tapped 300 ms apart (in set 4)");
        SystemClock.sleep(1500);
        check(setsLogged() == base + 2, "the double tap logs set 4 once (" + setsLogged() + ")");
        check("e0s4".equals(loggedSetId()) && !WorkoutMirror.WORKING.equals(phaseNow()), "and starts nothing after it (" + loggedSetId() + ", " + phaseNow() + ")");
        check(countCommands(WorkoutMirror.C_UNDO) == 0, "no undo was ever pressed");
        verdict();
    }

    /**
     * Widths and sizes (owner directive, §4.4): REST, GO and GO · intro with the longest name, and DONE, at
     * wm density 480 / 450 / default and font_scale 1.0 / 1.3 / 2.0. Expanded: the primary button
     * ≥ 64 dp tall and as wide as the content, secondary ≥ 56 dp, the view ≤ 252 dp. Collapsed: the
     * title ≥ 84 dp wide, the pill ≥ 48 dp tall and ≥ 96 dp wide.
     */
    @Test
    public void s21_widths() throws Exception {
        begin("21-widths");
        String[] densities = { "480", "450", "reset" };
        String[] scales = { "1.0", "1.3", "2.0" };
        try {
            for (String d : densities) {
                sh("wm density " + d);
                for (String fs : scales) {
                    sh("settings put system font_scale " + fs);
                    SystemClock.sleep(1500);
                    float dens = Resources.getSystem().getDisplayMetrics().density;
                    int widthDp = Math.round(device.getDisplayWidth() / dens);
                    for (String which : new String[] { "rest", "go", "intro", "done" }) {
                        String label = widthDp + "dp-fs" + fs + "-" + which;
                        cleanupNotifications();
                        long now = System.currentTimeMillis();
                        if ("rest".equals(which)) startSession(Workout.plan(plan, now, Workout.LONGEST, 2), Workout.rest(now, 75, Workout.LONGEST, 1, 15, now));
                        else if ("go".equals(which)) startSession(Workout.plan(plan, now, Workout.LONGEST, 2), Workout.restEnding(now - 200_000L, now - 20_000L, 75, Workout.LONGEST, 1, 15, now));
                        else if ("done".equals(which)) startSession(Workout.donePlan(plan, now), Workout.done(now));
                        else startSession(Workout.plan(plan, now, Workout.LONGEST, 1), Workout.ready(now, Workout.LONGEST, 1, now));
                        measure(label, dens);
                    }
                }
            }
        } finally {
            sh("settings put system font_scale 1.0");
            sh("wm density reset");
            SystemClock.sleep(1500);
        }
        verdict();
    }

    /**
     * A stale surface: the REST card for set 3; the watch logs set 3; the old card's ✓ fires:
     * nothing more is logged. Both presses are queued (every press is, "JS decides"); the stale one
     * is dropped by its set id when the queue is applied, natively and by JS (machine.ts LOG row 2).
     * Run 48377454917 counted queue entries ("one log only (2)") while the card already showed set 4
     * next: one set logged, as this now counts on the derived state.
     */
    @Test
    public void s22_staleLog() throws Exception {
        begin("22-stale-log");
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, Workout.BENCH, 3), Workout.rest(now - 20_000L, 180, Workout.BENCH, 2, 8, now));
        String sid = sessionId();
        int base = setsLogged();
        PendingIntent oldPill = WorkoutNotifications.command(ctx, new WorkoutCopy.Action(WorkoutCopy.K_LOG, "", WorkoutCopy.REQ_PILL, WorkoutMirror.C_LOG, "e0s3", null, null, null, false), sid);
        // 3.0.1: the REST card's own pill, "▶ סט 3", as a card shown before the watch's log would send it
        PendingIntent oldStart = WorkoutNotifications.command(ctx, new WorkoutCopy.Action(WorkoutCopy.K_START, "", WorkoutCopy.REQ_PILL, WorkoutMirror.C_START, "e0s3", null, null, null, false), sid);
        WorkoutSession.press(ctx, WorkoutMirror.C_LOG, null, "e0s3", null, null, false, WorkoutMirror.SRC_WATCH, sid);
        check(setsLogged() == base + 1, "the watch logged set 3");
        SystemClock.sleep(2500); // past the 2 s double-tap guard: the set id alone must stop it
        oldPill.send();
        SystemClock.sleep(1500);
        note("queue: " + countCommands(WorkoutMirror.C_LOG) + " LOG (the stale press is queued too; JS drops it by its set id)");
        check(hasCommand(WorkoutMirror.C_LOG, "e0s3", null), "the watch's LOG is queued");
        check(setsLogged() == base + 1, "one log only (" + base + " → " + setsLogged() + ")");
        check("e0s3".equals(loggedSetId()) && "e0s4".equals(cursorSetId()), "set 3 logged, set 4 next (" + loggedSetId() + ", " + cursorSetId() + ")");
        oldStart.send();
        SystemClock.sleep(1500);
        check(WorkoutMirror.REST.equals(phaseNow()) && "e0s4".equals(cursorSetId()) && setsLogged() == base + 1, "the stale start of set 3 starts nothing (" + phaseNow() + ", " + cursorSetId() + ")");
        captureAll(ongoingTitle(), false);
        verdict();
    }

    /** DONE → [שמירה]: no FGS after the grace, the SAVED card is not ongoing, plan, snapshot and queue kept. */
    @Test
    public void s23_doneSave() throws Exception {
        begin("23-done-save");
        long now = System.currentTimeMillis();
        startSession(Workout.donePlan(plan, now), Workout.done(now));
        String save = string("ws_action_save");
        boolean pressed = pressInShade(ongoingTitle(), save);
        if (!pressed) {
            note("the save button was not found in the shade: sending its PendingIntent");
            WorkoutNotifications.command(ctx, new WorkoutCopy.Action(WorkoutCopy.K_SAVE, "", WorkoutCopy.REQ_DONE_SAVE, WorkoutCopy.C_SAVE, "save", null, null, null, false), sessionId()).send();
        }
        boolean stopped = waitFor(() -> !WorkoutSessionService.isRunning(), 8000);
        check(stopped, "no foreground service after the save");
        StatusBarNotification sbn = active(WorkoutNotifications.ID_ONGOING);
        check(sbn != null && (sbn.getNotification().flags & Notification.FLAG_ONGOING_EVENT) == 0, "the SAVED card is not ongoing");
        check(sbn != null && (sbn.getNotification().flags & Notification.FLAG_FOREGROUND_SERVICE) == 0, "the SAVED card is not FGS");
        JSONObject r = WorkoutSession.restore(ctx);
        check(r.optBoolean("pendingSave"), "pendingSave");
        check(r.optJSONObject("plan") != null && r.optJSONObject("snapshot") != null && r.optJSONArray("commands") != null, "plan, snapshot and queue kept");
        note("restore(): " + printable(r.toString()));
        captureAll(ongoingTitle(), false);
        verdict();
    }

    /** GO · intro on the reverse fly (15 kg): press "17.5 ק״ג"; the title shows 17.5, the steps 15 and 20. */
    @Test
    public void s24_goIntroWeight() throws Exception {
        begin("24-go-intro-weight");
        long now = System.currentTimeMillis();
        startSession(Workout.plan(plan, now, Workout.FLY, 1), Workout.ready(now, Workout.FLY, 1, now));
        String up = string("ws_action_weight", "17.5");
        check(pressInShade(ongoingTitle(), up), "pressed " + printable(up));
        SystemClock.sleep(1200);
        check(hasCommand(WorkoutMirror.C_NEXT, "e1s1", null), "a next command for the fly's set 1");
        check(cardShows(string("ws_action_weight", "15")) && cardShows(string("ws_action_weight", "20")), "the steps now read 15 and 20");
        captureAll(ongoingTitle(), false);
        verdict();
    }

    /** debugForceLive: the LIVE build on 36.0; the info logs canPost, promotable and promoted. */
    @Test
    public void s25_forceLive() throws Exception {
        begin("25-force-live");
        assumeTrue("ProgressStyle needs API 36", Build.VERSION.SDK_INT >= 36);
        long now = System.currentTimeMillis();
        JSONObject p = Workout.plan(plan, now, Workout.BENCH, 3, "live");
        Workout.put(p, "debugForceLive", true);
        startSession(p, Workout.rest(now, 180, Workout.BENCH, 2, 8, now));
        SystemClock.sleep(1500);
        StatusBarNotification sbn = active(WorkoutNotifications.ID_ONGOING);
        note("canPostPromoted=" + WorkoutNotifications.canPostPromoted(ctx) + " promotable=" + (sbn != null ? reflect(sbn.getNotification(), "hasPromotableCharacteristics") : "n/a")
            + " promoted=" + WorkoutNotifications.promoted(ctx, WorkoutNotifications.ID_ONGOING) + " liveCard=" + WorkoutSession.liveCard(ctx));
        captureAll(ongoingTitle(), false);
        verdict();
    }

    /** garminRecord on, no hello: "השעון לא מקליט" (needs a known Garmin device; none on the emulator). */
    @Test
    public void s26_noRecording() throws Exception {
        begin("26-no-recording");
        long now = System.currentTimeMillis();
        JSONObject p = Workout.plan(plan, now, Workout.BENCH, 3);
        Workout.put(p, "garmin", true);
        Workout.put(p, "garminRecord", true);
        startSession(p, Workout.rest(now, 180, Workout.BENCH, 2, 8, now));
        note("watch known: " + GarminLink.anyWatchKnown() + " (the hint needs a known Garmin device, so the emulator shows none)");
        captureAll(ongoingTitle(), false);
        verdict();
    }

    /** Stretch auto pace (V3-CONTRACTS §14.4): the hip-flexor hold, right side, 10 s in; [Pause] big, [Skip] below. */
    @Test
    public void s27_stretchHold() throws Exception {
        begin("27-stretch-hold");
        long now = System.currentTimeMillis();
        startSession(Stretch.plan(plan, now, 0), Stretch.working(now - 10_000L, 0, null, now));
        expectIcon(WorkoutNotifications.ID_ONGOING, "ic_stat_hold");
        expectBigButtons();
        expectTitleStarts(WorkoutNotifications.ID_ONGOING, "he".equals(plan) ? Stretch.HE[0] : Stretch.EN[0]);
        check(cardShows(string("ws_action_pause")), "the card shows " + printable(string("ws_action_pause")));
        captureAll(ongoingTitle(), true);
        verdict();
    }

    /** The quiet countdown between the sides (10 s, 4 s in): "Switch sides · Left", no +30 s, no alert. */
    @Test
    public void s28_stretchSwitch() throws Exception {
        begin("28-stretch-switch");
        long now = System.currentTimeMillis();
        startSession(Stretch.plan(plan, now, 1), Stretch.rest(now - 4_000L, 10, now));
        expectIcon(WorkoutNotifications.ID_ONGOING, "ic_stat_rest");
        expectBigButtons();
        expectTitleStarts(WorkoutNotifications.ID_ONGOING, string("ws_auto_switch", string("ws_side_left")));
        check(!cardShows(string("ws_action_more")), "no +30 s in an auto-paced countdown");
        captureAll(ongoingTitle(), false);
        verdict();
    }

    /** The hold of 27, paused at 12 s: the frozen 0:18, [Resume] big, "Paused · …" on the text line. */
    @Test
    public void s29_stretchPaused() throws Exception {
        begin("29-stretch-paused");
        long now = System.currentTimeMillis();
        startSession(Stretch.plan(plan, now, 0), Stretch.working(now - 20_000L, 0, now - 8_000L, now));
        expectIcon(WorkoutNotifications.ID_ONGOING, "ic_stat_pause");
        check(cardShows(string("ws_action_resume")), "the card shows " + printable(string("ws_action_resume")));
        captureAll(ongoingTitle(), false);
        verdict();
    }

    // =========================================================================================
    // Checks
    // =========================================================================================

    private final List<String> fails = new ArrayList<>();

    private void check(boolean ok, String what) {
        note((ok ? "CHECK ok: " : "CHECK FAIL: ") + what);
        if (!ok) fails.add(what);
    }

    private void fail(String what) {
        check(false, what);
    }

    /** Fails the state when a check failed (the shots are saved either way). */
    private void verdict() {
        assertTrue(state + ": " + fails, fails.isEmpty());
    }

    private void expectIcon(int id, String drawable) {
        StatusBarNotification sbn = active(id);
        int want = ctx.getResources().getIdentifier(drawable, "drawable", ctx.getPackageName());
        Icon icon = sbn != null ? sbn.getNotification().getSmallIcon() : null;
        boolean ok = Build.VERSION.SDK_INT < 28 || (icon != null && icon.getType() == Icon.TYPE_RESOURCE && icon.getResId() == want);
        check(ok, id + " small icon " + drawable);
    }

    private void expectChannel(int id, String channel, int importance) {
        StatusBarNotification sbn = active(id);
        String ch = sbn != null ? sbn.getNotification().getChannelId() : null;
        NotificationChannel c = ch != null ? nm.getNotificationChannel(ch) : null;
        check(channel.equals(ch), id + " on channel " + channel + " (" + ch + ")");
        check(c != null && c.getImportance() == importance, id + " importance " + importance + " (" + (c != null ? c.getImportance() : -1) + ")");
    }

    private void expectTitleStarts(int id, String prefix) {
        String t = titleOf(id);
        check(t.startsWith(prefix), id + " title starts with " + printable(prefix) + " (" + printable(t) + ")");
    }

    private void expectTextContains(int id, String part) {
        StatusBarNotification sbn = active(id);
        String t = sbn != null ? String.valueOf(sbn.getNotification().extras.getCharSequence(Notification.EXTRA_TEXT)) : "";
        String flat = WorkoutBidi.strip(t).replace(' ', ' ');
        check(flat.contains(part.replace(' ', ' ')), id + " text contains " + printable(part) + " (" + printable(t) + ")");
    }

    /** CLASSIC: the custom views are there and the card carries no system action row. */
    private void expectBigButtons() {
        StatusBarNotification sbn = active(WorkoutNotifications.ID_ONGOING);
        if (sbn == null) {
            fail("7401 not posted");
            return;
        }
        Notification n = sbn.getNotification();
        if (n.bigContentView == null) {
            note("not CLASSIC (no custom view): " + WorkoutSession.liveCard(ctx));
            return;
        }
        check(n.actions == null || n.actions.length == 0, "CLASSIC: no system actions (the big buttons are in the card)");
    }

    private void expectBigButtonLabels(int id, String... keys) {
        StatusBarNotification sbn = active(id);
        if (sbn == null || sbn.getNotification().bigContentView == null) return; // LIVE: system actions
        if (!device.openNotification()) sh("cmd statusbar expand-notifications");
        SystemClock.sleep(900);
        for (String k : keys) check(device.hasObject(By.text(string(k))), "button " + printable(string(k)));
        closeShade();
    }

    private void measure(String label, float dens) throws Exception {
        String pkg = ctx.getPackageName();
        if (!device.openNotification()) sh("cmd statusbar expand-notifications");
        UiObject2 row = findRow(marker(ongoingTitle()), 5000);
        SystemClock.sleep(800);
        UiObject2 btn1 = device.findObject(By.res(pkg, "ws_btn1"));
        if (btn1 == null && row != null) {
            toggle(row);
            SystemClock.sleep(900);
            btn1 = device.findObject(By.res(pkg, "ws_btn1"));
        }
        UiObject2 root = btn1 != null ? device.findObject(By.res(pkg, "ws_root").hasDescendant(By.res(pkg, "ws_btn1"))) : null;
        if (btn1 == null || root == null) {
            fail(label + ": the expanded card's buttons were not found");
        } else {
            Rect b1 = bounds(btn1);
            Rect rr = bounds(root);
            float h1 = b1.height() / dens;
            float w1 = b1.width() / dens;
            float content = rr.width() / dens - 32f;
            float hr = rr.height() / dens;
            note(label + ": primary " + w1 + "x" + h1 + " dp, content " + content + " dp, expanded " + hr + " dp");
            check(h1 >= 63.5f, label + ": primary ≥ 64 dp tall (" + h1 + ")");
            check(w1 >= content - 2f, label + ": primary spans the content (" + w1 + " of " + content + ")");
            check(hr <= 252.5f, label + ": expanded ≤ 252 dp (" + hr + ")");
            for (String id : new String[] { "ws_btn2", "ws_btn3" }) {
                UiObject2 b = device.findObject(By.res(pkg, id));
                if (b == null) continue;
                float h = bounds(b).height() / dens;
                check(h >= 55.5f, label + ": " + id + " ≥ 56 dp tall (" + h + ")");
            }
            Bitmap s = shot();
            if (s != null) save(crop(s, 0, Math.max(0, rr.top - dp(48)), s.getWidth(), rr.height() + dp(64)), "expanded-" + label);
        }
        // the collapsed row
        if (row != null) toggle(row);
        SystemClock.sleep(900);
        UiObject2 title = device.findObject(By.res(pkg, "ws_title"));
        UiObject2 pill = device.findObject(By.res(pkg, "ws_pill_box"));
        if (title != null && pill != null && device.findObject(By.res(pkg, "ws_btn1")) == null) {
            float tw = bounds(title).width() / dens;
            Rect pb = bounds(pill);
            check(tw >= 83.5f, label + ": collapsed title ≥ 84 dp wide (" + tw + ")");
            check(pb.height() / dens >= 47.5f, label + ": pill ≥ 48 dp tall (" + pb.height() / dens + ")");
            check(pb.width() / dens >= 95.5f, label + ": pill ≥ 96 dp wide (" + pb.width() / dens + ")");
            Bitmap s = shot();
            UiObject2 croot = device.findObject(By.res(pkg, "ws_root"));
            Rect cr = croot != null ? bounds(croot) : pb;
            if (s != null) save(crop(s, 0, Math.max(0, cr.top - dp(48)), s.getWidth(), cr.height() + dp(64)), "collapsed-" + label);
        } else {
            note(label + ": the collapsed row could not be shown (no toggle)");
        }
        closeShade();
    }

    // =========================================================================================
    // Presses through the real shade
    // =========================================================================================

    /** Opens the shade, expands the row if needed and clicks the view showing {@code label}. */
    private boolean pressInShade(String title, String label) {
        if (!device.openNotification()) sh("cmd statusbar expand-notifications");
        UiObject2 row = findRow(marker(title), 5000);
        SystemClock.sleep(800);
        UiObject2 b = device.findObject(By.text(label));
        if (b == null && row != null) {
            toggle(row);
            SystemClock.sleep(900);
            b = device.findObject(By.text(label));
        }
        if (b == null) {
            note("not found in the shade: " + printable(label));
            closeShade();
            return false;
        }
        UiObject2 target = b;
        UiObject2 parent = b.getParent();
        if (parent != null && parent.isClickable()) target = parent;
        target.click();
        SystemClock.sleep(600);
        closeShade();
        return true;
    }

    private UiObject2 findPill(String title) {
        if (!device.openNotification()) sh("cmd statusbar expand-notifications");
        findRow(marker(title), 4000);
        SystemClock.sleep(500);
        return device.findObject(By.res(ctx.getPackageName(), "ws_pill_box"));
    }

    private boolean pressPill(String title) {
        UiObject2 pill = findPill(title);
        if (pill == null) {
            // the row opened expanded: collapse it to reach the pill
            UiObject2 row = findRow(marker(title), 1000);
            if (row != null) toggle(row);
            SystemClock.sleep(800);
            pill = device.findObject(By.res(ctx.getPackageName(), "ws_pill_box"));
        }
        if (pill == null) {
            closeShade();
            return false;
        }
        pill.click();
        SystemClock.sleep(600);
        closeShade();
        return true;
    }

    /**
     * Two taps on the pill {@code gapMs} apart at the same point, as a thumb does: the first press
     * re-posts the card, so the second may land on the re-posted pill (3.0.1: the other half of the
     * start / done cycle) or still on the old one. Collapses the row first when the shade opened it expanded.
     */
    private boolean doubleTapPill(String title, long gapMs) {
        UiObject2 pill = findPill(title);
        if (pill == null) {
            UiObject2 row = findRow(marker(title), 1000);
            if (row != null) toggle(row);
            SystemClock.sleep(800);
            pill = device.findObject(By.res(ctx.getPackageName(), "ws_pill_box"));
        }
        Rect b = pill != null ? bounds(pill) : null;
        if (b == null) {
            closeShade();
            return false;
        }
        device.click(b.centerX(), b.centerY());
        SystemClock.sleep(gapMs);
        device.click(b.centerX(), b.centerY());
        SystemClock.sleep(600);
        closeShade();
        return true;
    }

    private String pillText(String title) {
        UiObject2 pill = findPill(title);
        if (pill == null) {
            // the row opened expanded: the pill is in the collapsed view
            UiObject2 row = findRow(marker(title), 1000);
            if (row != null) toggle(row);
            SystemClock.sleep(800);
            pill = device.findObject(By.res(ctx.getPackageName(), "ws_pill_box"));
        }
        UiObject2 t = pill != null ? pill.findObject(By.res(ctx.getPackageName(), "ws_pill")) : null;
        String s = t != null ? t.getText() : "";
        closeShade();
        return s != null ? s : "";
    }

    /** The shade shows {@code text} somewhere on our card. */
    private boolean cardShows(String text) {
        if (!device.openNotification()) sh("cmd statusbar expand-notifications");
        SystemClock.sleep(900);
        boolean found = device.hasObject(By.text(text));
        closeShade();
        return found;
    }

    /** A text that starts so (a ticking chronometer: its digits change while the shade opens). */
    private boolean cardShowsPrefix(String prefix) {
        if (!device.openNotification()) sh("cmd statusbar expand-notifications");
        SystemClock.sleep(900);
        boolean found = device.hasObject(By.textStartsWith(prefix));
        closeShade();
        return found;
    }

    // =========================================================================================
    // The session's queue (what JS would replay)
    // =========================================================================================

    private static JSONArray commands() {
        JSONArray a = WorkoutSession.restore(ctx).optJSONArray("commands");
        return a != null ? a : new JSONArray();
    }

    private static boolean hasCommand(String c, String id, Double r) {
        JSONArray a = commands();
        for (int i = 0; i < a.length(); i++) {
            JSONObject o = a.optJSONObject(i);
            if (o == null || !c.equals(o.optString("c"))) continue;
            if (id != null && !id.equals(o.optString("id"))) continue;
            if (r != null && Math.abs(o.optDouble("r", Double.NaN) - r) > 1e-6) continue;
            return true;
        }
        return false;
    }

    /**
     * When the newest queued {@code c} for {@code id} was pressed (its "at", the receiver's clock), or
     * -1. The guards count from it, so a wait measured from it does not depend on broadcast latency.
     */
    private static long commandAt(String c, String id) {
        JSONArray a = commands();
        for (int i = a.length() - 1; i >= 0; i--) {
            JSONObject o = a.optJSONObject(i);
            if (o != null && c.equals(o.optString("c")) && id.equals(o.optString("id"))) return o.optLong("at", -1L);
        }
        return -1L;
    }

    private static int countCommands(String c) {
        JSONArray a = commands();
        int n = 0;
        for (int i = 0; i < a.length(); i++) {
            JSONObject o = a.optJSONObject(i);
            if (o != null && c.equals(o.optString("c"))) n++;
        }
        return n;
    }

    private static String sessionId() {
        JSONObject p = WorkoutSession.restore(ctx).optJSONObject("plan");
        return p != null ? p.optString("sessionId") : "";
    }

    /** The session as JS would rebuild it: the persisted queue replayed on the persisted snapshot. */
    private static WorkoutMirror replayed() {
        JSONObject r = WorkoutSession.restore(ctx);
        WorkoutMirror.Plan p = WorkoutSessionJson.plan(r.optJSONObject("plan"));
        WorkoutMirror.Snapshot s = WorkoutSessionJson.snapshot(r.optJSONObject("snapshot"));
        if (p == null || s == null) return null;
        WorkoutMirror m = new WorkoutMirror();
        m.restore(p, s, WorkoutSessionJson.commands(r.optJSONArray("commands")), 0L);
        return m;
    }

    /** Sets logged so far in the derived state (a dropped press counts nothing). */
    private static int setsLogged() {
        WorkoutMirror m = replayed();
        return m != null && m.state() != null ? m.state().setsDone : -1;
    }

    /** The cursor's set (in REST the next one, in GO the current one). */
    private static String cursorSetId() {
        WorkoutMirror m = replayed();
        WorkoutMirror.Step st = m != null ? m.currentStep() : null;
        return st != null ? st.setId : "";
    }

    /** The derived state's phase (ready / working / rest / done). */
    private static String phaseNow() {
        WorkoutMirror m = replayed();
        WorkoutMirror.Snapshot s = m != null ? m.state() : null;
        return s != null ? s.phase : "";
    }

    /** The set the derived state logged last (REST). */
    private static String loggedSetId() {
        WorkoutMirror m = replayed();
        WorkoutMirror.Snapshot s = m != null ? m.state() : null;
        return s != null && s.logged != null ? s.logged.setId : "";
    }

    /** The DONE card as the app builds it from the derived state (before the system adds anything). */
    private static Notification builtDone() {
        WorkoutMirror m = replayed();
        if (m == null) return null;
        WorkoutLiveView v = WorkoutLiveView.of(m, System.currentTimeMillis());
        return v.done() ? WorkoutNotifications.done(ctx, v, true) : null;
    }

    /** A string of the plan's language (the card's words). */
    private static String string(String key, Object... args) {
        return new WorkoutNotifications.AndroidStrings(ctx, plan).get(key, args);
    }

    private static String staticString(Class<?> c, String field) {
        try {
            Object v = c.getField(field).get(null);
            return v instanceof String ? (String) v : null;
        } catch (ReflectiveOperationException | RuntimeException e) {
            return null;
        }
    }

    private void startActivityCard(boolean paused) throws Exception {
        long now = System.currentTimeMillis();
        JSONObject a = new JSONObject();
        Workout.put(a, "sid", "notif-shots-activity-" + now);
        Workout.put(a, "type", "run");
        Workout.put(a, "label", "he".equals(plan) ? "ריצה" : "Run");
        Workout.put(a, "startedAt", now - 23L * 60_000L);
        Workout.put(a, "locale", plan);
        Workout.put(a, "notificationStyle", "auto");
        check(LiveActivityNotifications.start(ctx, a), "activity started");
        if (paused) LiveActivityNotifications.onCommand(ctx, a.optString("sid"), LiveActivityNotifications.C_PAUSE);
        waitForNotification(LiveActivityNotifications.ID_CARD, 4000);
        SystemClock.sleep(600);
        note(describeActive());
        expectChannel(LiveActivityNotifications.ID_CARD, LiveActivityNotifications.CH_ACTIVITY, NotificationManager.IMPORTANCE_DEFAULT);
        activitySid = a.optString("sid");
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
        // the expanded view breaks the title at its first " · " (WorkoutCopy.viewTitle): match the first line
        int sep = title.indexOf(WorkoutCopy.SEP);
        if (sep > 0) title = title.substring(0, sep);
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
            if (Build.VERSION.SDK_INT >= 26) sb.append(" timeoutAfter=").append(n.getTimeoutAfter());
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
    // The workout (plan + snapshots as src/features/focus/sessionPlan.ts builds them, v3)
    // =========================================================================================

    static final class Workout {

        private Workout() {}

        static final int BENCH = 0;
        static final int FLY = 1;
        static final int LONGEST = 2;
        static final int PLANK = 3;

        /** he, en, sets, kg (null = none), reps (null = timed), seconds (timed), rest, memo, increment. Real names (§0 example data). */
        private static final Object[][] EXERCISES = {
            { "לחיצת חזה במוט על ספסל שטוח", "Barbell Bench Press", 4, 80.0, 8, null, 180, "מושב 3 · אחיזה רחבה", 2.5 },
            { "פרפר הפוך בפולי", "Cable Reverse Fly", 3, 15.0, 12, null, 90, "גובה פולי 14 · מושב 3", 2.5 },
            { "הרחקת כתפיים לצדדים בשני פולים תחתונים", "Bilateral Cable Lateral Raise", 3, 7.5, 15, null, 75, "", 1.25 },
            { "פלאנק", "Plank", 3, null, null, 45, 45, "", null },
        };
        /** Rest between two exercises. */
        private static final int REST_BETWEEN = 120;
        private static final String KG_HE = "ק״ג";

        static int setsTotal() {
            int n = 0;
            for (Object[] e : EXERCISES) n += (Integer) e[2];
            return n;
        }

        static String memo(int ex) {
            return (String) EXERCISES[ex][7];
        }

        /** Sets logged before set {@code setNo} of exercise {@code ex} (the walk is in order). */
        static int setsBefore(int ex, int setNo) {
            int n = 0;
            for (int e = 0; e < ex; e++) n += (Integer) EXERCISES[e][2];
            return n + setNo - 1;
        }

        static JSONObject text(String he, String en) {
            JSONObject o = new JSONObject();
            put(o, "he", he);
            put(o, "en", en);
            return o;
        }

        /** weightLabel(): "80 ק״ג" / "80 kg", "" for none. */
        static JSONObject weightLabel(Double kg) {
            if (kg == null) return text("", "");
            String n = kg == Math.floor(kg) ? String.valueOf(kg.longValue()) : String.valueOf(kg);
            return text(n + " " + KG_HE, n + " kg");
        }

        static JSONObject plan(String locale, long now, int fromEx, int fromSet) {
            return plan(locale, now, fromEx, fromSet, "auto");
        }

        /** The remaining walk from exercise {@code fromEx}, set {@code fromSet} (the cursor set first). */
        static JSONObject plan(String locale, long now, int fromEx, int fromSet, String style) {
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
                    put(st, "weightLabel", weightLabel((Double) ex[3]));
                    put(st, "reps", ex[4] != null ? ex[4] : JSONObject.NULL);
                    put(st, "durationSec", ex[5] != null ? ex[5] : JSONObject.NULL);
                    put(st, "restAfterSec", last ? 0 : lastOfExercise ? REST_BETWEEN : (Integer) ex[6]);
                    put(st, "memo", ex[7]);
                    put(st, "superset", false);
                    put(st, "targetReps", ex[4] != null ? (Integer) ex[4] : JSONObject.NULL);
                    put(st, "incrementKg", ex[8] != null ? ex[8] : JSONObject.NULL);
                    steps.put(st);
                }
            }
            return planWith(locale, now, steps, setsBefore(fromEx, fromSet), style);
        }

        /** All sets logged: no steps left. */
        static JSONObject donePlan(String locale, long now) {
            return planWith(locale, now, new JSONArray(), setsTotal(), "auto");
        }

        private static JSONObject planWith(String locale, long now, JSONArray steps, int setsDone, String style) {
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
            put(p, "notificationStyle", styleArg != null ? styleArg : style);
            put(p, "garminRecord", false);
            put(p, "earbudChime", true);
            put(p, "weekNo", 2);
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

        private static JSONObject snapshot(String phase, long phaseStartedAt, Long restEndsAt, Integer restSec, Integer pendingReps, Double pendingWeightKg,
                                           JSONObject logged, Long lastLogAt, int setsDone, int exerciseNo, long now) {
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
            put(s, "lastLogAt", lastLogAt != null ? lastLogAt : JSONObject.NULL);
            put(s, "setsDone", setsDone);
            put(s, "setsTotal", setsTotal());
            put(s, "exerciseNo", exerciseNo);
            put(s, "prCount", 0);
            put(s, "updatedAt", now);
            return s;
        }

        /** READY (GO) on set {@code setNo} of {@code ex}; the walk starts there. */
        static JSONObject ready(long at, int ex, int setNo, long now) {
            Object[] e = EXERCISES[ex];
            return snapshot("ready", at, null, null, (Integer) e[4], (Double) e[3], null, null, setsBefore(ex, setNo), ex + 1, now);
        }

        /** WORKING (a timed hold) on set {@code setNo} of {@code ex}, started at {@code at}. */
        static JSONObject working(long at, int ex, int setNo, long now) {
            Object[] e = EXERCISES[ex];
            return snapshot("working", at, null, null, (Integer) e[4], (Double) e[3], null, null, setsBefore(ex, setNo), ex + 1, now);
        }

        /** REST of {@code restSec} starting at {@code at}, after set {@code loggedSet} of {@code loggedEx} with {@code reps}. */
        static JSONObject rest(long at, int restSec, int loggedEx, int loggedSet, int reps, long now) {
            return restEnding(at, at + restSec * 1000L, restSec, loggedEx, loggedSet, reps, now);
        }

        static JSONObject restEnding(long at, long endsAt, int restSec, int loggedEx, int loggedSet, int reps, long now) {
            Object[] ex = EXERCISES[loggedEx];
            JSONObject logged = new JSONObject();
            put(logged, "setId", "e" + loggedEx + "s" + loggedSet);
            put(logged, "exercise", text((String) ex[0], (String) ex[1]));
            put(logged, "setNo", loggedSet);
            put(logged, "setCount", (Integer) ex[2]);
            put(logged, "durationSec", JSONObject.NULL);
            put(logged, "exerciseIndex", loggedEx);
            put(logged, "reps", reps);
            put(logged, "weightKg", ex[3] != null ? ex[3] : JSONObject.NULL);
            put(logged, "source", "app");
            boolean lastOfExercise = loggedSet >= (Integer) ex[2];
            int cursorEx = lastOfExercise ? loggedEx + 1 : loggedEx;
            Object[] next = EXERCISES[Math.min(cursorEx, EXERCISES.length - 1)];
            return snapshot("rest", at, endsAt, restSec, (Integer) next[4], (Double) next[3], logged, at, setsBefore(loggedEx, loggedSet) + 1, cursorEx + 1, now);
        }

        static JSONObject done(long now) {
            return snapshot("done", now, null, null, null, null, null, null, setsTotal(), EXERCISES.length, now);
        }

        /**
         * The rest timer as src/features/timer/sync.ts starts it from the classic workout view
         * (v2 strings, isolates in the body: the v3 card must show them as plain text).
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
                ? "הבא: סט 3 · " + rli + lri + "80" + pdi + nbsp + KG_HE + nbsp + "×" + nbsp + "8" + pdi
                : "Next: set 3 · 80" + nbsp + "kg" + nbsp + "×" + nbsp + "8";
            p.alertMode = RestTimerNotifications.MODE_STANDARD;
            p.vibrate = true;
            p.stepSec = 15;
            p.accentColor = "#7dd3f8";
            p.locale = locale;
            p.notificationStyle = styleArg != null ? styleArg : "auto";
            JSONObject s = new JSONObject();
            put(s, "finishedTitle", he ? "המנוחה הסתיימה" : "Rest over");
            p.strings = s;
            return p;
        }

        static void put(JSONObject o, String k, Object v) {
            try {
                o.put(k, v);
            } catch (JSONException e) {
                throw new IllegalStateException(e);
            }
        }
    }

    /** A stretch routine at auto pace: the hip-flexor stretch right then left (30 s, 10 s between), then the hamstring (45 s). */
    static final class Stretch {

        private Stretch() {}

        static final String[] HE = { "מתיחת כופף ירך בכריעה", "מתיחת ירך אחורית בשכיבה" };
        static final String[] EN = { "Kneeling hip flexor stretch", "Supine hamstring stretch" };

        /** The walk from hold {@code from} (0: right, 1: left, 2: the hamstring). */
        static JSONObject plan(String locale, long now, int from) {
            JSONArray steps = new JSONArray();
            Object[][] holds = { { 0, 0, "right", 30, 10 }, { 0, 1, "left", 30, 15 }, { 1, 0, JSONObject.NULL, 45, 0 } };
            for (int k = from; k < holds.length; k++) {
                Object[] h = holds[k];
                int ex = (Integer) h[0];
                JSONObject st = new JSONObject();
                Workout.put(st, "setId", "st" + k);
                Workout.put(st, "exerciseIndex", ex);
                Workout.put(st, "setIndex", h[1]);
                Workout.put(st, "exerciseId", "stretch" + ex);
                Workout.put(st, "exercise", Workout.text(HE[ex], EN[ex]));
                Workout.put(st, "exerciseNo", ex + 1);
                Workout.put(st, "exerciseCount", 2);
                Workout.put(st, "setNo", (Integer) h[1] + 1);
                Workout.put(st, "setCount", ex == 0 ? 2 : 1);
                Workout.put(st, "kind", "normal");
                Workout.put(st, "weightKg", JSONObject.NULL);
                Workout.put(st, "reps", JSONObject.NULL);
                Workout.put(st, "durationSec", h[3]);
                Workout.put(st, "restAfterSec", h[4]);
                Workout.put(st, "side", h[2]);
                Workout.put(st, "pace", "auto");
                steps.put(st);
            }
            JSONObject p = new JSONObject();
            Workout.put(p, "sessionId", "notif-shots-stretch-" + now);
            Workout.put(p, "title", "he".equals(locale) ? "שחרור אחרי אימון" : "Cool-down");
            Workout.put(p, "startedAt", now - 3L * 60_000L);
            Workout.put(p, "units", "kg");
            Workout.put(p, "locale", locale);
            Workout.put(p, "watchLanguage", locale);
            Workout.put(p, "steps", steps);
            Workout.put(p, "setsTotal", 3);
            Workout.put(p, "exerciseCount", 2);
            Workout.put(p, "mediaControl", false);
            Workout.put(p, "garmin", false);
            Workout.put(p, "notificationStyle", styleArg != null ? styleArg : "auto");
            Workout.put(p, "garminRecord", false);
            Workout.put(p, "activityKind", "stretch");
            return p;
        }

        private static JSONObject snapshot(String phase, long phaseStartedAt, Long restEndsAt, Integer restSec, JSONObject logged, Long pausedAt, int setsDone, long now) {
            JSONObject s = new JSONObject();
            Workout.put(s, "rev", now);
            Workout.put(s, "nativeSeq", 0);
            Workout.put(s, "phase", phase);
            Workout.put(s, "stepIndex", 0);
            Workout.put(s, "phaseStartedAt", phaseStartedAt);
            Workout.put(s, "restEndsAt", restEndsAt != null ? restEndsAt : JSONObject.NULL);
            Workout.put(s, "restSec", restSec != null ? restSec : JSONObject.NULL);
            Workout.put(s, "logged", logged != null ? logged : JSONObject.NULL);
            Workout.put(s, "setsDone", setsDone);
            Workout.put(s, "setsTotal", 3);
            Workout.put(s, "exerciseNo", 1);
            Workout.put(s, "pace", "auto");
            Workout.put(s, "pausedAt", pausedAt != null ? pausedAt : JSONObject.NULL);
            Workout.put(s, "updatedAt", now);
            return s;
        }

        /** The hold of step {@code from}'s walk start, started at {@code at}; paused at {@code pausedAt} when given. */
        static JSONObject working(long at, int setsDone, Long pausedAt, long now) {
            return snapshot("working", at, null, null, null, pausedAt, setsDone, now);
        }

        /** The countdown after the right side (the plan's walk starts at the left side). */
        static JSONObject rest(long at, int restSec, long now) {
            JSONObject logged = new JSONObject();
            Workout.put(logged, "setId", "st0");
            Workout.put(logged, "exercise", Workout.text(HE[0], EN[0]));
            Workout.put(logged, "setNo", 1);
            Workout.put(logged, "setCount", 2);
            Workout.put(logged, "durationSec", 30);
            Workout.put(logged, "exerciseIndex", 0);
            Workout.put(logged, "source", "watch");
            return snapshot("rest", at, at + restSec * 1000L, restSec, logged, null, 1, now);
        }
    }
}
