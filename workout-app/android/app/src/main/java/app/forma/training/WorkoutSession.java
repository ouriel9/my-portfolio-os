package app.forma.training;

import android.app.AlarmManager;
import android.app.Notification;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.content.Context;
import android.content.Intent;
import android.content.SharedPreferences;
import android.os.Build;
import java.util.ArrayList;
import java.util.List;
import org.json.JSONArray;
import org.json.JSONObject;

/**
 * The live-workout session on the native side (contract: docs/V2-CONTRACTS.md §6, notes:
 * docs/NATIVE-V2.md). Owns the persisted session (plan + last JS snapshot + unacknowledged
 * command queue, in SharedPreferences so the notification buttons, the end-of-rest alarm and a
 * reboot work after process death), the {@link WorkoutMirror}, and every output: the ongoing
 * notification / foreground service, the rest-end alarm and alert, the MediaSession and the
 * Garmin watch link.
 *
 * <p>Threads: plugin calls arrive on Capacitor's plugin thread, notification buttons / alarms /
 * MediaSession / Connect IQ callbacks on the main thread; all state goes through {@link #LOCK}.
 * Lock order: this LOCK may take RestTimerNotifications' lock (alert channel), never the
 * reverse ({@link #coversRest} and {@link #isOpen} are lock-free).
 */
final class WorkoutSession {

    private WorkoutSession() {}

    static final String PREFS = "forma_workout_session";
    private static final String K_ACTIVE = "active";
    private static final String K_PLAN = "plan";
    private static final String K_SNAP = "snapshot";
    private static final String K_QUEUE = "queue";
    private static final String K_SEQ = "seq";
    private static final String K_RV = "rv";
    private static final String K_MEDIA = "mediaControl";
    private static final String K_GARMIN = "garmin";
    private static final String K_DISMISSED = "dismissedKey";
    private static final String K_ALERTED = "alertedEndsAt";
    private static final String K_ALERT_SHOWN = "alertShown";
    private static final String K_TOUCHED = "touchedAt";
    /** End of the rest the derived (mirror) state shows, epoch ms; 0 when it shows no rest. */
    private static final String K_REST_ENDS_AT = "restEndsAt";
    /** End of the rest in the last accepted JS snapshot, epoch ms; 0 when it had no rest. */
    private static final String K_JS_REST_ENDS_AT = "jsRestEndsAt";

    private static final int REQ_ALARM = 7430;
    /** An alarm this much earlier than restEndsAt is stale (the rest was extended): re-arm. */
    private static final long EARLY_TOLERANCE_MS = 1_000L;
    /** A rest that ended longer ago than this gets no alert (e.g. the alarm ran very late). */
    private static final long STALE_ALERT_MS = 2L * 60_000L;
    /**
     * A session nothing touched for this long is dropped (JS normally calls stop(); this covers a
     * workout ended where no stop() was sent, or one left open outside focus mode, so the
     * notification cannot linger). Focus mode touches it on every set and rest.
     */
    static final long STALE_SESSION_MS = 3L * 60L * 60_000L;
    /** A rest timer whose end is this close to the session's rest is the same rest (JS aligns them within 50 ms). */
    static final long SAME_REST_MS = 2_000L;

    private static final Object LOCK = new Object();
    private static final WorkoutMirror mirror = new WorkoutMirror();
    /** Guarded by LOCK. */
    private static boolean loaded;
    /** Guarded by LOCK: the watch revision (monotonic, persisted). */
    private static long rv;
    /** Guarded by LOCK: phone time of the last start / update / press (persisted). */
    private static long touchedAt;

    // =========================================================================================
    // Persistence
    // =========================================================================================

    private static SharedPreferences prefs(Context ctx) {
        return ctx.getApplicationContext().getSharedPreferences(PREFS, Context.MODE_PRIVATE);
    }

    /** Restores the persisted session once per process. Under LOCK. */
    private static void ensureLoaded(Context ctx) {
        if (loaded) return;
        loaded = true;
        SharedPreferences p = prefs(ctx);
        rv = p.getLong(K_RV, 0L);
        touchedAt = p.getLong(K_TOUCHED, 0L);
        if (!p.getBoolean(K_ACTIVE, false)) return;
        WorkoutMirror.Plan plan = WorkoutSessionJson.plan(WorkoutSessionJson.parse(p.getString(K_PLAN, null)));
        WorkoutMirror.Snapshot snap = WorkoutSessionJson.snapshot(WorkoutSessionJson.parse(p.getString(K_SNAP, null)));
        if (plan == null || snap == null) {
            p.edit().putBoolean(K_ACTIVE, false).apply();
            return;
        }
        List<WorkoutMirror.Command> queue = WorkoutSessionJson.commands(WorkoutSessionJson.parseArray(p.getString(K_QUEUE, null)));
        mirror.restore(plan, snap, queue, p.getLong(K_SEQ, 0L));
    }

    private static void saveQueue(Context ctx) {
        prefs(ctx)
            .edit()
            .putString(K_QUEUE, WorkoutSessionJson.commands(mirror.log()).toString())
            .putLong(K_SEQ, mirror.lastSeq())
            .putLong(K_RV, rv)
            .putLong(K_TOUCHED, touchedAt)
            .apply();
    }

    /**
     * Lock-free: is a session open and recently touched? While it is, a rest timer countdown that
     * JS just started waits a moment, so the session's next snapshot can claim it (no flash of a
     * second notification). RestTimerNotifications asks.
     */
    static boolean isOpen(Context ctx) {
        try {
            SharedPreferences p = prefs(ctx);
            return p.getBoolean(K_ACTIVE, false) && !isStaleAt(p.getLong(K_TOUCHED, 0L), System.currentTimeMillis());
        } catch (RuntimeException e) {
            return false;
        }
    }

    /**
     * Lock-free: does the session's notification already show the rest timer's rest ending at
     * {@code timerEndsAt} (0 = no running rest)? Only then does the rest timer hide its own
     * countdown and leave the "rest over" alert to the session (RestTimerNotifications asks).
     *
     * <p>It is the same rest when its end matches the rest of the derived state (the notification
     * as shown, including presses made in it) or of the last JS snapshot (the rest JS started the
     * timer for, before presses JS has not applied yet). A rest started where the session is not
     * kept in sync (the classic workout view) matches neither, so it keeps its own countdown and
     * alert.
     */
    static boolean coversRest(Context ctx, long timerEndsAt) {
        if (timerEndsAt <= 0L) return false;
        try {
            SharedPreferences p = prefs(ctx);
            return covers(
                p.getBoolean(K_ACTIVE, false),
                p.getLong(K_TOUCHED, 0L),
                System.currentTimeMillis(),
                p.getLong(K_REST_ENDS_AT, 0L),
                p.getLong(K_JS_REST_ENDS_AT, 0L),
                timerEndsAt
            );
        } catch (RuntimeException e) {
            return false;
        }
    }

    /**
     * The decision of {@link #coversRest} (pure, JUnit-tested). Rest ends are epoch ms, 0 = none.
     *
     * @param mirrorRestEndsAt the rest the notification shows (derived state)
     * @param jsRestEndsAt     the rest of the last accepted JS snapshot
     * @param timerEndsAt      the rest timer's running rest
     */
    static boolean covers(boolean active, long touchedAt, long now, long mirrorRestEndsAt, long jsRestEndsAt, long timerEndsAt) {
        if (!active || timerEndsAt <= 0L || isStaleAt(touchedAt, now)) return false;
        return sameRest(mirrorRestEndsAt, timerEndsAt) || sameRest(jsRestEndsAt, timerEndsAt);
    }

    private static boolean sameRest(long sessionEndsAt, long timerEndsAt) {
        return sessionEndsAt > 0L && Math.abs(sessionEndsAt - timerEndsAt) <= SAME_REST_MS;
    }

    /**
     * Whether the rest timer, not this session, gives the "rest over" cue when the session's rest
     * ends (pure, JUnit-tested): a rest timer rest is active that the session does not show.
     *
     * @param timerActiveEndsAt RestTimerNotifications.activeRestEndsAt(): -1 none, 0 paused, else its end
     * @param timerCovered      the session shows that rest ({@link #coversRest})
     */
    static boolean timerOwnsCue(long timerActiveEndsAt, boolean timerCovered) {
        if (timerActiveEndsAt < 0L) return false; // no rest timer rest (it ended with this rest, or none ran)
        return timerActiveEndsAt == 0L || !timerCovered; // paused, or a different rest
    }

    private static long restEndOf(WorkoutMirror.Snapshot s) {
        return s != null && WorkoutMirror.REST.equals(s.phase) && s.restEndsAt != null ? s.restEndsAt : 0L;
    }

    static boolean mediaControlEnabled(Context ctx) {
        return prefs(ctx).getBoolean(K_MEDIA, false);
    }

    static boolean garminEnabled(Context ctx) {
        return prefs(ctx).getBoolean(K_GARMIN, true);
    }

    static boolean isActive(Context ctx) {
        synchronized (LOCK) {
            ensureLoaded(ctx);
            return mirror.active();
        }
    }

    // =========================================================================================
    // JS → native (plugin thread)
    // =========================================================================================

    /** start(plan, snapshot). False when the input is unusable or the snapshot is older than the held one. */
    static boolean start(Context ctx, JSONObject planJson, JSONObject snapJson) {
        WorkoutMirror.Plan plan = WorkoutSessionJson.plan(planJson);
        WorkoutMirror.Snapshot snap = WorkoutSessionJson.snapshot(snapJson);
        if (plan == null || snap == null) return false;
        synchronized (LOCK) {
            ensureLoaded(ctx);
            WorkoutMirror.Plan before = mirror.plan();
            boolean newSession = before == null || !before.sessionId.equals(plan.sessionId);
            if (!mirror.start(plan, snap)) return false;
            touchedAt = System.currentTimeMillis();
            SharedPreferences.Editor e = prefs(ctx)
                .edit()
                .putBoolean(K_ACTIVE, true)
                .putString(K_PLAN, planJson.toString())
                .putString(K_SNAP, snapJson.toString())
                .putLong(K_JS_REST_ENDS_AT, restEndOf(snap))
                .putBoolean(K_MEDIA, plan.mediaControl)
                .putBoolean(K_GARMIN, plan.garmin);
            if (newSession) e.remove(K_DISMISSED).remove(K_ALERTED).putBoolean(K_ALERT_SHOWN, false);
            e.apply();
            saveQueue(ctx);
            refreshLocked(ctx, true);
        }
        return true;
    }

    static boolean update(Context ctx, JSONObject snapJson) {
        WorkoutMirror.Snapshot snap = WorkoutSessionJson.snapshot(snapJson);
        if (snap == null) return false;
        synchronized (LOCK) {
            ensureLoaded(ctx);
            if (!mirror.update(snap)) return false;
            touchedAt = System.currentTimeMillis();
            prefs(ctx).edit().putString(K_SNAP, snapJson.toString()).putLong(K_JS_REST_ENDS_AT, restEndOf(snap)).apply();
            saveQueue(ctx);
            refreshLocked(ctx, true);
        }
        return true;
    }

    /** stop(): the workout finished or was discarded. */
    static void stop(Context ctx) {
        long idleRv;
        boolean wasActive;
        synchronized (LOCK) {
            ensureLoaded(ctx);
            wasActive = mirror.active();
            idleRv = ++rv;
            boolean alertShown = prefs(ctx).getBoolean(K_ALERT_SHOWN, false);
            mirror.clear();
            prefs(ctx)
                .edit()
                .putBoolean(K_ACTIVE, false)
                .remove(K_PLAN)
                .remove(K_SNAP)
                .remove(K_QUEUE)
                .remove(K_SEQ)
                .remove(K_DISMISSED)
                .remove(K_ALERTED)
                .remove(K_REST_ENDS_AT)
                .remove(K_JS_REST_ENDS_AT)
                .putBoolean(K_ALERT_SHOWN, false)
                .putLong(K_RV, rv)
                .apply();
            cancelAlarm(ctx);
            cancel(ctx, WorkoutNotifications.ID_ONGOING);
            if (alertShown) cancel(ctx, WorkoutNotifications.ID_ALERT);
            WorkoutSessionService.stop(ctx);
        }
        if (!wasActive) return;
        WorkoutMedia.release();
        if (garminEnabled(ctx)) GarminLink.get(ctx).onSessionChanged(null, idleRv);
        // The rest timer may still be running (e.g. a discard mid-rest): show its own countdown again.
        RestTimerNotifications.refresh(ctx);
    }

    /** Commands JS has not been given yet (oldest first); they stay queued until a snapshot acknowledges them. */
    static List<WorkoutMirror.Command> drain(Context ctx) {
        synchronized (LOCK) {
            ensureLoaded(ctx);
            return mirror.drain();
        }
    }

    /** The plugin loaded (app start): the next drain returns every unacknowledged command again. */
    static void onBridgeLoaded(Context ctx) {
        synchronized (LOCK) {
            ensureLoaded(ctx);
            mirror.resetDelivery();
            if (mirror.active()) refreshLocked(ctx, true); // e.g. after a force-stop the notification is gone
        }
    }

    /**
     * A page (re)load started in the same bridge (location.reload(), a renderer restart): the old
     * JS context is gone, together with any command it drained but never acknowledged, so the
     * next drain returns every unacknowledged command again.
     */
    static void onPageStarted(Context ctx) {
        synchronized (LOCK) {
            ensureLoaded(ctx);
            mirror.resetDelivery();
        }
    }

    static void setMediaControl(Context ctx, boolean enabled) {
        synchronized (LOCK) {
            ensureLoaded(ctx);
            prefs(ctx).edit().putBoolean(K_MEDIA, enabled).apply();
            if (mirror.plan() != null) mirror.plan().mediaControl = enabled;
            if (mirror.active()) refreshLocked(ctx, true);
        }
        if (!enabled) WorkoutMedia.release();
    }

    static void setGarminEnabled(Context ctx, boolean enabled) {
        synchronized (LOCK) {
            ensureLoaded(ctx);
            prefs(ctx).edit().putBoolean(K_GARMIN, enabled).apply();
            if (mirror.plan() != null) mirror.plan().garmin = enabled;
        }
        GarminLink.get(ctx).setEnabled(enabled);
        synchronized (LOCK) {
            if (mirror.active()) refreshLocked(ctx, true);
        }
    }

    /** The app came to the foreground: the foreground service may start now (Android 12+ rule). */
    static void onAppVisible(Context ctx) {
        synchronized (LOCK) {
            ensureLoaded(ctx);
            if (mirror.active()) refreshLocked(ctx, true);
        }
    }

    // =========================================================================================
    // Native presses (notification buttons, MediaSession, watch) — main thread
    // =========================================================================================

    static void press(Context ctx, String c, Double v, String source, String sessionId) {
        WorkoutMirror.Command cmd;
        synchronized (LOCK) {
            ensureLoaded(ctx);
            if (!mirror.active()) return;
            if (sessionId != null && !sessionId.isEmpty() && !sessionId.equals(mirror.plan().sessionId)) return; // stale button
            cmd = mirror.press(c, v, System.currentTimeMillis(), source);
            if (cmd == null) return;
            touchedAt = cmd.at;
            saveQueue(ctx);
            refreshLocked(ctx, true);
        }
        List<WorkoutMirror.Command> one = new ArrayList<>(1);
        one.add(cmd);
        WorkoutSessionPlugin.emitCommands(one);
    }

    /** The end-of-rest alarm. */
    static void onAlarm(Context ctx, long endsAt) {
        synchronized (LOCK) {
            ensureLoaded(ctx);
            WorkoutMirror.Snapshot s = mirror.state();
            if (!mirror.active() || s == null || !WorkoutMirror.REST.equals(s.phase) || s.restEndsAt == null) return;
            long now = System.currentTimeMillis();
            if (now < s.restEndsAt - EARLY_TOLERANCE_MS) {
                armAlarm(ctx, s.restEndsAt); // extended (+30) after this alarm was armed
                return;
            }
            SharedPreferences p = prefs(ctx);
            boolean fresh = now - s.restEndsAt <= STALE_ALERT_MS;
            if (fresh && p.getLong(K_ALERTED, 0L) != s.restEndsAt && !restTimerOwnsCue(ctx)) {
                p.edit().putLong(K_ALERTED, s.restEndsAt).putBoolean(K_ALERT_SHOWN, true).apply();
                postAlert(ctx, frame(now));
            }
            refreshLocked(ctx, true); // overtime: the Skip button goes away
        }
    }

    /** The user swiped the ongoing notification away (Android 14+): stay away until the phase changes. */
    static void onDismissed(Context ctx, String phaseKey) {
        synchronized (LOCK) {
            ensureLoaded(ctx);
            if (!mirror.active() || phaseKey == null) return;
            prefs(ctx).edit().putString(K_DISMISSED, phaseKey).apply();
        }
    }

    /** After a reboot the alarm and the notification are gone. */
    static void onBoot(Context ctx) {
        synchronized (LOCK) {
            ensureLoaded(ctx);
            if (mirror.active()) refreshLocked(ctx, true);
        }
    }

    /**
     * The foreground service could not go foreground (e.g. a sticky restart after process death
     * while Forma is in the background, Android 12+). Post the notification as a plain one, re-arm
     * the alarm and reconnect the watch, without starting the service again (the next resume does).
     */
    static void onServiceStartFailed(Context ctx) {
        synchronized (LOCK) {
            ensureLoaded(ctx);
            if (mirror.active()) refreshLocked(ctx, false);
        }
    }

    // =========================================================================================
    // Rendering
    // =========================================================================================

    /** No start / update / press for {@link #STALE_SESSION_MS} (phone clock). Under LOCK. */
    private static boolean isStale(long now) {
        return isStaleAt(touchedAt, now);
    }

    private static boolean isStaleAt(long touched, long now) {
        return touched > 0 && now - touched > STALE_SESSION_MS;
    }

    /** The current derived state for the renderers. Under LOCK, active session. */
    private static WorkoutNotifications.Frame frame(long now) {
        WorkoutMirror.Snapshot s = mirror.state().copy();
        WorkoutMirror.Step after = WorkoutMirror.REST.equals(s.phase) ? null : mirror.upcomingAfterCurrent();
        return new WorkoutNotifications.Frame(mirror.plan(), s, mirror.currentStep(), after, mirror.canUndo(), now);
    }

    /**
     * Re-renders every output for the current state. Under LOCK. {@code allowService}: false when
     * the foreground service has just failed to start (posting stays plain, no new start).
     */
    private static void refreshLocked(Context ctx, boolean allowService) {
        if (!mirror.active()) return;
        long now = System.currentTimeMillis();
        if (isStale(now)) {
            stop(ctx); // re-entrant LOCK
            return;
        }
        WorkoutNotifications.Frame f = frame(now);
        rv = Math.max(rv + 1, f.state.rev);
        SharedPreferences p = prefs(ctx);
        p.edit().putLong(K_RV, rv).putLong(K_REST_ENDS_AT, restEndOf(f.state)).apply();

        // 0. exactly one ongoing notification: the rest timer hides its countdown for a rest shown here
        // (a rest the session does not show, e.g. from the classic view, keeps its own countdown)
        long timerEndsAt = RestTimerNotifications.runningRestEndsAt(ctx);
        if (coversRest(ctx, timerEndsAt)) cancel(ctx, RestTimerNotifications.ID_COUNTDOWN);

        // 1. the end-of-rest alarm
        if (WorkoutMirror.restRunning(f.state, now)) armAlarm(ctx, f.state.restEndsAt);
        else cancelAlarm(ctx);

        // 2. the alert disappears once the rest is over (next set started) or extended into the future
        if (p.getBoolean(K_ALERT_SHOWN, false) && (!f.rest() || WorkoutMirror.restRunning(f.state, now))) {
            cancel(ctx, WorkoutNotifications.ID_ALERT);
            p.edit().putBoolean(K_ALERT_SHOWN, false).apply();
        }

        // 3. the ongoing notification (through the foreground service while the app is visible)
        String dismissedKey = p.getString(K_DISMISSED, null);
        boolean dismissed = f.phaseKey().equals(dismissedKey);
        if (dismissedKey != null && !dismissed) p.edit().remove(K_DISMISSED).apply();
        if (!dismissed) {
            // Colourised only as the service's notification (the platform colours nothing else).
            boolean fgs = WorkoutSessionService.isRunning();
            Notification n = WorkoutNotifications.ongoing(ctx, f, accent(ctx), fgs);
            post(ctx, WorkoutNotifications.ID_ONGOING, n); // shown at once; a starting service takes it over
            if (!fgs && allowService && WorkoutSessionPlugin.isAppVisible()) WorkoutSessionService.start(ctx);
        }

        // 4. music buttons and the watch (main thread)
        boolean media = p.getBoolean(K_MEDIA, false);
        if (media) WorkoutMedia.update(ctx, f);
        else WorkoutMedia.release();
        if (p.getBoolean(K_GARMIN, true)) GarminLink.get(ctx).onSessionChanged(f, rv);
    }

    /** Builds the current ongoing notification for the service's startForeground (null: no session). */
    static Notification currentNotification(Context ctx) {
        synchronized (LOCK) {
            ensureLoaded(ctx);
            if (!mirror.active()) return null;
            return WorkoutNotifications.ongoing(ctx, frame(System.currentTimeMillis()), accent(ctx), true);
        }
    }

    /** The current watch state message (Garmin 'hello' / heartbeat). */
    static java.util.Map<String, Object> watchState(Context ctx) {
        synchronized (LOCK) {
            ensureLoaded(ctx);
            long now = System.currentTimeMillis();
            if (!mirror.active()) return WorkoutWatch.idle(now, rv);
            return WorkoutWatch.state(mirror.plan(), mirror.state(), now, rv);
        }
    }

    /**
     * A rest timer rest is active (running or paused) that this session does not show: the rest
     * was started or changed where the session is not kept in sync (the classic workout view), so
     * this session's rest is out of date and the rest timer's own alert is the one cue. Under LOCK.
     */
    private static boolean restTimerOwnsCue(Context ctx) {
        long timer = RestTimerNotifications.activeRestEndsAt(ctx);
        return timerOwnsCue(timer, timer > 0L && coversRest(ctx, timer));
    }

    private static void postAlert(Context ctx, WorkoutNotifications.Frame f) {
        boolean loud = !WorkoutSessionPlugin.isAppVisible() && !RestTimerPlugin.isAppVisible();
        String channel = loud ? RestTimerNotifications.alertChannel(ctx) : WorkoutNotifications.CH_REST_QUIET;
        post(ctx, WorkoutNotifications.ID_ALERT, WorkoutNotifications.alert(ctx, f, channel, loud, accent(ctx)));
        if (loud) RestTimerNotifications.vibrateIfDirect(ctx, channel);
    }

    private static int accent(Context ctx) {
        return RestTimerNotifications.load(ctx).accent;
    }

    private static void post(Context ctx, int id, Notification n) {
        if (!RestTimerNotifications.canPost(ctx)) return;
        NotificationManager nm = (NotificationManager) ctx.getSystemService(Context.NOTIFICATION_SERVICE);
        if (nm == null) return;
        try {
            nm.notify(id, n);
        } catch (RuntimeException ignored) {
            // permission revoked meanwhile, or a vendor notification bug: state and alarm still work
        }
    }

    private static void cancel(Context ctx, int id) {
        NotificationManager nm = (NotificationManager) ctx.getSystemService(Context.NOTIFICATION_SERVICE);
        if (nm != null) nm.cancel(id);
    }

    // =========================================================================================
    // Alarm
    // =========================================================================================

    private static PendingIntent alarmIntent(Context ctx, long endsAt, int flags) {
        Intent i = new Intent(ctx, WorkoutSessionReceiver.class)
            .setAction(WorkoutSessionReceiver.ACTION_ALARM)
            .putExtra(WorkoutSessionReceiver.EXTRA_ENDS_AT, endsAt);
        return PendingIntent.getBroadcast(ctx, REQ_ALARM, i, PendingIntent.FLAG_IMMUTABLE | flags);
    }

    /** Exact when "Alarms & reminders" allows it (same permission story as the rest timer), else inexact. */
    private static void armAlarm(Context ctx, long endsAt) {
        AlarmManager am = (AlarmManager) ctx.getSystemService(Context.ALARM_SERVICE);
        if (am == null) return;
        PendingIntent pi = alarmIntent(ctx, endsAt, PendingIntent.FLAG_UPDATE_CURRENT);
        boolean exact = Build.VERSION.SDK_INT < 31 || am.canScheduleExactAlarms();
        if (exact) {
            try {
                am.setExactAndAllowWhileIdle(AlarmManager.RTC_WAKEUP, endsAt, pi);
                return;
            } catch (SecurityException revoked) {
                // fall through
            }
        }
        am.setAndAllowWhileIdle(AlarmManager.RTC_WAKEUP, endsAt, pi);
    }

    private static void cancelAlarm(Context ctx) {
        PendingIntent pi = alarmIntent(ctx, 0L, PendingIntent.FLAG_NO_CREATE);
        if (pi == null) return;
        AlarmManager am = (AlarmManager) ctx.getSystemService(Context.ALARM_SERVICE);
        if (am != null) am.cancel(pi);
        pi.cancel();
    }

    // =========================================================================================
    // JSON for the bridge
    // =========================================================================================

    static JSONArray toJs(List<WorkoutMirror.Command> list) {
        return WorkoutSessionJson.commands(list);
    }
}
