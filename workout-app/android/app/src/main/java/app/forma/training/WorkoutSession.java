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
 * reverse ({@link #coversRest} and {@link #isOpen} are lock-free; RestTimerNotifications calls
 * {@link #yieldToRestTimer} only after releasing its own lock).
 *
 * <p>Suspended: a rest set outside focus mode (the classic workout view) makes the session step
 * back ({@link #yieldToRestTimer}): no notification, alarm, service, music buttons or watch
 * state, and presses are ignored, so the rest timer's countdown is the one ongoing notification
 * and nothing acts on a workout that has moved on. The next start() / update() (focus mode is
 * driving again) resumes it.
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
    /** The session stepped back for a rest set outside focus mode (see the class comment). */
    private static final String K_SUSPENDED = "suspended";

    private static final int REQ_ALARM = 7430;
    private static final int REQ_STALE = 7431;
    /** An alarm this much earlier than restEndsAt is stale (the rest was extended): re-arm. */
    private static final long EARLY_TOLERANCE_MS = 1_000L;
    /** A rest that ended longer ago than this gets no alert (e.g. the alarm ran very late). */
    private static final long STALE_ALERT_MS = 2L * 60_000L;
    /**
     * A session nothing touched for this long is dropped (JS normally calls stop(); this covers a
     * workout ended where no stop() was sent, or one left open outside focus mode, so the
     * notification cannot linger). Focus mode touches it on every set and rest. The drop runs on
     * its own: an inexact alarm ({@link #staleAlarmAt}) ends the session, its notification,
     * service, music buttons and watch heartbeat, also when nothing else happens.
     */
    static final long STALE_SESSION_MS = 3L * 60L * 60_000L;
    /** The stale-session alarm goes off this long after the 3 h mark (past the strict check). */
    static final long STALE_ALARM_SLACK_MS = 60_000L;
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
    /** Guarded by LOCK: stepped back for a rest set outside focus mode (persisted). */
    private static boolean suspended;
    /** Guarded by LOCK: the touchedAt the stale-session alarm is armed for in this process (0 = none). */
    private static long staleArmedFor;

    /** How the rest-end alert goes out ({@link #alertRoute}). */
    static final int ALERT_LOUD = 0;
    static final int ALERT_QUIET = 1;
    static final int ALERT_NONE = 2;

    /** What a native press does ({@link #pressGate}). */
    static final int PRESS_IGNORE = 0;
    static final int PRESS_APPLY = 1;
    static final int PRESS_END = 2;

    /** Result of {@link #update}. */
    enum UpdateResult {
        ACCEPTED,
        /** Ignored: an older snapshot than the one held, or not a usable snapshot. */
        IGNORED,
        /** No session to update (never started, stopped, or dropped as stale): JS should start() again. */
        NO_SESSION,
    }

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
        suspended = p.getBoolean(K_SUSPENDED, false);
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
     * Lock-free: does an open session (recently touched, not suspended) show the one ongoing
     * notification? While it does, the rest timer keeps its own countdown hidden, and a countdown
     * that JS just started waits a moment, so the session's next snapshot can claim the rest (no
     * flash of a second notification). RestTimerNotifications asks.
     */
    static boolean isOpen(Context ctx) {
        try {
            SharedPreferences p = prefs(ctx);
            return showing(p) && !isStaleAt(p.getLong(K_TOUCHED, 0L), System.currentTimeMillis());
        } catch (RuntimeException e) {
            return false;
        }
    }

    /** Lock-free: an active session that has not stepped back for the rest timer. */
    private static boolean showing(SharedPreferences p) {
        return p.getBoolean(K_ACTIVE, false) && !p.getBoolean(K_SUSPENDED, false);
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
     * alert. A suspended session shows nothing, so it covers nothing.
     */
    static boolean coversRest(Context ctx, long timerEndsAt) {
        if (timerEndsAt <= 0L) return false;
        try {
            SharedPreferences p = prefs(ctx);
            return covers(
                showing(p),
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
     * What a notification / music / watch press does (pure, JUnit-tested): nothing without a
     * session or while it is suspended; a session nobody touched for {@link #STALE_SESSION_MS}
     * ends instead (a leftover notification of a forgotten workout must not revive it); otherwise
     * the press is applied and queued.
     */
    static int pressGate(boolean active, boolean suspended, long touchedAt, long now) {
        if (!active) return PRESS_IGNORE;
        if (isStaleAt(touchedAt, now)) return PRESS_END;
        return suspended ? PRESS_IGNORE : PRESS_APPLY;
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

    /**
     * How the rest-end alert goes out (pure, JUnit-tested):
     * <ul>
     *   <li>{@link #ALERT_NONE} while the Spotter watch app is open ({@link GarminLink#watchAppOpen}):
     *       it buzzes on the wrist when its own count reaches zero. A phone notification would reach
     *       the watch a second time through Garmin Connect's smart notifications (a second buzz and
     *       a popup over the watch app as the next set starts), and Garmin Connect is not known to
     *       honour {@code setLocalOnly}. The ongoing notification still turns to overtime.</li>
     *   <li>{@link #ALERT_QUIET} while Spotter is on screen: the in-app cue plays.</li>
     *   <li>{@link #ALERT_LOUD} otherwise: the rest timer's channel for the user's alert mode.</li>
     * </ul>
     */
    static int alertRoute(boolean appVisible, boolean watchAppOpen) {
        if (watchAppOpen) return ALERT_NONE;
        return appVisible ? ALERT_QUIET : ALERT_LOUD;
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
            suspended = false; // focus mode is driving again
            SharedPreferences.Editor e = prefs(ctx)
                .edit()
                .putBoolean(K_ACTIVE, true)
                .putBoolean(K_SUSPENDED, false)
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

    static UpdateResult update(Context ctx, JSONObject snapJson) {
        WorkoutMirror.Snapshot snap = WorkoutSessionJson.snapshot(snapJson);
        if (snap == null) return UpdateResult.IGNORED;
        synchronized (LOCK) {
            ensureLoaded(ctx);
            // e.g. dropped as stale while a focus page stayed open: JS starts it again with its plan
            if (!mirror.active()) return UpdateResult.NO_SESSION;
            if (!mirror.update(snap)) return UpdateResult.IGNORED;
            touchedAt = System.currentTimeMillis();
            suspended = false; // focus mode is driving again
            prefs(ctx)
                .edit()
                .putString(K_SNAP, snapJson.toString())
                .putLong(K_JS_REST_ENDS_AT, restEndOf(snap))
                .putBoolean(K_SUSPENDED, false)
                .apply();
            saveQueue(ctx);
            refreshLocked(ctx, true);
        }
        return UpdateResult.ACCEPTED;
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
            suspended = false;
            prefs(ctx)
                .edit()
                .putBoolean(K_ACTIVE, false)
                .putBoolean(K_SUSPENDED, false)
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
            cancelStaleAlarm(ctx);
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

    /**
     * A rest timer countdown is about to be shown for a rest this session does not show: JS set
     * the rest where the session is not kept in sync (the classic workout view, the "full log")
     * and did not claim it within RestTimerNotifications' grace period. The workout has moved on
     * without the session, so it steps back (suspended, see the class comment) and the countdown
     * becomes the one ongoing notification. Its notification, alert, alarm and service go away,
     * the music buttons are released and the watch shows idle; plan, snapshot and queue stay for
     * the next start() / update().
     *
     * <p>Called by RestTimerNotifications on the main thread, never under its lock. Does nothing
     * when the session has claimed the rest meanwhile or the rest timer rest is gone.
     */
    static void yieldToRestTimer(Context ctx) {
        long idleRv;
        synchronized (LOCK) {
            ensureLoaded(ctx);
            if (!mirror.active() || suspended) return;
            long timer = RestTimerNotifications.activeRestEndsAt(ctx);
            if (timer < 0L) return; // the rest timer rest ended meanwhile
            if (timer > 0L && coversRest(ctx, timer)) return; // claimed by a snapshot meanwhile
            suspended = true;
            idleRv = ++rv;
            SharedPreferences p = prefs(ctx);
            boolean alertShown = p.getBoolean(K_ALERT_SHOWN, false);
            p.edit().putBoolean(K_SUSPENDED, true).putBoolean(K_ALERT_SHOWN, false).putLong(K_RV, rv).apply();
            cancelAlarm(ctx);
            cancel(ctx, WorkoutNotifications.ID_ONGOING);
            if (alertShown) cancel(ctx, WorkoutNotifications.ID_ALERT);
            WorkoutSessionService.stop(ctx);
        }
        WorkoutMedia.release();
        if (garminEnabled(ctx)) GarminLink.get(ctx).onSessionChanged(null, idleRv);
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
        int gate;
        synchronized (LOCK) {
            ensureLoaded(ctx);
            long now = System.currentTimeMillis();
            // Decided before the press touches the session: a press on the leftover notification of a
            // workout nobody touched for 3 h ends it rather than reviving it.
            gate = pressGate(mirror.active(), suspended, touchedAt, now);
            if (gate != PRESS_APPLY) {
                cmd = null;
            } else if (sessionId != null && !sessionId.isEmpty() && !sessionId.equals(mirror.plan().sessionId)) {
                return; // a button of an earlier workout
            } else {
                cmd = mirror.press(c, v, now, source);
                if (cmd == null) return;
                touchedAt = cmd.at;
                saveQueue(ctx);
                refreshLocked(ctx, true);
            }
        }
        if (gate == PRESS_END) stop(ctx);
        if (cmd == null) return;
        List<WorkoutMirror.Command> one = new ArrayList<>(1);
        one.add(cmd);
        WorkoutSessionPlugin.emitCommands(one);
    }

    /** The end-of-rest alarm. */
    static void onAlarm(Context ctx, long endsAt) {
        synchronized (LOCK) {
            ensureLoaded(ctx);
            WorkoutMirror.Snapshot s = mirror.state();
            if (!mirror.active() || suspended || s == null || !WorkoutMirror.REST.equals(s.phase) || s.restEndsAt == null) return;
            long now = System.currentTimeMillis();
            if (now < s.restEndsAt - EARLY_TOLERANCE_MS) {
                armAlarm(ctx, s.restEndsAt); // extended (+30) after this alarm was armed
                return;
            }
            SharedPreferences p = prefs(ctx);
            boolean fresh = now - s.restEndsAt <= STALE_ALERT_MS;
            if (fresh && p.getLong(K_ALERTED, 0L) != s.restEndsAt && !restTimerOwnsCue(ctx)) {
                int route = alertRoute(WorkoutSessionPlugin.isAppVisible() || RestTimerPlugin.isAppVisible(), GarminLink.watchAppOpen(ctx));
                // Recorded either way: this rest end gets one decision, also when the watch app closes later.
                p.edit().putLong(K_ALERTED, s.restEndsAt).putBoolean(K_ALERT_SHOWN, route != ALERT_NONE).apply();
                if (route != ALERT_NONE) postAlert(ctx, frame(now), route == ALERT_LOUD);
            }
            refreshLocked(ctx, true); // overtime: the Skip button goes away
        }
    }

    /**
     * The stale-session alarm: nothing touched the session for {@link #STALE_SESSION_MS}, so
     * refreshLocked drops it (stop()). Touched meanwhile: it re-arms for the new deadline.
     */
    static void onStaleAlarm(Context ctx) {
        synchronized (LOCK) {
            ensureLoaded(ctx);
            staleArmedFor = 0L; // this alarm has gone off
            if (mirror.active()) refreshLocked(ctx, false);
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
     * while Spotter is in the background, Android 12+). Post the notification as a plain one, re-arm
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

    static boolean isStaleAt(long touched, long now) {
        return touched > 0 && now - touched > STALE_SESSION_MS;
    }

    /** When the stale-session alarm goes off for a session last touched at {@code touched} (pure; 0 = never stale, no alarm). */
    static long staleAlarmAt(long touched) {
        return touched > 0 ? touched + STALE_SESSION_MS + STALE_ALARM_SLACK_MS : 0L;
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
        armStaleAlarm(ctx); // also while suspended: a forgotten session ends on its own
        if (suspended) return; // the rest timer shows the workout until focus mode syncs again
        WorkoutNotifications.Frame f = frame(now);
        rv = Math.max(rv + 1, f.state.rev);
        SharedPreferences p = prefs(ctx);
        p.edit().putLong(K_RV, rv).putLong(K_REST_ENDS_AT, restEndOf(f.state)).apply();

        // 0. exactly one ongoing notification: while the session shows the workout, the rest timer's
        // countdown stays hidden (RestTimerNotifications.render() checks isOpen() too). A rest set
        // outside focus mode makes the session step back instead (yieldToRestTimer).
        cancel(ctx, RestTimerNotifications.ID_COUNTDOWN);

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
            if (!mirror.active() || suspended) return null;
            return WorkoutNotifications.ongoing(ctx, frame(System.currentTimeMillis()), accent(ctx), true);
        }
    }

    /** The current watch state message (Garmin 'hello' / heartbeat). */
    static java.util.Map<String, Object> watchState(Context ctx) {
        synchronized (LOCK) {
            ensureLoaded(ctx);
            long now = System.currentTimeMillis();
            if (!mirror.active() || suspended) return WorkoutWatch.idle(now, rv);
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

    private static void postAlert(Context ctx, WorkoutNotifications.Frame f, boolean loud) {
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

    private static PendingIntent staleIntent(Context ctx, int flags) {
        Intent i = new Intent(ctx, WorkoutSessionReceiver.class).setAction(WorkoutSessionReceiver.ACTION_STALE);
        return PendingIntent.getBroadcast(ctx, REQ_STALE, i, PendingIntent.FLAG_IMMUTABLE | flags);
    }

    /**
     * The stale-session alarm for the current touchedAt (inexact, no exact-alarm permission needed;
     * replaces the previous one). Re-armed only when touchedAt moved. Under LOCK.
     */
    private static void armStaleAlarm(Context ctx) {
        if (touchedAt == staleArmedFor) return;
        long at = staleAlarmAt(touchedAt);
        if (at <= 0L) return;
        AlarmManager am = (AlarmManager) ctx.getSystemService(Context.ALARM_SERVICE);
        if (am == null) return;
        try {
            am.setAndAllowWhileIdle(AlarmManager.RTC_WAKEUP, at, staleIntent(ctx, PendingIntent.FLAG_UPDATE_CURRENT));
            staleArmedFor = touchedAt;
        } catch (RuntimeException ignored) {
            // e.g. the per-app alarm limit: the next trigger still drops a stale session
        }
    }

    private static void cancelStaleAlarm(Context ctx) {
        staleArmedFor = 0L;
        PendingIntent pi = staleIntent(ctx, PendingIntent.FLAG_NO_CREATE);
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
