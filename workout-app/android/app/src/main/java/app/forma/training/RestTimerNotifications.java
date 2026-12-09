package app.forma.training;

import android.Manifest;
import android.annotation.SuppressLint;
import android.app.AlarmManager;
import android.app.Notification;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.content.ContentResolver;
import android.content.Context;
import android.content.Intent;
import android.content.SharedPreferences;
import android.content.pm.PackageManager;
import android.graphics.Color;
import android.media.AudioAttributes;
import android.media.AudioManager;
import android.media.RingtoneManager;
import android.net.Uri;
import android.os.Build;
import android.os.Handler;
import android.os.Looper;
import android.os.VibrationAttributes;
import android.os.VibrationEffect;
import android.os.Vibrator;
import android.os.VibratorManager;
import androidx.annotation.NonNull;
import androidx.annotation.Nullable;
import androidx.core.app.AlarmManagerCompat;
import androidx.core.app.NotificationChannelCompat;
import androidx.core.app.NotificationCompat;
import androidx.core.app.NotificationManagerCompat;
import androidx.core.content.ContextCompat;
import com.getcapacitor.JSObject;
import java.util.Iterator;
import java.util.Locale;
import org.json.JSONException;
import org.json.JSONObject;

/**
 * Native half of the Spotter rest timer (docs/research/android-timer.md, sideload variant).
 *
 * <p>Owns the persisted timer state (SharedPreferences), the ongoing countdown notification
 * (system-rendered chronometer, so no per-second updates), the "rest over" alert notification
 * and the AlarmManager alarm that ends the rest while the app is backgrounded or dead.
 *
 * <p>All user-visible text (title, body, button labels, "rest over", channel names) comes from JS,
 * because the in-app language can differ from the system language. English fallbacks are used
 * only until JS has pushed its strings once.
 *
 * <p>Every mutation goes through {@link #LOCK}: plugin calls arrive on Capacitor's plugin
 * thread, notification actions and the alarm arrive on the main thread.
 */
final class RestTimerNotifications {

    private RestTimerNotifications() {}

    // ---- Notification ids and channels -----------------------------------------------------
    static final int ID_COUNTDOWN = 7301;
    static final int ID_FINISHED = 7302;

    static final String CH_COUNTDOWN = "forma_rest_countdown";
    // The channels with a sound are versioned: a channel keeps its sound URI forever, and v1 froze
    // it as a numeric resource id that a later build can repoint (see doneSound()).
    static final String CH_DONE = "forma_rest_done_v2";
    static final String CH_DONE_SOUND = "forma_rest_done_sound_v2";
    static final String CH_DONE_ALARM = "forma_rest_done_alarm_v2";
    static final String CH_DONE_VIBRATE = "forma_rest_done_vibrate";
    static final String CH_DONE_SILENT = "forma_rest_done_silent";
    /** v1 ids of the versioned channels; deleted once per process if an older build created them. */
    private static final String[] LEGACY_CHANNELS = { "forma_rest_done", "forma_rest_done_sound", "forma_rest_done_alarm" };

    // ---- Explicit broadcasts handled by RestTimerReceiver -------------------------------------
    static final String ACTION_ALARM = "app.forma.training.resttimer.ALARM";
    static final String ACTION_MINUS = "app.forma.training.resttimer.MINUS";
    static final String ACTION_PLUS = "app.forma.training.resttimer.PLUS";
    static final String ACTION_SKIP = "app.forma.training.resttimer.SKIP";
    static final String ACTION_DISMISSED = "app.forma.training.resttimer.DISMISSED";
    /** Same value as AlarmManager.ACTION_SCHEDULE_EXACT_ALARM_PERMISSION_STATE_CHANGED (API 31). */
    static final String ACTION_EXACT_ALARM_PERMISSION_CHANGED =
        "android.app.action.SCHEDULE_EXACT_ALARM_PERMISSION_STATE_CHANGED";
    static final String EXTRA_SESSION = "sessionId";

    private static final int REQ_ALARM = 7310;
    private static final int REQ_MINUS = 7311;
    private static final int REQ_PLUS = 7312;
    private static final int REQ_SKIP = 7313;
    private static final int REQ_DISMISSED = 7314;
    private static final int REQ_OPEN = 7315;
    private static final int REQ_OPEN_FINISHED = 7316;

    // ---- Alert modes (resolved in JS from the in-app settings) --------------------------------
    /** Notification sound + vibration on the notification stream; follows ringer mode. */
    static final String MODE_STANDARD = "standard";
    /** Notification sound, no vibration; follows ringer mode ("vibration" toggled off in-app). */
    static final String MODE_SOUND = "sound";
    /** Sound on the ALARM stream (plays in silent ringer mode) + alarm-usage vibration. Opt-in. */
    static final String MODE_ALARM = "alarm";
    /** No sound, alarm-usage vibration that also works in silent ringer mode. Opt-in. */
    static final String MODE_VIBRATE = "vibrate";
    /** Heads-up only: no sound, no vibration (sound and vibration both toggled off in-app). */
    static final String MODE_SILENT = "silent";

    /** Direction A "live state" yellow (day-B / focus token); JS may override with accentColor. */
    private static final int DEFAULT_ACCENT = 0xFFF6D236;
    private static final long[] VIBRATION = {0L, 350L, 150L, 350L, 150L, 600L};
    /** The countdown auto-cancels this long after endsAt, in case the end alarm never runs. */
    private static final long COUNTDOWN_GRACE_MS = 10L * 60_000L;
    /**
     * A paused countdown needs a timeout of its own: on Android 8-14 an update without one keeps the
     * running countdown's pending timeout, which then removes the paused notification (and, through
     * its deleteIntent, marks it dismissed). A positive timeout replaces the pending one.
     */
    private static final long PAUSED_TIMEOUT_MS = 12L * 60L * 60_000L;
    private static final long FINISHED_TIMEOUT_MS = 5L * 60_000L;
    /** An alarm delivered earlier than endsAt - this is treated as stale and re-armed. */
    private static final long EARLY_TOLERANCE_MS = 1_000L;
    /** A rest that ended longer ago than this is finalized silently (no "rest over" alert). */
    private static final long STALE_FINISH_MS = 60_000L;
    private static final String RAW_SOUND_NAME = "rest_done"; // optional res/raw/rest_done.(ogg|wav)

    private static final String PREFS = "forma_rest_timer";
    private static final Object LOCK = new Object();
    /** Guarded by LOCK. */
    private static boolean restoredThisProcess;
    /** Guarded by LOCK. */
    private static boolean legacyChannelsChecked;

    // =========================================================================================
    // State
    // =========================================================================================

    static final class State {
        boolean active;
        long endsAt;
        int pausedLeftSec = -1;
        int totalSec;
        String title = "";
        String body = "";
        String alertMode = MODE_STANDARD;
        /** Direct alarm-usage vibration in MODE_ALARM (the in-app "vibration" toggle). */
        boolean vibrate = true;
        int stepSec = 15;
        int accent = DEFAULT_ACCENT;
        /** Localized UI strings from JS (see RestTimerStrings in src/native/restTimer.ts). */
        JSONObject strings = new JSONObject();
        long sessionId;
        long version;
        String lastAction;
        String lastSource;
        long lastActionAt;
        long finishedAt;
        boolean dismissed;
        boolean exactAlarm;

        boolean paused() {
            return active && pausedLeftSec > 0;
        }

        boolean running() {
            return active && pausedLeftSec <= 0;
        }

        void mark(String action, String source) {
            version++;
            lastAction = action;
            lastSource = source;
            lastActionAt = System.currentTimeMillis();
        }

        String str(String key, String fallback) {
            Object v = strings.opt(key);
            return v instanceof String && !((String) v).isEmpty() ? (String) v : fallback;
        }

        JSObject toJs(Context ctx) {
            long now = System.currentTimeMillis();
            JSObject o = new JSObject();
            o.put("active", active);
            o.put("running", running());
            o.put("paused", paused());
            o.put("endsAt", running() ? (Object) endsAt : JSONObject.NULL);
            o.put("remainingMs", running() ? (Object) (endsAt - now) : JSONObject.NULL);
            o.put("pausedLeftSec", paused() ? (Object) pausedLeftSec : JSONObject.NULL);
            o.put("totalSec", totalSec);
            o.put("title", title);
            o.put("body", body);
            o.put("alertMode", alertMode);
            o.put("vibrate", vibrate);
            o.put("stepSec", stepSec);
            o.put("sessionId", sessionId);
            o.put("version", version);
            o.put("lastAction", lastAction != null ? (Object) lastAction : JSONObject.NULL);
            o.put("lastActionSource", lastSource != null ? (Object) lastSource : JSONObject.NULL);
            o.put("lastActionAt", lastActionAt > 0 ? (Object) lastActionAt : JSONObject.NULL);
            o.put("finishedAt", finishedAt > 0 ? (Object) finishedAt : JSONObject.NULL);
            o.put("dismissed", dismissed);
            o.put("exactAlarm", exactAlarm);
            o.put("notificationsEnabled", canPost(ctx));
            return o;
        }
    }

    /** Optional fields of a JS start()/update() call; null means "leave unchanged". */
    static final class Patch {
        @Nullable Long endsAt;
        @Nullable Integer totalSec;
        @Nullable String title;
        @Nullable String body;
        boolean pausedSet;
        @Nullable Integer pausedLeftSec;
        @Nullable String alertMode;
        @Nullable Boolean vibrate;
        @Nullable Integer stepSec;
        @Nullable String accentColor;
        @Nullable JSONObject strings;
    }

    private static SharedPreferences prefs(Context ctx) {
        return ctx.getApplicationContext().getSharedPreferences(PREFS, Context.MODE_PRIVATE);
    }

    static State load(Context ctx) {
        SharedPreferences p = prefs(ctx);
        State s = new State();
        s.active = p.getBoolean("active", false);
        s.endsAt = p.getLong("endsAt", 0L);
        s.pausedLeftSec = p.getInt("pausedLeftSec", -1);
        s.totalSec = p.getInt("totalSec", 0);
        s.title = p.getString("title", "");
        s.body = p.getString("body", "");
        s.alertMode = normalizeMode(p.getString("alertMode", MODE_STANDARD));
        s.vibrate = p.getBoolean("vibrate", true);
        s.stepSec = p.getInt("stepSec", 15);
        s.accent = p.getInt("accent", DEFAULT_ACCENT);
        s.strings = parseJson(p.getString("strings", null));
        s.sessionId = p.getLong("sessionId", 0L);
        s.version = p.getLong("version", 0L);
        s.lastAction = p.getString("lastAction", null);
        s.lastSource = p.getString("lastSource", null);
        s.lastActionAt = p.getLong("lastActionAt", 0L);
        s.finishedAt = p.getLong("finishedAt", 0L);
        s.dismissed = p.getBoolean("dismissed", false);
        s.exactAlarm = p.getBoolean("exactAlarm", false);
        return s;
    }

    private static void save(Context ctx, State s) {
        prefs(ctx)
            .edit()
            .putBoolean("active", s.active)
            .putLong("endsAt", s.endsAt)
            .putInt("pausedLeftSec", s.pausedLeftSec)
            .putInt("totalSec", s.totalSec)
            .putString("title", s.title)
            .putString("body", s.body)
            .putString("alertMode", s.alertMode)
            .putBoolean("vibrate", s.vibrate)
            .putInt("stepSec", s.stepSec)
            .putInt("accent", s.accent)
            .putString("strings", s.strings.toString())
            .putLong("sessionId", s.sessionId)
            .putLong("version", s.version)
            .putString("lastAction", s.lastAction)
            .putString("lastSource", s.lastSource)
            .putLong("lastActionAt", s.lastActionAt)
            .putLong("finishedAt", s.finishedAt)
            .putBoolean("dismissed", s.dismissed)
            .putBoolean("exactAlarm", s.exactAlarm)
            .apply(); // in-memory immediately; flushed before a receiver/process finishes
    }

    private static void applyPatch(State s, Patch p) {
        if (p.endsAt != null) s.endsAt = p.endsAt;
        if (p.totalSec != null && p.totalSec > 0) s.totalSec = p.totalSec;
        if (p.title != null) s.title = p.title;
        if (p.body != null) s.body = p.body;
        if (p.pausedSet) s.pausedLeftSec = (p.pausedLeftSec != null && p.pausedLeftSec > 0) ? p.pausedLeftSec : -1;
        if (p.alertMode != null) s.alertMode = normalizeMode(p.alertMode);
        if (p.vibrate != null) s.vibrate = p.vibrate;
        if (p.stepSec != null && p.stepSec > 0) s.stepSec = p.stepSec;
        if (p.accentColor != null) s.accent = parseColor(p.accentColor, s.accent);
        JSONObject str = p.strings;
        if (str != null) {
            // Merge: keys that JS leaves out keep their previous value.
            Iterator<String> keys = str.keys();
            while (keys.hasNext()) {
                String k = keys.next();
                Object v = str.opt(k);
                if (!(v instanceof String)) continue;
                try {
                    s.strings.put(k, v);
                } catch (JSONException ignored) {
                    // only thrown for a null key or a non-finite number; neither can happen here
                }
            }
        }
    }

    // =========================================================================================
    // JS-originated operations (called from RestTimerPlugin on the plugin thread)
    // =========================================================================================

    static State start(Context ctx, Patch p) {
        synchronized (LOCK) {
            State s = load(ctx);
            s.active = true;
            s.pausedLeftSec = -1;
            s.dismissed = false;
            s.finishedAt = 0L;
            s.sessionId = s.sessionId + 1;
            applyPatch(s, p);
            s.mark("start", "js");
            NotificationManagerCompat.from(ctx).cancel(ID_FINISHED); // stale "rest over" from the last set
            render(ctx, s, true);
            save(ctx, s);
            return s;
        }
    }

    static State update(Context ctx, Patch p) {
        synchronized (LOCK) {
            State s = load(ctx);
            if (!s.active) return s; // e.g. Skip was tapped in the shade a moment earlier: JS adopts
            applyPatch(s, p);
            s.mark("update", "js");
            render(ctx, s, true);
            save(ctx, s);
            return s;
        }
    }

    /**
     * @param finished     the in-app ticker reached zero (rather than the user cancelling)
     * @param finishedAtJs when JS saw the end (epoch ms); null = now
     */
    static State stop(Context ctx, boolean finished, boolean clearFinished, @Nullable Long finishedAtJs) {
        synchronized (LOCK) {
            State s = load(ctx);
            long now = System.currentTimeMillis();
            NotificationManagerCompat nm = NotificationManagerCompat.from(ctx);
            if (finished && s.running()) {
                // The JS ticker reached zero before the alarm. JS keeps running for a few seconds after
                // the app leaves the screen, so finish exactly like the alarm would: if Spotter is not
                // visible, the system "rest over" alert is the cue.
                long at = finishedAtJs != null && finishedAtJs > 0 ? Math.min(finishedAtJs, now) : now;
                State out = finishLocked(ctx, s, at, "js", now - at <= STALE_FINISH_MS);
                if (clearFinished) nm.cancel(ID_FINISHED);
                return out;
            }
            boolean wasActive = s.active;
            s.active = false;
            s.pausedLeftSec = -1;
            if (finished && wasActive) s.finishedAt = now;
            s.mark(finished ? "finished" : "stop", "js");
            s.exactAlarm = false;
            cancelAlarm(ctx);
            nm.cancel(ID_COUNTDOWN);
            if (clearFinished) nm.cancel(ID_FINISHED);
            save(ctx, s);
            return s;
        }
    }

    /** Removes a "rest over" notification that is still showing (the user is back in the app). */
    static void dismissFinished(Context ctx) {
        NotificationManagerCompat.from(ctx).cancel(ID_FINISHED);
    }

    /** Current state; a running timer whose end already passed is finalized first. */
    static State snapshot(Context ctx) {
        synchronized (LOCK) {
            State s = load(ctx);
            long now = System.currentTimeMillis();
            if (s.running() && now >= s.endsAt) {
                // E.g. after a force-stop the alarm is gone. A long-overdue rest is finalized at its real
                // end time without an alert, so neither the shade nor the in-app cue rings late.
                boolean fresh = now - s.endsAt <= STALE_FINISH_MS;
                return finishLocked(ctx, s, fresh ? now : s.endsAt, "native", fresh);
            }
            return s;
        }
    }

    static void rescheduleIfRunning(Context ctx) {
        synchronized (LOCK) {
            State s = load(ctx);
            if (!s.running()) return;
            s.exactAlarm = scheduleAlarm(ctx, s);
            save(ctx, s);
        }
    }

    /**
     * Re-renders the current rest: re-arms the end alarm (exact if now allowed) and re-posts the
     * countdown, e.g. once POST_NOTIFICATIONS is granted (the first rest starts before the prompt,
     * so its post() was a no-op). Idempotent: FLAG_UPDATE_CURRENT replaces a live alarm, the
     * countdown updates quietly (onlyAlertOnce), and a swiped-away countdown stays away. An overdue
     * rest is left to snapshot(), which finalizes it with the right alert policy.
     */
    static void refresh(Context ctx) {
        synchronized (LOCK) {
            State s = load(ctx);
            if (!s.active || (s.running() && System.currentTimeMillis() >= s.endsAt)) return;
            render(ctx, s);
            save(ctx, s);
        }
    }

    /**
     * Called when the plugin loads; acts once per process. A force-stop (also an OEM "swipe away =
     * force stop", or revoking "Alarms &amp; reminders" on Android 12) removes the alarm and the
     * countdown but keeps the prefs, so getState() would report a healthy rest and JS would push
     * nothing: re-arm it here.
     */
    static void restoreOnce(Context ctx) {
        synchronized (LOCK) {
            if (restoredThisProcess) return;
            restoredThisProcess = true;
            refresh(ctx);
        }
    }

    static boolean canScheduleExact(Context ctx) {
        AlarmManager am = ContextCompat.getSystemService(ctx, AlarmManager.class);
        return am != null && AlarmManagerCompat.canScheduleExactAlarms(am);
    }

    // =========================================================================================
    // Native-originated operations (RestTimerReceiver, main thread)
    // =========================================================================================

    static void onAlarm(Context ctx, long sessionId) {
        State done;
        synchronized (LOCK) {
            State s = load(ctx);
            if (!s.running() || (sessionId >= 0 && s.sessionId != sessionId)) return; // stale alarm
            long now = System.currentTimeMillis();
            if (now < s.endsAt - EARLY_TOLERANCE_MS) {
                // endsAt moved later (+15s) after this alarm was armed: re-arm for the new end.
                s.exactAlarm = scheduleAlarm(ctx, s);
                save(ctx, s);
                return;
            }
            done = finishLocked(ctx, s, now, "native", true);
        }
        RestTimerPlugin.emitAction("finished", done, ctx);
    }

    /** After a reboot the alarm and the notification are gone: re-arm a rest that is still running. */
    static void onBoot(Context ctx) {
        synchronized (LOCK) {
            State s = load(ctx);
            if (!s.active) return;
            long now = System.currentTimeMillis();
            if (s.running() && now >= s.endsAt) {
                finishLocked(ctx, s, s.endsAt, "native", false); // ended while the phone was off: no alert
                return;
            }
            render(ctx, s);
            save(ctx, s);
        }
    }

    /** direction: -1 for "−15s", +1 for "+15s". */
    static void adjust(Context ctx, long sessionId, int direction) {
        String action = direction < 0 ? "minus" : "plus";
        State out;
        synchronized (LOCK) {
            State s = load(ctx);
            if (!s.active || s.sessionId != sessionId) return;
            int delta = direction * (s.stepSec > 0 ? s.stepSec : 15);
            long now = System.currentTimeMillis();
            if (s.paused()) {
                int left = Math.max(1, s.pausedLeftSec + delta);
                s.totalSec = Math.max(s.totalSec + delta, left);
                s.pausedLeftSec = left;
                s.mark(action, "native");
                render(ctx, s);
            } else {
                long leftMs = (s.endsAt - now) + delta * 1000L;
                if (leftMs <= 500L) {
                    // Mirrors timerStore.adjust(): shortening past zero ends the rest with no alert.
                    s.active = false;
                    s.pausedLeftSec = -1;
                    s.exactAlarm = false;
                    s.mark(action, "native");
                    cancelAlarm(ctx);
                    NotificationManagerCompat.from(ctx).cancel(ID_COUNTDOWN);
                } else {
                    s.endsAt = now + leftMs;
                    s.totalSec = Math.max(s.totalSec + delta, (int) Math.ceil(leftMs / 1000.0));
                    s.mark(action, "native");
                    render(ctx, s);
                }
            }
            save(ctx, s);
            out = s;
        }
        RestTimerPlugin.emitAction(action, out, ctx);
    }

    static void skip(Context ctx, long sessionId) {
        State out;
        synchronized (LOCK) {
            State s = load(ctx);
            if (!s.active || s.sessionId != sessionId) return;
            s.active = false;
            s.pausedLeftSec = -1;
            s.exactAlarm = false;
            s.mark("skip", "native");
            cancelAlarm(ctx);
            NotificationManagerCompat.from(ctx).cancel(ID_COUNTDOWN);
            save(ctx, s);
            out = s;
        }
        RestTimerPlugin.emitAction("skip", out, ctx);
    }

    /** User swiped the countdown away (possible since Android 14). The end alarm stays armed. */
    static void onDismissed(Context ctx, long sessionId) {
        State out;
        synchronized (LOCK) {
            State s = load(ctx);
            if (!s.active || s.sessionId != sessionId) return;
            s.dismissed = true; // do not re-post this session's countdown (Live Update guideline)
            save(ctx, s);
            out = s;
        }
        RestTimerPlugin.emitAction("dismissed", out, ctx);
    }

    /**
     * Ends a running rest. While the activity is visible (resumed, until onStop) the web UI plays the
     * in-app cue (it gets the event or the stop() result); otherwise the system alert is the cue, if
     * {@code alertAllowed}.
     */
    private static State finishLocked(Context ctx, State s, long finishedAt, String source, boolean alertAllowed) {
        s.active = false;
        s.pausedLeftSec = -1;
        s.finishedAt = finishedAt;
        s.exactAlarm = false;
        s.mark("finished", source);
        cancelAlarm(ctx);
        NotificationManagerCompat.from(ctx).cancel(ID_COUNTDOWN);
        // A rest the workout session shows gets the session's own alert (WorkoutSession): one "rest over" cue.
        if (alertAllowed && !RestTimerPlugin.isAppVisible() && !WorkoutSession.coversRest(ctx, s.endsAt)) alert(ctx, s);
        save(ctx, s);
        return s;
    }

    // =========================================================================================
    // Rendering: countdown notification + end alarm
    // =========================================================================================

    private static void render(Context ctx, State s) {
        render(ctx, s, false);
    }

    /**
     * Exactly one ongoing notification: while a workout session shows the workout
     * ({@link WorkoutSession#isOpen}), the countdown stays hidden; the timer state and its end
     * alarm keep running (JS still gets "finished", and a rest the session does not show still
     * gets this timer's own "rest over").
     *
     * @param fromJs a JS start / update. While a session shows the workout, the rest is given a
     *               moment for the session's next snapshot to claim it (JS sends the two calls in
     *               either order). A rest still unclaimed after that was set outside focus mode
     *               (the classic workout view): the session steps back and the countdown shows
     *               ({@link #deferredCountdown}).
     */
    private static void render(Context ctx, State s, boolean fromJs) {
        if (!s.active) {
            cancelAlarm(ctx);
            NotificationManagerCompat.from(ctx).cancel(ID_COUNTDOWN);
            s.exactAlarm = false;
            return;
        }
        if (s.paused()) {
            cancelAlarm(ctx);
            s.exactAlarm = false;
        } else {
            s.exactAlarm = scheduleAlarm(ctx, s);
        }
        main.removeCallbacks(deferredCountdown);
        if (WorkoutSession.coversRest(ctx, s.running() ? s.endsAt : 0L)) {
            // The workout session's notification shows this rest.
            NotificationManagerCompat.from(ctx).cancel(ID_COUNTDOWN);
        } else if (WorkoutSession.isOpen(ctx)) {
            // The session's notification is the ongoing one; a rest JS just set gets the claim window.
            NotificationManagerCompat.from(ctx).cancel(ID_COUNTDOWN);
            if (fromJs && !s.dismissed) {
                deferredCtx = ctx.getApplicationContext();
                main.postDelayed(deferredCountdown, SESSION_CLAIM_MS);
            }
        } else if (!s.dismissed) {
            post(ctx, ID_COUNTDOWN, buildCountdown(ctx, s));
        }
    }

    /** How long a JS-set rest waits for an open workout session to claim it. */
    private static final long SESSION_CLAIM_MS = 1_500L;
    private static final Handler main = new Handler(Looper.getMainLooper());
    private static volatile Context deferredCtx;

    /**
     * The claim window of a JS-set rest is over (main thread). Unless the rest ended, was swiped
     * away or the session claimed it meanwhile, it was set outside focus mode: the workout session
     * steps back (its notification and buttons would show, and act on, a workout that has moved
     * on) and this countdown becomes the one ongoing notification. WorkoutSession's lock may take
     * this one, so the session is asked between two holds of it, never under it.
     */
    private static final Runnable deferredCountdown = () -> {
        Context ctx = deferredCtx;
        if (ctx == null) return;
        synchronized (LOCK) {
            if (!countdownDue(ctx, load(ctx))) return;
        }
        WorkoutSession.yieldToRestTimer(ctx);
        synchronized (LOCK) {
            State s = load(ctx);
            // claimed meanwhile, or a session still shows the workout: stay hidden
            if (!countdownDue(ctx, s) || WorkoutSession.isOpen(ctx)) return;
            post(ctx, ID_COUNTDOWN, buildCountdown(ctx, s));
        }
    };

    /** Under LOCK: an active, not swiped-away rest that is not finishing and no session shows. */
    private static boolean countdownDue(Context ctx, State s) {
        if (!s.active || s.dismissed) return false;
        if (s.running() && System.currentTimeMillis() >= s.endsAt) return false; // finishing: snapshot() / the alarm decide
        return !WorkoutSession.coversRest(ctx, s.running() ? s.endsAt : 0L);
    }

    // =========================================================================================
    // Read by the workout session (lock-free prefs reads; WorkoutSession's lock may be held)
    // =========================================================================================

    /** End of the running rest, epoch ms; 0 when no rest runs (none, paused or over). */
    static long runningRestEndsAt(Context ctx) {
        long a = activeRestEndsAt(ctx);
        return a > 0L ? a : 0L;
    }

    /** End of the running rest, epoch ms; 0 for a paused rest; -1 when no rest is active. */
    static long activeRestEndsAt(Context ctx) {
        try {
            SharedPreferences p = prefs(ctx);
            if (!p.getBoolean("active", false)) return -1L;
            if (p.getInt("pausedLeftSec", -1) > 0) return 0L;
            long endsAt = p.getLong("endsAt", 0L);
            return endsAt > 0L ? endsAt : -1L;
        } catch (RuntimeException e) {
            return -1L;
        }
    }

    private static Notification buildCountdown(Context ctx, State s) {
        ensureChannel(ctx, CH_COUNTDOWN, s);
        int step = s.stepSec > 0 ? s.stepSec : 15;
        NotificationCompat.Builder b = new NotificationCompat.Builder(ctx, CH_COUNTDOWN)
            .setSmallIcon(R.drawable.ic_stat_forma)
            .setColor(s.accent)
            .setContentTitle(s.title)
            .setCategory(NotificationCompat.CATEGORY_ALARM) // platform docs: "alarm or timer"
            .setPriority(NotificationCompat.PRIORITY_LOW) // API 24-25; channel importance on 26+
            .setVisibility(NotificationCompat.VISIBILITY_PUBLIC)
            .setOngoing(true)
            .setOnlyAlertOnce(true)
            .setAutoCancel(false)
            .setRequestPromotedOngoing(true) // Android 16 Live Update; harmless extra elsewhere
            .setContentIntent(openApp(ctx, REQ_OPEN))
            .setDeleteIntent(broadcast(ctx, ACTION_DISMISSED, REQ_DISMISSED, s.sessionId))
            .addAction(0, s.str("minus", "−" + step + "s"), broadcast(ctx, ACTION_MINUS, REQ_MINUS, s.sessionId))
            .addAction(0, s.str("plus", "+" + step + "s"), broadcast(ctx, ACTION_PLUS, REQ_PLUS, s.sessionId))
            .addAction(0, s.str("skip", "Skip"), broadcast(ctx, ACTION_SKIP, REQ_SKIP, s.sessionId));
        if (s.body != null && !s.body.isEmpty()) b.setContentText(s.body);
        if (s.paused()) {
            // No chronometer while paused; the status-bar chip shows the frozen time instead.
            b.setShowWhen(false)
                .setUsesChronometer(false)
                .setTimeoutAfter(PAUSED_TIMEOUT_MS)
                .setShortCriticalText(clock(s.pausedLeftSec));
        } else {
            long remaining = Math.max(0L, s.endsAt - System.currentTimeMillis());
            b.setWhen(s.endsAt)
                .setShowWhen(true)
                .setUsesChronometer(true)
                .setChronometerCountDown(true) // API 24+ (= minSdk); counts below zero as "−0:05"
                .setTimeoutAfter(remaining + COUNTDOWN_GRACE_MS);
            // Deliberately no setShortCriticalText(): it outranks the live chronometer in the chip.
        }
        return b.build();
    }

    private static Notification buildFinished(Context ctx, State s, String channelId) {
        NotificationCompat.Builder b = new NotificationCompat.Builder(ctx, channelId)
            .setSmallIcon(R.drawable.ic_stat_forma)
            .setColor(s.accent)
            .setContentTitle(s.str("finishedTitle", "Rest over"))
            .setContentText(s.str("finishedBody", s.title))
            .setCategory(NotificationCompat.CATEGORY_ALARM)
            .setPriority(NotificationCompat.PRIORITY_HIGH)
            .setVisibility(NotificationCompat.VISIBILITY_PUBLIC)
            .setAutoCancel(true)
            .setWhen(s.finishedAt > 0 ? s.finishedAt : System.currentTimeMillis())
            .setShowWhen(true)
            .setContentIntent(openApp(ctx, REQ_OPEN_FINISHED))
            .setTimeoutAfter(FINISHED_TIMEOUT_MS);
        if (Build.VERSION.SDK_INT < 26) { // pre-channel devices: alert settings live on the notification
            if (MODE_STANDARD.equals(s.alertMode)) {
                b.setSound(doneSound(ctx)).setVibrate(VIBRATION);
            } else if (MODE_SOUND.equals(s.alertMode)) {
                b.setSound(doneSound(ctx));
            } else if (MODE_ALARM.equals(s.alertMode)) {
                b.setSound(doneSound(ctx), AudioManager.STREAM_ALARM);
            } else {
                // Vibrate-only and silent: Android 7 demotes a notification with neither sound nor
                // vibration to low importance (no banner). A one-element pattern counts as "noisy"
                // but is never played (the platform only vibrates patterns longer than one entry).
                b.setVibrate(new long[] { 0L });
            }
        }
        return b.build();
    }

    private static void alert(Context ctx, State s) {
        String channel = doneChannelFor(s.alertMode);
        ensureChannel(ctx, channel, s);
        post(ctx, ID_FINISHED, buildFinished(ctx, s, channel));
        // The notification path never vibrates in SILENT ringer mode, so the opt-in modes vibrate
        // directly with USAGE_ALARM (still honouring DND and a blocked channel).
        boolean direct = MODE_VIBRATE.equals(s.alertMode) || (MODE_ALARM.equals(s.alertMode) && s.vibrate);
        if (direct && alarmInterruptionAllowed(ctx, channel)) {
            vibrateAsAlarm(ctx);
        }
    }

    // =========================================================================================
    // Shared with the workout session's rest-end alert (WorkoutSession / WorkoutNotifications)
    // =========================================================================================

    /** The "rest over" channel of the current alert mode, created / renamed like the timer's own. */
    static String alertChannel(Context ctx) {
        synchronized (LOCK) {
            State s = load(ctx);
            String channel = doneChannelFor(s.alertMode);
            ensureChannel(ctx, channel, s);
            return channel;
        }
    }

    /** API 24-25 (no channels): sound / vibration on the notification itself, as buildFinished() does. */
    @SuppressWarnings("deprecation")
    static void applyLegacyAlert(Context ctx, Notification.Builder b) {
        State s = load(ctx);
        if (MODE_STANDARD.equals(s.alertMode)) {
            b.setSound(doneSound(ctx), attrs(AudioAttributes.USAGE_NOTIFICATION)).setVibrate(VIBRATION);
        } else if (MODE_SOUND.equals(s.alertMode)) {
            b.setSound(doneSound(ctx), attrs(AudioAttributes.USAGE_NOTIFICATION));
        } else if (MODE_ALARM.equals(s.alertMode)) {
            b.setSound(doneSound(ctx), attrs(AudioAttributes.USAGE_ALARM));
        } else {
            b.setVibrate(new long[] { 0L }); // keeps the heads-up banner (see buildFinished())
        }
    }

    /** The opt-in modes vibrate directly with alarm usage (as alert() does for the timer's own alert). */
    static void vibrateIfDirect(Context ctx, String channel) {
        State s = load(ctx);
        boolean direct = MODE_VIBRATE.equals(s.alertMode) || (MODE_ALARM.equals(s.alertMode) && s.vibrate);
        if (direct && alarmInterruptionAllowed(ctx, channel)) vibrateAsAlarm(ctx);
    }

    // =========================================================================================
    // Channels, sound, vibration
    // =========================================================================================

    private static String doneChannelFor(String mode) {
        if (MODE_SOUND.equals(mode)) return CH_DONE_SOUND;
        if (MODE_ALARM.equals(mode)) return CH_DONE_ALARM;
        if (MODE_VIBRATE.equals(mode)) return CH_DONE_VIBRATE;
        if (MODE_SILENT.equals(mode)) return CH_DONE_SILENT;
        return CH_DONE;
    }

    /**
     * Idempotent; re-creating an existing channel only updates its name/description (so a language
     * switch in the app renames the channels). Sound and vibration are frozen at first creation.
     * Called under LOCK.
     */
    private static void ensureChannel(Context ctx, String id, State s) {
        NotificationManagerCompat nm = NotificationManagerCompat.from(ctx);
        if (!legacyChannelsChecked) {
            legacyChannelsChecked = true;
            for (String legacy : LEGACY_CHANNELS) {
                if (nm.getNotificationChannelCompat(legacy) != null) nm.deleteNotificationChannel(legacy); // null below 26
            }
        }
        NotificationChannelCompat.Builder b;
        switch (id) {
            case CH_COUNTDOWN:
                b = new NotificationChannelCompat.Builder(id, NotificationManagerCompat.IMPORTANCE_LOW)
                    .setName(s.str("channelCountdown", "Rest timer"))
                    .setDescription(s.str("channelCountdownDesc", "Live countdown while you rest"))
                    .setShowBadge(false)
                    .setSound(null, null)
                    .setVibrationEnabled(false);
                break;
            case CH_DONE_SOUND:
                b = new NotificationChannelCompat.Builder(id, NotificationManagerCompat.IMPORTANCE_HIGH)
                    .setName(s.str("channelDoneSound", "Rest finished (sound only)"))
                    .setDescription(s.str("channelDoneSoundDesc", "Sound when rest ends, no vibration; follows the ringer mode"))
                    .setSound(doneSound(ctx), attrs(AudioAttributes.USAGE_NOTIFICATION))
                    .setVibrationEnabled(false);
                break;
            case CH_DONE_ALARM:
                b = new NotificationChannelCompat.Builder(id, NotificationManagerCompat.IMPORTANCE_HIGH)
                    .setName(s.str("channelDoneAlarm", "Rest finished (rings on silent)"))
                    .setDescription(s.str("channelDoneAlarmDesc", "Uses the alarm volume, so it sounds even when the phone is on silent"))
                    .setSound(doneSound(ctx), attrs(AudioAttributes.USAGE_ALARM))
                    .setVibrationEnabled(false); // vibration is played directly (see alert())
                break;
            case CH_DONE_VIBRATE:
                b = new NotificationChannelCompat.Builder(id, NotificationManagerCompat.IMPORTANCE_HIGH)
                    .setName(s.str("channelDoneVibrate", "Rest finished (vibrate only)"))
                    .setDescription(s.str("channelDoneVibrateDesc", "Vibrates when rest ends, also when the phone is on silent"))
                    .setSound(null, null)
                    .setVibrationEnabled(false); // vibration is played directly (see alert())
                break;
            case CH_DONE_SILENT:
                b = new NotificationChannelCompat.Builder(id, NotificationManagerCompat.IMPORTANCE_HIGH)
                    .setName(s.str("channelDoneSilent", "Rest finished (silent)"))
                    .setDescription(s.str("channelDoneSilentDesc", "Shows a banner when rest ends, without sound or vibration"))
                    .setSound(null, null)
                    .setVibrationEnabled(false);
                break;
            default:
                b = new NotificationChannelCompat.Builder(CH_DONE, NotificationManagerCompat.IMPORTANCE_HIGH)
                    .setName(s.str("channelDone", "Rest finished"))
                    .setDescription(s.str("channelDoneDesc", "Sound and vibration when rest ends; follows the ringer mode"))
                    .setSound(doneSound(ctx), attrs(AudioAttributes.USAGE_NOTIFICATION))
                    .setVibrationEnabled(true)
                    .setVibrationPattern(VIBRATION);
                break;
        }
        nm.createNotificationChannel(b.build());
    }

    private static AudioAttributes attrs(int usage) {
        return new AudioAttributes.Builder()
            .setUsage(usage)
            .setContentType(AudioAttributes.CONTENT_TYPE_SONIFICATION)
            .build();
    }

    /**
     * Short bundled sound if res/raw/rest_done exists, else the user's default notification sound.
     * The URI names the resource (android.resource://pkg/raw/rest_done) instead of using its numeric
     * id: resource ids are positional, so a later build could point an id frozen in a channel at
     * another resource.
     */
    @SuppressLint("DiscouragedApi")
    private static Uri doneSound(Context ctx) {
        String pkg = ctx.getPackageName();
        if (ctx.getResources().getIdentifier(RAW_SOUND_NAME, "raw", pkg) != 0) {
            return Uri.parse(ContentResolver.SCHEME_ANDROID_RESOURCE + "://" + pkg + "/raw/" + RAW_SOUND_NAME);
        }
        return RingtoneManager.getDefaultUri(RingtoneManager.TYPE_NOTIFICATION);
    }

    /** Would the system let an alarm-category interruption through right now? */
    private static boolean alarmInterruptionAllowed(Context ctx, String channelId) {
        NotificationManagerCompat nmc = NotificationManagerCompat.from(ctx);
        if (!nmc.areNotificationsEnabled()) return false;
        if (Build.VERSION.SDK_INT >= 26) {
            NotificationChannelCompat ch = nmc.getNotificationChannelCompat(channelId);
            if (ch == null || ch.getImportance() == NotificationManagerCompat.IMPORTANCE_NONE) return false;
        }
        NotificationManager nm = ContextCompat.getSystemService(ctx, NotificationManager.class);
        if (nm == null) return true;
        int filter = nm.getCurrentInterruptionFilter();
        if (filter == NotificationManager.INTERRUPTION_FILTER_NONE) return false; // "Total silence"
        if (filter == NotificationManager.INTERRUPTION_FILTER_PRIORITY && Build.VERSION.SDK_INT >= 28) {
            NotificationManager.Policy policy = nm.getNotificationPolicy();
            if (policy != null && (policy.priorityCategories & NotificationManager.Policy.PRIORITY_CATEGORY_ALARMS) == 0) {
                return false; // the user's DND does not allow alarms
            }
        }
        return true;
    }

    @SuppressWarnings("deprecation")
    private static void vibrateAsAlarm(Context ctx) {
        Vibrator v;
        if (Build.VERSION.SDK_INT >= 31) {
            VibratorManager vm = (VibratorManager) ctx.getSystemService(Context.VIBRATOR_MANAGER_SERVICE);
            v = vm != null ? vm.getDefaultVibrator() : null;
        } else {
            v = (Vibrator) ctx.getSystemService(Context.VIBRATOR_SERVICE);
        }
        if (v == null || !v.hasVibrator()) return;
        try {
            if (Build.VERSION.SDK_INT >= 33) {
                v.vibrate(
                    VibrationEffect.createWaveform(VIBRATION, -1),
                    VibrationAttributes.createForUsage(VibrationAttributes.USAGE_ALARM)
                );
            } else if (Build.VERSION.SDK_INT >= 26) {
                v.vibrate(VibrationEffect.createWaveform(VIBRATION, -1), attrs(AudioAttributes.USAGE_ALARM));
            } else {
                v.vibrate(VIBRATION, -1, attrs(AudioAttributes.USAGE_ALARM));
            }
        } catch (RuntimeException ignored) {
            // SecurityException without VIBRATE, or a vendor vibrator bug: the notification still shows.
        }
    }

    // =========================================================================================
    // Alarm
    // =========================================================================================

    /** Arms the end-of-rest alarm. Returns true if it is exact. */
    private static boolean scheduleAlarm(Context ctx, State s) {
        AlarmManager am = ContextCompat.getSystemService(ctx, AlarmManager.class);
        if (am == null) return false;
        Intent i = new Intent(ctx, RestTimerReceiver.class).setAction(ACTION_ALARM).putExtra(EXTRA_SESSION, s.sessionId);
        PendingIntent pi = PendingIntent.getBroadcast(
            ctx,
            REQ_ALARM,
            i,
            PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_UPDATE_CURRENT
        );
        if (AlarmManagerCompat.canScheduleExactAlarms(am)) {
            try {
                AlarmManagerCompat.setExactAndAllowWhileIdle(am, AlarmManager.RTC_WAKEUP, s.endsAt, pi);
                return true;
            } catch (SecurityException revokedMeanwhile) {
                // fall through to the inexact alarm
            }
        }
        // No "Alarms & reminders" access: never fires early, may fire late. The chronometer still
        // shows the true remaining time (and overtime as "−0:12") until it does.
        AlarmManagerCompat.setAndAllowWhileIdle(am, AlarmManager.RTC_WAKEUP, s.endsAt, pi);
        return false;
    }

    private static void cancelAlarm(Context ctx) {
        AlarmManager am = ContextCompat.getSystemService(ctx, AlarmManager.class);
        Intent i = new Intent(ctx, RestTimerReceiver.class).setAction(ACTION_ALARM);
        PendingIntent pi = PendingIntent.getBroadcast(
            ctx,
            REQ_ALARM,
            i,
            PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_NO_CREATE
        );
        if (pi != null) {
            if (am != null) am.cancel(pi);
            pi.cancel();
        }
    }

    // =========================================================================================
    // Small helpers
    // =========================================================================================

    private static PendingIntent broadcast(Context ctx, String action, int requestCode, long sessionId) {
        Intent i = new Intent(ctx, RestTimerReceiver.class).setAction(action).putExtra(EXTRA_SESSION, sessionId);
        return PendingIntent.getBroadcast(
            ctx,
            requestCode,
            i,
            PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_UPDATE_CURRENT
        );
    }

    private static PendingIntent openApp(Context ctx, int requestCode) {
        Intent i = new Intent(ctx, MainActivity.class)
            .setAction(Intent.ACTION_MAIN)
            .addCategory(Intent.CATEGORY_LAUNCHER)
            .addFlags(Intent.FLAG_ACTIVITY_NEW_TASK | Intent.FLAG_ACTIVITY_RESET_TASK_IF_NEEDED);
        return PendingIntent.getActivity(
            ctx,
            requestCode,
            i,
            PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_UPDATE_CURRENT
        );
    }

    static boolean canPost(Context ctx) {
        if (
            Build.VERSION.SDK_INT >= 33 &&
            ContextCompat.checkSelfPermission(ctx, Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED
        ) {
            return false;
        }
        return NotificationManagerCompat.from(ctx).areNotificationsEnabled();
    }

    @SuppressLint("MissingPermission") // checked by canPost()
    private static void post(Context ctx, int id, Notification n) {
        if (!canPost(ctx)) return; // graceful degradation: state + alarm still work, JS is told
        try {
            NotificationManagerCompat.from(ctx).notify(id, n);
        } catch (SecurityException ignored) {
            // permission revoked between the check and the call
        }
    }

    static String normalizeMode(@Nullable String mode) {
        if (
            MODE_SOUND.equals(mode) || MODE_ALARM.equals(mode) || MODE_VIBRATE.equals(mode) || MODE_SILENT.equals(mode)
        ) {
            return mode;
        }
        return MODE_STANDARD;
    }

    private static String clock(int seconds) {
        int s = Math.max(0, seconds);
        return String.format(Locale.US, "%d:%02d", s / 60, s % 60);
    }

    /** "#RRGGBB" / "#AARRGGBB"; anything else keeps the fallback. Forced opaque. */
    private static int parseColor(@NonNull String value, int fallback) {
        try {
            return Color.parseColor(value.trim()) | 0xFF000000;
        } catch (IllegalArgumentException e) {
            return fallback;
        }
    }

    @NonNull
    private static JSONObject parseJson(@Nullable String raw) {
        if (raw == null || raw.isEmpty()) return new JSONObject();
        try {
            return new JSONObject(raw);
        } catch (JSONException e) {
            return new JSONObject();
        }
    }
}
