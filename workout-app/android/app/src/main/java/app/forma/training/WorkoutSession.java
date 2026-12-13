package app.forma.training;

import android.app.Notification;
import android.content.Context;
import android.content.SharedPreferences;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

/**
 * The live-workout session on the native side (contracts: docs/V2-CONTRACTS.md §6,
 * docs/V3-CONTRACTS.md §10; behaviour: docs/V3-WORKOUT-UX.md §4). Owns the persisted session (plan
 * + last JS snapshot + unacknowledged command queue, in SharedPreferences so the card's buttons,
 * the end-of-rest alarm and a reboot work after process death), the {@link WorkoutMirror}, and
 * every output: the card (CLASSIC or LIVE, §4.2) and the foreground service, the rest-end alarm
 * and alert, the DONE card and the native save, the MediaSession and the Garmin watch link.
 *
 * <p>Every side effect goes through a {@link Host} ({@link WorkoutSessionHost} on Android, a fake
 * in WorkoutSessionTest), so the rules (AC-U12, AC-U13) run as plain JUnit tests.
 *
 * <p>Two render paths (§4.11): {@link #refreshLocked} for a state change (rv, alarms, media, the
 * watch, the card) and {@link #repostCardLocked} for periodic re-posts (only the card 7401, at most
 * {@link #MAX_POSTS_PER_MIN} posts a minute).
 *
 * <p>Threads: plugin calls arrive on Capacitor's plugin thread; card buttons, alarms, timers,
 * MediaSession and Connect IQ callbacks on the main thread; all state goes through {@link #LOCK}.
 * Lock order: this LOCK may take RestTimerNotifications' lock, never the reverse
 * ({@link #coversRest} and {@link #isOpen} are lock-free; RestTimerNotifications calls
 * {@link #yieldToRestTimer} only after releasing its own lock).
 *
 * <p>Suspended: a rest set outside focus mode (the classic workout view) makes the session step
 * back ({@link #yieldToRestTimer}): no card, alarm, service, music buttons or watch state, and
 * presses are ignored. The next start() / update() resumes it.
 *
 * <p>Pending save (§4.12): {@link #nativeSaveLocked} keeps plan, snapshot and queue, tells the
 * watch to save its recording, then shows the SAVED card; JS replays the queue at its next start
 * ({@code restore()}) and acknowledges with {@code stop({reason: 'save', nativeSeq})}. Native never
 * deletes an unacknowledged queue.
 */
final class WorkoutSession {

    private WorkoutSession() {}

    /** Every side effect of the session (Android: {@link WorkoutSessionHost}). */
    interface Host {
        SharedPreferences prefs();

        long now();

        boolean appVisible();

        boolean watchAppOpen();

        /** A Garmin watch is known to Garmin Connect (the "not recording" hint needs one). */
        boolean watchKnown();

        /** PowerManager.isInteractive(). */
        boolean interactive();

        /** A Bluetooth or wired headset is an audio output. */
        boolean headset();

        boolean canPost();

        /** The §4.2 pre-checks for LIVE (Android 16, the style, the constants, canPostPromoted). */
        boolean liveEligible(String style, boolean forceLive);

        /** hasPromotableCharacteristics() of a built LIVE card. */
        boolean promotable(Notification n);

        /** FLAG_PROMOTED_ONGOING of the posted notification {@code id}; null: not posted / unknown. */
        Boolean promoted(int id);

        Notification card(WorkoutLiveView v, boolean live, boolean requestPromotion, boolean fgs, boolean noRecording);

        Notification done(WorkoutLiveView v, boolean fgs);

        Notification saved(WorkoutMirror.Plan plan, WorkoutMirror.Snapshot snap);

        /** Builds and posts the rest-end alert, ID_ALERT (LOUD: the owner's rest-done channel and its vibration; QUIET: the silent channel). */
        void alert(WorkoutLiveView v, boolean loud);

        void post(int id, Notification n);

        void cancel(int id);

        boolean serviceRunning();

        void startService();

        /** {@code detach}: stopForeground(STOP_FOREGROUND_DETACH), the card stays. */
        void stopService(boolean detach);

        void armAlarm(long endsAt);

        void cancelAlarm();

        void armStale(long at);

        void cancelStale();

        /** Runs {@code r} on the main thread after {@code delayMs}, replacing a pending one with the same key. */
        void schedule(String key, long delayMs, Runnable r);

        void unschedule(String key);

        void media(WorkoutLiveView v);

        void mediaRelease();

        /** The watch's newest 'state' ({@code active}: a workout is running). */
        void watch(Map<String, Object> msg, boolean active);

        void emit(List<WorkoutMirror.Command> commands);

        /** The 'card' event: 'promoted' | 'classic' | 'none'. */
        void emitCard(String liveCard);

        /** RestTimerNotifications.activeRestEndsAt(): -1 none, 0 paused, else its end. */
        long restTimerActiveEndsAt();

        void restTimerRefresh();

        /** The short rest_done chime through the headset (route NONE, §4.10). */
        void chime();

        void log(String msg);
    }

    /** Tests only: replaces the Android host. */
    static Host testHost;

    private static Host host(Context ctx) {
        Host t = testHost;
        return t != null ? t : new WorkoutSessionHost(ctx);
    }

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
    /** "sessionId|classic" / "sessionId|live": the §4.2 choice, kept for the session. */
    private static final String K_STYLE = "style";
    /** The session id whose LIVE card was seen promoted (no further checks). */
    private static final String K_PROMOTED = "promotedSession";
    /** Re-posted after a dismissal: no promotion request until Spotter is opened (§4.13). */
    private static final String K_NO_PROMO = "noPromotion";
    /** nativeSave() ran (§4.12): plan, snapshot and queue wait for JS. */
    private static final String K_PENDING_SAVE = "pendingSave";
    private static final String K_SAVED_AT = "savedAt";
    /** The save grace is over: the SAVED card is up. */
    private static final String K_SAVED_SHOWN = "savedShown";
    /** stop() without an acknowledgement kept plan, snapshot and queue for restore(). */
    private static final String K_HELD = "held";
    /** An earlier session's unacknowledged plan / snapshot / queue, moved aside by a new start(). */
    private static final String K_ARCHIVE = "archive";
    /** The watch's idle ls / le (§10.6) and until when they are sent. */
    private static final String K_LS = "idleSession";
    private static final String K_LE = "idleEnd";
    private static final String K_IDLE_UNTIL = "idleUntil";
    private static final String K_LIVE_CARD = "liveCard";

    /** An alarm this much earlier than restEndsAt is stale (the rest was extended): re-arm. */
    private static final long EARLY_TOLERANCE_MS = 1_000L;
    /** A rest that ended longer ago than this gets no alert (e.g. the alarm ran very late). */
    private static final long STALE_ALERT_MS = 2L * 60_000L;
    /**
     * A session nothing touched for this long is saved natively (§4.12: the stale path keeps the
     * data; JS replays it at its next start).
     */
    static final long STALE_SESSION_MS = 3L * 60L * 60_000L;
    /** The stale-session alarm goes off this long after the 3 h mark (past the strict check). */
    static final long STALE_ALARM_SLACK_MS = 60_000L;
    /** A rest timer whose end is this close to the session's rest is the same rest (JS aligns them within 50 ms). */
    static final long SAME_REST_MS = 2_000L;
    /** DONE with no press and the app not visible this long: the native save. */
    static final long DONE_AUTOSAVE_MS = 10L * 60_000L;
    /** The watch has this long to answer {@code rec} before the SAVED card. */
    static final long SAVE_GRACE_MS = 2L * 60_000L;
    /** The idle ls / le go to the watch for this long. */
    static final long IDLE_KEYS_MS = 10L * 60_000L;
    /** LIVE progress while the screen is on. */
    static final long LIVE_TICK_MS = 5_000L;
    /** The second FLAG_PROMOTED_ONGOING check after a LIVE post. */
    static final long PROMOTION_CHECK_MS = 1_000L;
    /** §4.11: far below the platform's update rate limit. */
    static final int MAX_POSTS_PER_MIN = 12;

    static final String CARD_PROMOTED = "promoted";
    static final String CARD_CLASSIC = "classic";
    static final String CARD_NONE = "none";

    static final String T_LIVE = "liveTick";
    static final String T_PROMO = "promotionCheck";
    static final String T_DONE = "doneAutosave";
    static final String T_GRACE = "saveGrace";
    static final String T_REPOST = "repost";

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
    /** Guarded by LOCK: nativeSave() ran (persisted). */
    private static boolean pendingSave;
    /** Guarded by LOCK: the touchedAt the stale-session alarm is armed for in this process (0 = none). */
    private static long staleArmedFor;
    /** Guarded by LOCK: times of the recent card posts (the rate limit). */
    private static final Deque<Long> posts = new ArrayDeque<>();
    /** Guarded by LOCK: the last restore() returned the archive (the next stop('save') clears it). */
    private static boolean restoredArchive;
    /** Guarded by LOCK: the LIVE fallback has been logged once in this process. */
    private static boolean fallbackLogged;
    /**
     * D38, sync v4: the WatchAck per watch device id, persisted as {@code watchAck.<id>}. Written
     * under LOCK; read without it by GarminLink at each send ({@link #watchAck}). Immutable values.
     */
    private static final ConcurrentHashMap<Long, WatchSync.Ack> acks = new ConcurrentHashMap<>();
    private static final String K_WATCH_ACK = "watchAck.";

    /** How the rest-end alert goes out ({@link #alertRoute}). */
    static final int ALERT_LOUD = 0;
    static final int ALERT_QUIET = 1;
    static final int ALERT_NONE = 2;

    /** What a native press does ({@link #pressGate}). */
    static final int PRESS_IGNORE = 0;
    static final int PRESS_APPLY = 1;
    /** A press on the card of a session nobody touched for 3 h: the native save (§4.12). */
    static final int PRESS_SAVE = 2;

    /** When refreshLocked may start the foreground service (§4.12). */
    static final int START_NEVER = 0;
    static final int START_IF_VISIBLE = 1;
    /** A notification press or the exact alarm: the background-start exemptions. */
    static final int START_ALWAYS = 2;

    /** Result of {@link #update}. */
    enum UpdateResult {
        ACCEPTED,
        /** Ignored: an older snapshot than the one held, or not a usable snapshot. */
        IGNORED,
        /** No session to update (never started, stopped, or saved natively): JS should start() again. */
        NO_SESSION,
    }

    // =========================================================================================
    // Persistence
    // =========================================================================================

    private static SharedPreferences prefs(Context ctx) {
        return ctx.getApplicationContext().getSharedPreferences(PREFS, Context.MODE_PRIVATE);
    }

    /** Restores the persisted session once per process. Under LOCK. */
    private static void ensureLoaded(Host h) {
        if (loaded) return;
        loaded = true;
        SharedPreferences p = h.prefs();
        rv = p.getLong(K_RV, 0L);
        touchedAt = p.getLong(K_TOUCHED, 0L);
        suspended = p.getBoolean(K_SUSPENDED, false);
        pendingSave = p.getBoolean(K_PENDING_SAVE, false);
        loadAcks(p);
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

    /** Tests only: forget the in-memory session (a new process). */
    static void resetForTest() {
        synchronized (LOCK) {
            loaded = false;
            mirror.clear();
            rv = 0L;
            touchedAt = 0L;
            suspended = false;
            pendingSave = false;
            staleArmedFor = 0L;
            posts.clear();
            restoredArchive = false;
            fallbackLogged = false;
            acks.clear();
        }
    }

    private static void saveQueue(Host h) {
        h.prefs()
            .edit()
            .putString(K_QUEUE, WorkoutSessionJson.commands(mirror.log()).toString())
            .putLong(K_SEQ, mirror.lastSeq())
            .putLong(K_RV, rv)
            .putLong(K_TOUCHED, touchedAt)
            .apply();
    }

    /**
     * Lock-free: does an open session (recently touched, not suspended, not saved) show the one
     * ongoing notification? RestTimerNotifications asks.
     */
    static boolean isOpen(Context ctx) {
        try {
            SharedPreferences p = prefs(ctx);
            return showing(p) && !isStaleAt(p.getLong(K_TOUCHED, 0L), System.currentTimeMillis());
        } catch (RuntimeException e) {
            return false;
        }
    }

    /** Lock-free: the session was saved natively (the service and the card stay down, §4.12). */
    static boolean isSaved(Context ctx) {
        try {
            return prefs(ctx).getBoolean(K_PENDING_SAVE, false);
        } catch (RuntimeException e) {
            return false;
        }
    }

    /** Lock-free: an active session that has not stepped back for the rest timer nor been saved. */
    private static boolean showing(SharedPreferences p) {
        return p.getBoolean(K_ACTIVE, false) && !p.getBoolean(K_SUSPENDED, false) && !p.getBoolean(K_PENDING_SAVE, false);
    }

    /**
     * Lock-free: does the session's card already show the rest timer's rest ending at
     * {@code timerEndsAt} (0 = no running rest)? Only then does the rest timer hide its own
     * countdown and leave the "rest over" alert to the session (RestTimerNotifications asks).
     */
    static boolean coversRest(Context ctx, long timerEndsAt) {
        if (timerEndsAt <= 0L) return false;
        try {
            return coversRest(prefs(ctx), System.currentTimeMillis(), timerEndsAt);
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static boolean coversRest(SharedPreferences p, long now, long timerEndsAt) {
        return covers(showing(p), p.getLong(K_TOUCHED, 0L), now, p.getLong(K_REST_ENDS_AT, 0L), p.getLong(K_JS_REST_ENDS_AT, 0L), timerEndsAt);
    }

    /**
     * The decision of {@link #coversRest} (pure, JUnit-tested). Rest ends are epoch ms, 0 = none.
     *
     * @param mirrorRestEndsAt the rest the card shows (derived state)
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
     * What a card / music / watch press does (pure, JUnit-tested): nothing without a session, while
     * it is suspended or already saved; a session nobody touched for {@link #STALE_SESSION_MS} is
     * saved natively instead (§4.12: a leftover card of a forgotten workout must not revive it, and
     * its queue is kept); otherwise the press is applied and queued.
     */
    static int pressGate(boolean active, boolean suspended, long touchedAt, long now) {
        if (!active) return PRESS_IGNORE;
        if (isStaleAt(touchedAt, now)) return PRESS_SAVE;
        return suspended ? PRESS_IGNORE : PRESS_APPLY;
    }

    /**
     * Whether the rest timer, not this session, gives the "rest over" cue when the session's rest
     * ends (pure, JUnit-tested): a rest timer rest is active that the session does not show.
     */
    static boolean timerOwnsCue(long timerActiveEndsAt, boolean timerCovered) {
        if (timerActiveEndsAt < 0L) return false;
        return timerActiveEndsAt == 0L || !timerCovered;
    }

    /**
     * How the rest-end alert goes out (pure, JUnit-tested, §4.10): NONE while the Spotter watch
     * app is open (it buzzes itself), QUIET while Spotter is on screen, LOUD otherwise.
     */
    static int alertRoute(boolean appVisible, boolean watchAppOpen) {
        if (watchAppOpen) return ALERT_NONE;
        return appVisible ? ALERT_QUIET : ALERT_LOUD;
    }

    /** Whether the earbud chime plays at a rest end (pure, §4.10): route NONE, the setting on, a headset. */
    static boolean chimes(int route, boolean earbudChime, boolean headset) {
        return route == ALERT_NONE && earbudChime && headset;
    }

    /**
     * The stored queue is acknowledged (pure, §10.3): nothing queued, or {@code nativeSeq} at or
     * past the last queued command.
     */
    static boolean acknowledged(List<WorkoutMirror.Command> queue, Long nativeSeq) {
        if (queue == null || queue.isEmpty()) return true;
        if (nativeSeq == null) return false;
        long last = 0L;
        for (WorkoutMirror.Command c : queue) last = Math.max(last, c.seq);
        return nativeSeq >= last;
    }

    /** The rate limit (pure): another post fits when fewer than {@link #MAX_POSTS_PER_MIN} were made in the last minute. */
    static boolean mayPost(Deque<Long> recent, long now) {
        while (!recent.isEmpty() && now - recent.peekFirst() >= 60_000L) recent.pollFirst();
        return recent.size() < MAX_POSTS_PER_MIN;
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
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            return mirror.active() && !pendingSave;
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
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            SharedPreferences p = h.prefs();
            WorkoutMirror.Plan before = mirror.plan();
            boolean newSession = before == null || !before.sessionId.equals(plan.sessionId);
            if (newSession) archiveUnacknowledged(h);
            if (!mirror.start(plan, snap)) return false;
            touchedAt = h.now();
            suspended = false; // focus mode is driving again
            boolean wasSaved = pendingSave;
            pendingSave = false; // JS drives this session again (it replays the queue itself)
            SharedPreferences.Editor e = p
                .edit()
                .putBoolean(K_ACTIVE, true)
                .putBoolean(K_HELD, false)
                .putBoolean(K_SUSPENDED, false)
                .putBoolean(K_PENDING_SAVE, false)
                .putBoolean(K_SAVED_SHOWN, false)
                .putString(K_PLAN, planJson.toString())
                .putString(K_SNAP, snapJson.toString())
                .putLong(K_JS_REST_ENDS_AT, restEndOf(snap))
                .putBoolean(K_MEDIA, plan.mediaControl)
                .putBoolean(K_GARMIN, plan.garmin);
            if (newSession) {
                e.remove(K_DISMISSED).remove(K_ALERTED).remove(K_NO_PROMO).remove(K_LS).remove(K_LE).remove(K_IDLE_UNTIL).putBoolean(K_ALERT_SHOWN, false);
                e.remove(K_STYLE).remove(K_PROMOTED);
            } else if (before != null && (!before.notificationStyle.equals(plan.notificationStyle) || before.debugForceLive != plan.debugForceLive)) {
                e.remove(K_STYLE).remove(K_PROMOTED); // §10.3: the choice is remade when the setting changed
            }
            e.apply();
            if (wasSaved) h.unschedule(T_GRACE);
            // JS sends start() whenever its plan changes (every logged or undone set), so the snapshot
            // that covers a deferred watch undo often comes here; another session ends every deferral.
            settleDeferredLocked(h, newSession ? Long.MAX_VALUE : snap.nativeSeq);
            saveQueue(h);
            refreshLocked(h, START_IF_VISIBLE);
        }
        return true;
    }

    /**
     * A new session starts while the held one still has unacknowledged commands (JS skipped its
     * restore()): they are moved aside, never deleted; restore() hands them out. Under LOCK.
     */
    private static void archiveUnacknowledged(Host h) {
        SharedPreferences p = h.prefs();
        String queue = p.getString(K_QUEUE, null);
        List<WorkoutMirror.Command> q = WorkoutSessionJson.commands(WorkoutSessionJson.parseArray(queue));
        if (q.isEmpty() || p.getString(K_PLAN, null) == null) return;
        try {
            JSONObject a = new JSONObject();
            a.put("plan", new JSONObject(p.getString(K_PLAN, "{}")));
            a.put("snapshot", new JSONObject(p.getString(K_SNAP, "{}")));
            a.put("commands", new JSONArray(queue));
            a.put("savedAt", p.getLong(K_SAVED_AT, h.now()));
            p.edit().putString(K_ARCHIVE, a.toString()).apply();
            h.log("an unacknowledged queue of " + q.size() + " commands was kept for restore()");
        } catch (JSONException | RuntimeException ignored) {
            // unreadable data: nothing to keep
        }
    }

    static UpdateResult update(Context ctx, JSONObject snapJson) {
        WorkoutMirror.Snapshot snap = WorkoutSessionJson.snapshot(snapJson);
        if (snap == null) return UpdateResult.IGNORED;
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            // e.g. saved natively while a focus page stayed open: JS starts it again with its plan
            if (!mirror.active() || pendingSave) return UpdateResult.NO_SESSION;
            if (!mirror.update(snap)) return UpdateResult.IGNORED;
            touchedAt = h.now();
            suspended = false; // focus mode is driving again
            h.prefs().edit().putString(K_SNAP, snapJson.toString()).putLong(K_JS_REST_ENDS_AT, restEndOf(snap)).putBoolean(K_SUSPENDED, false).apply();
            settleDeferredLocked(h, snap.nativeSeq);
            saveQueue(h);
            refreshLocked(h, START_IF_VISIBLE);
        }
        return UpdateResult.ACCEPTED;
    }

    /** {@code stop()} of v2 (no acknowledgement, no reason). */
    static void stop(Context ctx) {
        stop(ctx, null, null);
    }

    /**
     * stop(o?: {nativeSeq?, reason?}) (§10.3): the workout finished or was discarded. Plan,
     * snapshot and queue are cleared only when the queue is acknowledged; otherwise the card and the
     * service end and the data stays for restore(). {@code reason} 'save' / 'discard' sends the
     * watch the idle ls / le for 10 minutes.
     */
    static void stop(Context ctx, Long nativeSeq, String reason) {
        Host h = host(ctx);
        boolean wasShowing;
        synchronized (LOCK) {
            ensureLoaded(h);
            SharedPreferences p = h.prefs();
            if (restoredArchive && "save".equals(reason) && p.getString(K_ARCHIVE, null) != null) {
                // the replay was of the archived session (restore() handed it out): only it goes
                p.edit().remove(K_ARCHIVE).apply();
                restoredArchive = false;
                return;
            }
            restoredArchive = false;
            wasShowing = mirror.active() && !suspended && !pendingSave;
            String sid = mirror.plan() != null ? mirror.plan().sessionId : p.getString(K_LS, null);
            List<WorkoutMirror.Command> queue = mirror.active()
                ? new ArrayList<>(mirror.log())
                : WorkoutSessionJson.commands(WorkoutSessionJson.parseArray(p.getString(K_QUEUE, null)));
            boolean acked = acknowledged(queue, nativeSeq);
            rv++;
            boolean alertShown = p.getBoolean(K_ALERT_SHOWN, false);
            boolean savedShown = p.getBoolean(K_SAVED_SHOWN, false) || pendingSave;
            SharedPreferences.Editor e = p
                .edit()
                .putBoolean(K_ACTIVE, false)
                .putBoolean(K_SUSPENDED, false)
                .remove(K_DISMISSED)
                .remove(K_ALERTED)
                .remove(K_REST_ENDS_AT)
                .remove(K_JS_REST_ENDS_AT)
                .remove(K_NO_PROMO)
                .remove(K_STYLE)
                .remove(K_PROMOTED)
                .putBoolean(K_ALERT_SHOWN, false)
                .putLong(K_RV, rv);
            if (acked) {
                e.remove(K_PLAN).remove(K_SNAP).remove(K_QUEUE).remove(K_SEQ).remove(K_HELD).remove(K_PENDING_SAVE).remove(K_SAVED_AT).remove(K_SAVED_SHOWN);
            } else {
                e.putBoolean(K_HELD, true);
                h.log("stop() without an acknowledgement: " + queue.size() + " commands kept for restore()");
            }
            if (sid != null && ("save".equals(reason) || "discard".equals(reason))) {
                e.putString(K_LS, sid).putString(K_LE, reason).putLong(K_IDLE_UNTIL, h.now() + IDLE_KEYS_MS);
            } else if (reason != null) {
                e.remove(K_LS).remove(K_LE).remove(K_IDLE_UNTIL);
            }
            e.apply();
            suspended = false;
            if (acked) pendingSave = false;
            mirror.clear();
            unscheduleAll(h);
            h.cancelAlarm();
            h.cancelStale();
            staleArmedFor = 0L;
            // The card goes; a SAVED card of a save JS has not acknowledged stays until it is.
            if (acked || !savedShown) h.cancel(WorkoutNotifications.ID_ONGOING);
            if (alertShown) h.cancel(WorkoutNotifications.ID_ALERT);
            h.stopService(false);
            setLiveCardLocked(h, CARD_NONE);
            h.mediaRelease();
            if (p.getBoolean(K_GARMIN, true)) h.watch(idleMessage(h, h.now()), false);
        }
        // The rest timer may still be running (e.g. a discard mid-rest): show its own countdown again.
        if (wasShowing) h.restTimerRefresh();
    }

    /**
     * restore() (§10.3): what JS needs at its start to finish a workout natively saved, stopped
     * without an acknowledgement, or still live. Does not mark commands delivered.
     */
    static JSONObject restore(Context ctx) {
        Host h = host(ctx);
        JSONObject out = new JSONObject();
        synchronized (LOCK) {
            ensureLoaded(h);
            SharedPreferences p = h.prefs();
            restoredArchive = false;
            try {
                boolean active = p.getBoolean(K_ACTIVE, false);
                boolean held = p.getBoolean(K_HELD, false);
                String archive = p.getString(K_ARCHIVE, null);
                if (!active && !held && archive == null) {
                    out.put("active", false).put("pendingSave", false);
                    return out;
                }
                if (!active && !held) {
                    JSONObject a = new JSONObject(archive);
                    JSONObject plan = a.optJSONObject("plan");
                    out.put("active", false).put("pendingSave", true);
                    if (plan != null) out.put("sessionId", plan.optString("sessionId", "")).put("plan", plan);
                    out.put("snapshot", a.optJSONObject("snapshot"));
                    out.put("commands", a.optJSONArray("commands") != null ? a.optJSONArray("commands") : new JSONArray());
                    out.put("savedAt", a.optLong("savedAt", 0L));
                    restoredArchive = true;
                    return out;
                }
                JSONObject plan = WorkoutSessionJson.parse(p.getString(K_PLAN, null));
                JSONObject snap = WorkoutSessionJson.parse(p.getString(K_SNAP, null));
                JSONArray commands = WorkoutSessionJson.parseArray(p.getString(K_QUEUE, null));
                out.put("active", active && !pendingSave);
                out.put("pendingSave", pendingSave);
                if (plan != null) out.put("sessionId", plan.optString("sessionId", "")).put("plan", plan);
                if (snap != null) out.put("snapshot", snap);
                out.put("commands", commands != null ? commands : new JSONArray());
                if (pendingSave) out.put("savedAt", p.getLong(K_SAVED_AT, 0L));
            } catch (JSONException e) {
                // a field could not be written: what is there goes out
            }
        }
        return out;
    }

    /**
     * A rest timer countdown is about to be shown for a rest this session does not show (the rest
     * was set where the session is not kept in sync): the session steps back (see the class
     * comment). Called by RestTimerNotifications on the main thread, never under its lock.
     */
    static void yieldToRestTimer(Context ctx) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            if (!mirror.active() || suspended || pendingSave) return;
            long timer = h.restTimerActiveEndsAt();
            if (timer < 0L) return; // the rest timer rest ended meanwhile
            if (timer > 0L && coversRest(h.prefs(), h.now(), timer)) return; // claimed by a snapshot meanwhile
            suspended = true;
            rv++;
            SharedPreferences p = h.prefs();
            boolean alertShown = p.getBoolean(K_ALERT_SHOWN, false);
            p.edit().putBoolean(K_SUSPENDED, true).putBoolean(K_ALERT_SHOWN, false).putLong(K_RV, rv).apply();
            unscheduleAll(h);
            h.cancelAlarm();
            h.cancel(WorkoutNotifications.ID_ONGOING);
            if (alertShown) h.cancel(WorkoutNotifications.ID_ALERT);
            h.stopService(false);
            setLiveCardLocked(h, CARD_NONE);
            h.mediaRelease();
            // the workout goes on: sid keeps the watch's Garmin recording (V3-SPEC §7.1)
            if (p.getBoolean(K_GARMIN, true)) h.watch(WorkoutWatch.idleSuspended(h.now(), rv, mirror.plan().sessionId), false);
        }
    }

    /** Commands JS has not been given yet (oldest first); they stay queued until a snapshot acknowledges them. */
    static List<WorkoutMirror.Command> drain(Context ctx) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            return mirror.drain();
        }
    }

    /** The plugin loaded (app start): the next drain returns every unacknowledged command again. */
    static void onBridgeLoaded(Context ctx) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            mirror.resetDelivery();
            if (mirror.active()) refreshLocked(h, START_IF_VISIBLE); // e.g. after a force-stop the card is gone
        }
    }

    /**
     * A page (re)load started in the same bridge: the old JS context is gone, together with any
     * command it drained but never acknowledged, so the next drain returns them all again.
     */
    static void onPageStarted(Context ctx) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            mirror.resetDelivery();
        }
    }

    static void setMediaControl(Context ctx, boolean enabled) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            h.prefs().edit().putBoolean(K_MEDIA, enabled).apply();
            if (mirror.plan() != null) mirror.plan().mediaControl = enabled;
            if (mirror.active()) refreshLocked(h, START_IF_VISIBLE);
        }
        if (!enabled) h.mediaRelease();
    }

    static void setGarminEnabled(Context ctx, boolean enabled) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            h.prefs().edit().putBoolean(K_GARMIN, enabled).apply();
            if (mirror.plan() != null) mirror.plan().garmin = enabled;
        }
        GarminLink.get(ctx).setEnabled(enabled);
        synchronized (LOCK) {
            if (mirror.active()) refreshLocked(h, START_IF_VISIBLE);
        }
    }

    /**
     * setGarminRecording({on}) (Garmin 2b): Settings.garminRecord changed during a workout. The held
     * plan (and its stored JSON) takes it, and the watch gets {@code rec} with the next state. The
     * watch starts recording on {@code rec: 1}; turning it off never ends a recording already made.
     */
    static void setGarminRecording(Context ctx, boolean on) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            if (mirror.plan() == null) return;
            mirror.plan().garminRecord = on;
            SharedPreferences p = h.prefs();
            JSONObject plan = WorkoutSessionJson.parse(p.getString(K_PLAN, null));
            if (plan != null) {
                try {
                    plan.put("garminRecord", on);
                    p.edit().putString(K_PLAN, plan.toString()).apply();
                } catch (JSONException ignored) {
                    // the live plan has it; a restart reads the old value
                }
            }
            if (mirror.active() && !pendingSave) refreshLocked(h, START_IF_VISIBLE);
        }
    }

    /**
     * The session the phone may ask the watch to open Spotter for (V3-SPEC §7.9): a live focus
     * session with Garmin on and {@code openWatchApp} not turned off; null otherwise.
     */
    static String openWatchAppSession(Context ctx) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            if (!mirror.active() || pendingSave || suspended) return null;
            WorkoutMirror.Plan p = mirror.plan();
            if (p == null || !p.garmin || !p.openWatchApp || !h.prefs().getBoolean(K_GARMIN, true)) return null;
            return p.sessionId;
        }
    }

    /** The app came to the foreground: the service may start; a dismissed LIVE card may ask for promotion again (§4.13). */
    static void onAppVisible(Context ctx) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            h.prefs().edit().remove(K_NO_PROMO).apply();
            if (mirror.active()) refreshLocked(h, START_IF_VISIBLE);
        }
    }

    /** refreshCard() (§10.3): remakes the §4.2 choice (e.g. back from the promotion settings) and re-posts the card. */
    static String refreshCard(Context ctx) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            if (!mirror.active() || suspended || pendingSave) {
                setLiveCardLocked(h, CARD_NONE);
                return CARD_NONE;
            }
            h.prefs().edit().remove(K_STYLE).remove(K_PROMOTED).apply();
            posts.clear(); // asked for by the owner: not rate limited
            repostCardLocked(h);
            return h.prefs().getString(K_LIVE_CARD, CARD_NONE);
        }
    }

    /** The 'card' value as last decided. */
    static String liveCard(Context ctx) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            if (!h.canPost()) return CARD_NONE;
            return h.prefs().getString(K_LIVE_CARD, CARD_NONE);
        }
    }

    // =========================================================================================
    // Native presses (card buttons, MediaSession, watch): main thread
    // =========================================================================================

    static void press(Context ctx, String c, Double v, String source, String sessionId) {
        press(ctx, c, v, null, null, null, false, source, sessionId);
    }

    /** The receiver's vibration for a card press ({@link #pressFromCard}). */
    static final int FEEDBACK_NONE = 0;
    static final int FEEDBACK_CLICK = 1;
    static final int FEEDBACK_DOUBLE = 2;

    /**
     * A press: {@code id} the set the surface showed, {@code r} reps, {@code w} load (with
     * {@code hasW}; null = bodyweight). Applied through the mirror, queued for JS, emitted.
     */
    static void press(Context ctx, String c, Double v, String id, Double r, Double w, boolean hasW, String source, String sessionId) {
        pressInternal(host(ctx), c, v, id, r, w, hasW, source, sessionId, null);
    }

    /** A watch press; {@code ph}: the phase a {@code setHold} was meant for (V3-CONTRACTS §14.2). */
    static void pressWatch(Context ctx, String c, Double v, String id, Double r, String ph) {
        pressInternal(host(ctx), c, v, id, r, null, false, WorkoutMirror.SRC_WATCH, null, ph);
    }

    /** A card button or pill (the receiver): the press, and the vibration it earned. */
    static int pressFromCard(Context ctx, String c, Double v, String id, Double r, Double w, boolean hasW, String sessionId) {
        return pressInternal(host(ctx), c, v, id, r, w, hasW, WorkoutMirror.SRC_NOTIFICATION, sessionId, null);
    }

    private static int pressInternal(Host h, String c, Double v, String id, Double r, Double w, boolean hasW, String source, String sessionId, String ph) {
        if (c == null) return FEEDBACK_NONE;
        WorkoutMirror.Command cmd;
        int feedback;
        synchronized (LOCK) {
            ensureLoaded(h);
            long now = h.now();
            // Decided before the press touches the session: a press on the leftover card of a
            // workout nobody touched for 3 h saves it natively rather than reviving it.
            int gate = pressGate(mirror.active() && !pendingSave, suspended, touchedAt, now);
            if (gate == PRESS_SAVE) {
                nativeSaveLocked(h, "stale");
                return FEEDBACK_NONE;
            }
            if (gate != PRESS_APPLY) return FEEDBACK_NONE;
            if (sessionId != null && !sessionId.isEmpty() && !sessionId.equals(mirror.plan().sessionId)) return FEEDBACK_NONE; // an earlier workout's button
            if (WorkoutCopy.C_SAVE.equals(c)) {
                // the DONE card's [שמירה] or its dismissal (§4.12)
                WorkoutMirror.Snapshot st = mirror.state();
                if (!WorkoutMirror.DONE.equals(st.phase)) return FEEDBACK_NONE;
                // 3.0.1 (§2.6): the last set's "✓ done" puts [שמירה] under the finger; its bounce
                // within LOG_GUARD_MS of that log saves nothing (a swipe-away still saves).
                if (!"dismissed".equals(id) && st.lastLogAt != null && now - st.lastLogAt < WorkoutMirror.LOG_GUARD_MS) return FEEDBACK_NONE;
                nativeSaveLocked(h, id != null ? id : "save");
                return "dismissed".equals(id) ? FEEDBACK_NONE : FEEDBACK_CLICK;
            }
            String before = fingerprint();
            cmd = mirror.press(c, v, id, r, w, hasW, now, source, ph);
            if (cmd == null) return FEEDBACK_NONE;
            boolean changed = !before.equals(fingerprint());
            feedback = !changed ? FEEDBACK_NONE : WorkoutMirror.C_UNDO.equals(c) ? FEEDBACK_DOUBLE : FEEDBACK_CLICK;
            touchedAt = cmd.at;
            if (WorkoutMirror.C_LOG.equals(c) || WorkoutMirror.C_START.equals(c) || WorkoutMirror.C_ADJUST_REST.equals(c) || WorkoutMirror.C_UNDO.equals(c)) cancelAlertLocked(h);
            saveQueue(h);
            refreshLocked(h, WorkoutMirror.SRC_NOTIFICATION.equals(source) ? START_ALWAYS : START_IF_VISIBLE);
        }
        List<WorkoutMirror.Command> one = new ArrayList<>(1);
        one.add(cmd);
        h.emit(one);
        return feedback;
    }

    // =========================================================================================
    // Watch sync v4 (D38, design §5.4-5.6): main thread
    // =========================================================================================

    /**
     * One batch of watch presses ({@code cs}) from device {@code deviceId}, received at
     * {@code receivedAt} (epoch ms): under one LOCK, resolved against the mirror
     * ({@link WatchSync#resolve}: binding, phase, back-dating, each q once), the commands queued
     * with {@code wg}, the device's ack stored, then one refresh. No session to apply to (none,
     * suspended, saved, or stale: saved natively first) rejects every entry, still acknowledged.
     * The caller (GarminLink) answers with a forced reply that carries the ack. Null when
     * {@code msg} is not a batch.
     */
    static WatchSync.Result pressWatchBatch(Context ctx, long deviceId, WorkoutWatch.Message msg, long receivedAt) {
        if (msg == null || !msg.isBatch() || msg.ws == null) return null;
        Host h = host(ctx);
        WatchSync.Result res;
        synchronized (LOCK) {
            ensureLoaded(h);
            int gate = pressGate(mirror.active() && !pendingSave, suspended, touchedAt, h.now());
            if (gate == PRESS_SAVE) nativeSaveLocked(h, "stale");
            boolean apply = gate == PRESS_APPLY;
            res = WatchSync.resolve(apply ? mirror.plan() : null, msg, ackLocked(h, deviceId), receivedAt, apply, MIRROR_HOST);
            // stored before the refresh: its send to this watch reads the ack (GarminLink.outgoing)
            putAckLocked(h, deviceId, res.ack);
            if (!res.commands.isEmpty()) {
                touchedAt = Math.max(touchedAt, receivedAt);
                for (WorkoutMirror.Command c : res.commands) {
                    if (WorkoutMirror.C_LOG.equals(c.c) || WorkoutMirror.C_START.equals(c.c) || WorkoutMirror.C_UNDO.equals(c.c)) {
                        cancelAlertLocked(h);
                        break;
                    }
                }
                saveQueue(h);
                refreshLocked(h, START_IF_VISIBLE);
            }
        }
        if (!res.commands.isEmpty()) h.emit(new ArrayList<>(res.commands));
        return res;
    }

    /** The mirror as WatchSync applies a batch to it. Under LOCK. */
    private static final WatchSync.Host MIRROR_HOST = new WatchSync.Host() {
        @Override
        public WatchSync.View view() {
            return WatchSync.View.of(mirror);
        }

        @Override
        public WatchSync.Applied apply(WatchSync.Native n, long at) {
            long rev = mirror.state().rev;
            WorkoutMirror.Command cmd = mirror.press(n.c, n.v, n.id, n.r, null, false, at, WorkoutMirror.SRC_WATCH, n.ph, true, n.uk);
            return new WatchSync.Applied(cmd, cmd != null && mirror.state().rev != rev);
        }
    };

    /**
     * Any other message from a level-4 watch ({@code ws}: hello, hr, rec, a legacy cmd): a new run
     * resets the device's ack, {@code t0} is echoed ({@code tw} / {@code tr}).
     */
    static void onWatchMessage(Context ctx, long deviceId, Long ws, Long t0, long receivedAt) {
        if (ws == null) return;
        Host h = host(ctx);
        synchronized (LOCK) {
            putAckLocked(h, deviceId, WatchSync.onMessage(ackLocked(h, deviceId), ws, t0, receivedAt));
        }
    }

    /** The ack of device {@code deviceId} (null before its first v4 message). Lock-free: GarminLink reads it at each send. */
    static WatchSync.Ack watchAck(Context ctx, long deviceId) {
        WatchSync.Ack a = acks.get(deviceId);
        if (a != null) return a;
        try {
            a = loadAck(host(ctx).prefs(), deviceId);
        } catch (RuntimeException e) {
            return null;
        }
        if (a == null) return null;
        WatchSync.Ack had = acks.putIfAbsent(deviceId, a);
        return had != null ? had : a;
    }

    /** Every persisted ack (so a deferral settles also for a watch not heard from in this process). Under LOCK. */
    private static void loadAcks(SharedPreferences p) {
        Map<String, ?> all;
        try {
            all = p.getAll();
        } catch (RuntimeException e) {
            return;
        }
        if (all == null) return;
        for (Map.Entry<String, ?> e : all.entrySet()) {
            if (!e.getKey().startsWith(K_WATCH_ACK) || !(e.getValue() instanceof String)) continue;
            try {
                long id = Long.parseLong(e.getKey().substring(K_WATCH_ACK.length()));
                WatchSync.Ack a = WatchSync.Ack.fromJson(WorkoutSessionJson.parse((String) e.getValue()));
                if (a != null) acks.putIfAbsent(id, a);
            } catch (NumberFormatException ignored) {
                // not an ack key
            }
        }
    }

    private static WatchSync.Ack loadAck(SharedPreferences p, long deviceId) {
        return WatchSync.Ack.fromJson(WorkoutSessionJson.parse(p.getString(K_WATCH_ACK + deviceId, null)));
    }

    /** Under LOCK. */
    private static WatchSync.Ack ackLocked(Host h, long deviceId) {
        WatchSync.Ack a = acks.get(deviceId);
        if (a != null) return a;
        a = loadAck(h.prefs(), deviceId);
        if (a != null) acks.put(deviceId, a);
        return a;
    }

    /**
     * Under LOCK: in memory at once (the next send reads it), persisted with apply() unless only the
     * echo moved: that comes with every message (an hr batch every 5 s), and each write rewrites the
     * whole prefs file with the plan, the snapshot and the queue. After a restart the next message
     * brings the echo back.
     */
    private static void putAckLocked(Host h, long deviceId, WatchSync.Ack a) {
        if (a == null) return;
        WatchSync.Ack had = acks.get(deviceId);
        if (a.equals(had)) return;
        acks.put(deviceId, a);
        if (a.sameButEcho(had)) return;
        h.prefs().edit().putString(K_WATCH_ACK + deviceId, a.toJson().toString()).apply();
    }

    /** Under LOCK: {@code state} with the watch acks of this moment pinned (GarminLink sends it with WatchSync.asBuilt). */
    private static Map<String, Object> pinned(Map<String, Object> state) {
        if (!acks.isEmpty()) WorkoutWatch.pinAcks(state, new HashMap<>(acks));
        return state;
    }

    /**
     * A JS snapshot with {@code nativeSeq} was accepted (start() or update()): an undo deferred for
     * a watch ({@code ad}) that it covers is done. The refresh that follows sends every watch the new state, and the
     * missing {@code ad} makes it a change for that watch (GarminLink's content key). Under LOCK.
     */
    private static void settleDeferredLocked(Host h, long nativeSeq) {
        for (Map.Entry<Long, WatchSync.Ack> e : acks.entrySet()) {
            WatchSync.Ack done = WatchSync.onSnapshot(e.getValue(), nativeSeq);
            if (done != null) putAckLocked(h, e.getKey(), done);
        }
    }

    /** What a press can change in the derived state (the vibration says whether it did). Under LOCK. */
    private static String fingerprint() {
        WorkoutMirror.Snapshot s = mirror.state();
        if (s == null) return "";
        return s.phase + "|" + s.stepIndex + "|" + s.phaseStartedAt + "|" + s.restEndsAt + "|" + s.pendingReps + "|" + s.pendingWeightKg + "|" + s.lastLogAt
            + "|" + (s.next != null ? s.next.reps + "/" + s.next.weightKg + "/" + s.next.hasReps + s.next.hasWeight : "") + "|" + (s.logged != null ? s.logged.setId + "/" + s.logged.reps : "")
            + "|" + s.pausedAt + "|" + s.holdSec + "|" + s.restSec;
    }

    /** The end-of-rest alarm (exact when allowed: it may start the service, §4.12). */
    static void onAlarm(Context ctx, long endsAt) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            WorkoutMirror.Snapshot s = mirror.state();
            if (!mirror.active() || suspended || pendingSave || s == null || !WorkoutMirror.REST.equals(s.phase) || s.restEndsAt == null) return;
            long now = h.now();
            if (now < s.restEndsAt - EARLY_TOLERANCE_MS) {
                h.armAlarm(s.restEndsAt); // extended (+30) after this alarm was armed
                return;
            }
            SharedPreferences p = h.prefs();
            boolean fresh = now - s.restEndsAt <= STALE_ALERT_MS;
            // Stretch auto pace: the countdowns are quiet (V3-SPEC §9.4 rule 6), no alert and no chime.
            boolean quiet = mirror.autoNow();
            if (fresh && !quiet && p.getLong(K_ALERTED, 0L) != s.restEndsAt && !restTimerOwnsCue(h)) {
                int route = alertRoute(h.appVisible(), h.watchAppOpen());
                // Recorded either way: this rest end gets one decision, also when the watch app closes later.
                p.edit().putLong(K_ALERTED, s.restEndsAt).putBoolean(K_ALERT_SHOWN, route != ALERT_NONE).apply();
                if (route != ALERT_NONE) h.alert(view(h, now), route == ALERT_LOUD);
                else if (chimes(route, mirror.plan().earbudChime, h.headset())) h.chime();
            }
            refreshLocked(h, START_ALWAYS); // REST → GO
        }
    }

    /** The stale-session alarm: nothing touched the session for 3 h, so it is saved natively. */
    static void onStaleAlarm(Context ctx) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            staleArmedFor = 0L; // this alarm has gone off
            if (mirror.active() && !pendingSave) refreshLocked(h, START_NEVER);
        }
    }

    /** The owner swiped the card away (Android 14+, REST / GO / WORKING): not re-posted within its phase (§4.13). */
    static void onDismissed(Context ctx, String phaseKey) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            if (!mirror.active() || pendingSave || phaseKey == null) return;
            h.prefs().edit().putString(K_DISMISSED, phaseKey).apply();
            setLiveCardLocked(h, CARD_NONE);
        }
    }

    /** The alert's body tap: it only dismisses the alert. */
    static void onAlertDismiss(Context ctx) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            cancelAlertLocked(h);
        }
    }

    /**
     * SCREEN_ON / USER_PRESENT (the service's receiver, §4.11): the card is re-posted (its undo
     * offer and LIVE progress catch up); an unlock also clears an alert that has sounded (§4.10).
     */
    static void onScreen(Context ctx, boolean userPresent) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            if (userPresent) cancelAlertLocked(h);
            repostCardLocked(h);
        }
    }

    /** The set id a v3 watch's step key names in the live plan (V3-WORKOUT-UX §2.8); null when none is live or the key is unknown. */
    static String setIdForStepKey(Context ctx, Integer sk) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            if (!mirror.active() || pendingSave) return null;
            return WorkoutWatch.setIdForStepKey(mirror.plan(), sk);
        }
    }

    /** {@code rec} from the watch (§10.6): saved / discarded / failed for this session ends the save grace early. */
    static void onWatchRec(Context ctx, String sid, String st) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            if (sid == null || !("saved".equals(st) || "discarded".equals(st) || "failed".equals(st))) return;
            SharedPreferences p = h.prefs();
            if (sid.equals(p.getString(K_LS, null))) p.edit().remove(K_IDLE_UNTIL).apply();
            if (pendingSave && mirror.plan() != null && sid.equals(mirror.plan().sessionId) && !p.getBoolean(K_SAVED_SHOWN, false)) finishSaveLocked(h);
        }
    }

    /** After a reboot the alarm and the card are gone. */
    static void onBoot(Context ctx) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            if (!mirror.active()) return;
            if (pendingSave) {
                showSavedLocked(h);
                return;
            }
            refreshLocked(h, START_NEVER);
        }
    }

    /**
     * The foreground service could not go foreground (e.g. the Play build's inexact alarm, §4.12):
     * the card is posted as a plain one; the start is retried on the next user action.
     */
    static void onServiceStartFailed(Context ctx) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            if (mirror.active() && !pendingSave) refreshLocked(h, START_NEVER);
        }
    }

    // =========================================================================================
    // The native save (§4.12)
    // =========================================================================================

    /**
     * nativeSave(): the card's [שמירה], its dismissal in DONE, 10 minutes in DONE, or the stale
     * path. Keeps plan, snapshot and queue; tells the watch to save its recording; the SAVED card
     * follows the watch's {@code rec} or {@link #SAVE_GRACE_MS}. Under LOCK.
     */
    private static void nativeSaveLocked(Host h, String reason) {
        if (!mirror.active() || pendingSave) return;
        long now = h.now();
        WorkoutMirror.Snapshot s = mirror.state();
        String sid = mirror.plan().sessionId;
        boolean anyLogged = s.setsDone > 0 || !s.done.isEmpty() || s.logged != null;
        String le = anyLogged ? "save" : "discard";
        pendingSave = true;
        rv++;
        SharedPreferences p = h.prefs();
        boolean alertShown = p.getBoolean(K_ALERT_SHOWN, false);
        p.edit()
            .putBoolean(K_PENDING_SAVE, true)
            .putBoolean(K_SAVED_SHOWN, false)
            .putLong(K_SAVED_AT, now)
            .putString(K_LS, sid)
            .putString(K_LE, le)
            .putLong(K_IDLE_UNTIL, now + IDLE_KEYS_MS)
            .putBoolean(K_ALERT_SHOWN, false)
            .putLong(K_RV, rv)
            .apply();
        h.log("native save (" + reason + "), " + mirror.log().size() + " commands kept");
        h.unschedule(T_LIVE);
        h.unschedule(T_PROMO);
        h.unschedule(T_DONE);
        h.unschedule(T_REPOST);
        h.cancelAlarm();
        h.cancelStale();
        staleArmedFor = 0L;
        if (alertShown) h.cancel(WorkoutNotifications.ID_ALERT);
        h.mediaRelease();
        boolean garmin = p.getBoolean(K_GARMIN, true);
        if (garmin) h.watch(idleMessage(h, now), false);
        if (garmin && h.watchAppOpen()) h.schedule(T_GRACE, SAVE_GRACE_MS, () -> onSaveGrace(h));
        else finishSaveLocked(h);
    }

    private static void onSaveGrace(Host h) {
        synchronized (LOCK) {
            if (pendingSave && !h.prefs().getBoolean(K_SAVED_SHOWN, false)) finishSaveLocked(h);
        }
    }

    /** The grace is over: the service lets go of the card (detached) and the SAVED card replaces it. Under LOCK. */
    private static void finishSaveLocked(Host h) {
        h.unschedule(T_GRACE);
        h.prefs().edit().putBoolean(K_SAVED_SHOWN, true).apply();
        h.stopService(true);
        showSavedLocked(h);
    }

    private static void showSavedLocked(Host h) {
        if (!mirror.active()) return;
        setLiveCardLocked(h, CARD_NONE);
        if (h.canPost()) h.post(WorkoutNotifications.ID_ONGOING, h.saved(mirror.plan(), mirror.state()));
    }

    /** The watch's idle state, with ls / le for 10 minutes after a save or a discard (§10.6). Under LOCK. */
    private static Map<String, Object> idleMessage(Host h, long now) {
        SharedPreferences p = h.prefs();
        String ls = p.getString(K_LS, null);
        String le = p.getString(K_LE, null);
        long until = p.getLong(K_IDLE_UNTIL, 0L);
        if (ls == null || le == null || now >= until) return WorkoutWatch.idle(now, rv);
        return WorkoutWatch.idle(now, rv, ls, le);
    }

    // =========================================================================================
    // Rendering
    // =========================================================================================

    static boolean isStaleAt(long touched, long now) {
        return touched > 0 && now - touched > STALE_SESSION_MS;
    }

    /** When the stale-session alarm goes off for a session last touched at {@code touched} (pure; 0 = never stale, no alarm). */
    static long staleAlarmAt(long touched) {
        return touched > 0 ? touched + STALE_SESSION_MS + STALE_ALARM_SLACK_MS : 0L;
    }

    /** The current display state. Under LOCK, active session. */
    private static WorkoutLiveView view(Host h, long now) {
        return WorkoutLiveView.of(mirror, now);
    }

    /**
     * Every output for a state change (§4.11). Under LOCK. {@code start}: when the foreground
     * service may be started ({@link #START_NEVER} / {@link #START_IF_VISIBLE} / {@link #START_ALWAYS}).
     */
    private static void refreshLocked(Host h, int start) {
        if (!mirror.active() || pendingSave) return;
        long now = h.now();
        if (isStaleAt(touchedAt, now)) {
            nativeSaveLocked(h, "stale");
            return;
        }
        armStaleLocked(h); // also while suspended: a forgotten session ends on its own
        if (suspended) return;
        WorkoutLiveView v = view(h, now);
        WorkoutMirror.Snapshot s = mirror.state();
        rv = Math.max(rv + 1, s.rev);
        SharedPreferences p = h.prefs();
        p.edit().putLong(K_RV, rv).putLong(K_REST_ENDS_AT, restEndOf(s)).apply();

        // The watch first: its reply is what a watch press waits for, so it goes out before the
        // alarm, the card and the media are rebuilt (GarminLink stamps its times at the send).
        if (p.getBoolean(K_GARMIN, true)) h.watch(pinned(WorkoutWatch.state(mirror.plan(), s, now, rv)), true);

        // 0. exactly one ongoing notification: the rest timer's countdown stays hidden
        h.cancel(RestTimerNotifications.ID_COUNTDOWN);

        // 1. the end-of-rest alarm
        if (WorkoutMirror.restRunning(s, now)) h.armAlarm(s.restEndsAt);
        else h.cancelAlarm();

        // 2. the alert goes once the rest is over (next set logged) or extended into the future
        if (p.getBoolean(K_ALERT_SHOWN, false) && (!v.restPhase() || WorkoutMirror.restRunning(s, now))) cancelAlertLocked(h);

        // 3. timers: DONE's autosave (3.0.1: no undo offer to end, §4.7)
        if (v.done()) h.schedule(T_DONE, DONE_AUTOSAVE_MS, () -> onDoneAutosave(h));
        else h.unschedule(T_DONE);

        // 4. the card (through the foreground service)
        postCardLocked(h, v, start);

        // 5. music buttons
        if (p.getBoolean(K_MEDIA, false)) h.media(v);
        else h.mediaRelease();
    }

    /**
     * Only the card 7401 (§4.11): never rv, alarms, media or the watch. At most
     * {@link #MAX_POSTS_PER_MIN} posts a minute; a re-post over the limit waits. Under LOCK.
     */
    private static void repostCardLocked(Host h) {
        if (!mirror.active() || suspended || pendingSave) return;
        long now = h.now();
        if (isStaleAt(touchedAt, now)) return; // the stale alarm saves it
        if (!mayPost(posts, now)) {
            Long first = posts.peekFirst();
            long wait = first != null ? Math.max(1_000L, first + 60_000L - now) : 1_000L;
            h.schedule(T_REPOST, wait, () -> onTimerRepost(h));
            return;
        }
        postCardLocked(h, view(h, now), START_NEVER);
    }

    private static void onTimerRepost(Host h) {
        synchronized (LOCK) {
            repostCardLocked(h);
        }
    }

    private static void onLiveTick(Host h) {
        synchronized (LOCK) {
            if (!h.interactive()) return; // the screen went off: SCREEN_ON starts it again
            repostCardLocked(h);
        }
    }

    private static void onDoneAutosave(Host h) {
        synchronized (LOCK) {
            if (!mirror.active() || pendingSave || !WorkoutMirror.DONE.equals(mirror.state().phase)) return;
            if (h.appVisible()) {
                h.schedule(T_DONE, DONE_AUTOSAVE_MS, () -> onDoneAutosave(h)); // the app's DONE screen is the surface
                return;
            }
            nativeSaveLocked(h, "autosave");
        }
    }

    /** The §4.2 rendering of this session (stored per session id). Under LOCK. */
    private static String styleLocked(Host h) {
        SharedPreferences p = h.prefs();
        WorkoutMirror.Plan plan = mirror.plan();
        String stored = p.getString(K_STYLE, null);
        String prefix = plan.sessionId + "|";
        if (stored != null && stored.startsWith(prefix)) return stored.substring(prefix.length());
        String style = h.liveEligible(plan.notificationStyle, plan.debugForceLive) ? WorkoutNotifications.STYLE_LIVE : WorkoutNotifications.STYLE_CLASSIC;
        p.edit().putString(K_STYLE, prefix + style).apply();
        return style;
    }

    private static void fallBackToClassicLocked(Host h, String why) {
        h.prefs().edit().putString(K_STYLE, mirror.plan().sessionId + "|" + WorkoutNotifications.STYLE_CLASSIC).apply();
        if (!fallbackLogged) {
            fallbackLogged = true;
            h.log("LIVE card not promoted (" + why + "): CLASSIC for this session");
        }
    }

    /** "Watch not recording" (§4.6): the watch should record, one is known, and its app is not open. */
    private static boolean noRecording(Host h) {
        WorkoutMirror.Plan plan = mirror.plan();
        return plan.garmin && plan.garminRecord && h.prefs().getBoolean(K_GARMIN, true) && h.watchKnown() && !h.watchAppOpen();
    }

    /** Builds and posts 7401 from {@code v}, honouring a dismissal (§4.13). Under LOCK. */
    private static void postCardLocked(Host h, WorkoutLiveView v, int start) {
        SharedPreferences p = h.prefs();
        String dismissedKey = p.getString(K_DISMISSED, null);
        String key = v.phaseKey();
        if (key.equals(dismissedKey)) return;
        if (dismissedKey != null) {
            // the next LOG after a dismissal: re-posted without a promotion request until Spotter is opened
            p.edit().remove(K_DISMISSED).putBoolean(K_NO_PROMO, true).apply();
        }
        if (!h.canPost()) {
            setLiveCardLocked(h, CARD_NONE);
            return;
        }
        boolean fgs = h.serviceRunning();
        long now = h.now();
        String card;
        Notification n;
        boolean live = false;
        if (v.done()) {
            n = h.done(v, fgs);
            card = CARD_CLASSIC;
        } else {
            boolean requestPromotion = !p.getBoolean(K_NO_PROMO, false);
            live = WorkoutNotifications.STYLE_LIVE.equals(styleLocked(h));
            boolean norec = noRecording(h);
            n = h.card(v, live, requestPromotion, fgs, norec);
            if (live && !mirror.plan().debugForceLive && !h.promotable(n)) {
                fallBackToClassicLocked(h, "not promotable");
                live = false;
                n = h.card(v, false, false, fgs, norec);
            }
            card = CARD_CLASSIC;
        }
        posts.addLast(now);
        while (posts.size() > MAX_POSTS_PER_MIN * 2) posts.pollFirst();
        h.post(WorkoutNotifications.ID_ONGOING, n);
        if (!fgs && (start == START_ALWAYS || (start == START_IF_VISIBLE && h.appVisible()))) h.startService();
        if (live) {
            if (h.interactive()) h.schedule(T_LIVE, LIVE_TICK_MS, () -> onLiveTick(h));
            String sid = mirror.plan().sessionId;
            if (sid.equals(p.getString(K_PROMOTED, null))) {
                card = CARD_PROMOTED;
            } else if (!p.getBoolean(K_NO_PROMO, false)) {
                if (Boolean.TRUE.equals(h.promoted(WorkoutNotifications.ID_ONGOING))) {
                    p.edit().putString(K_PROMOTED, sid).apply();
                    card = CARD_PROMOTED;
                } else {
                    h.schedule(T_PROMO, PROMOTION_CHECK_MS, () -> onPromotionCheck(h, sid));
                }
            }
        } else {
            h.unschedule(T_LIVE);
        }
        setLiveCardLocked(h, card);
    }

    /** The second FLAG_PROMOTED_ONGOING check (§4.2): not promoted → CLASSIC for the session. */
    private static void onPromotionCheck(Host h, String sid) {
        synchronized (LOCK) {
            if (!mirror.active() || pendingSave || suspended || !sid.equals(mirror.plan().sessionId)) return;
            if (!WorkoutNotifications.STYLE_LIVE.equals(styleLocked(h))) return;
            Boolean promoted = h.promoted(WorkoutNotifications.ID_ONGOING);
            if (promoted == null) return; // not posted (dismissed, notifications off): decided at the next post
            if (promoted) {
                h.prefs().edit().putString(K_PROMOTED, sid).apply();
                setLiveCardLocked(h, CARD_PROMOTED);
                return;
            }
            if (mirror.plan().debugForceLive) return; // screenshots of the LIVE layout without promotion
            fallBackToClassicLocked(h, "FLAG_PROMOTED_ONGOING missing");
            postCardLocked(h, view(h, h.now()), START_NEVER);
        }
    }

    private static void setLiveCardLocked(Host h, String card) {
        SharedPreferences p = h.prefs();
        if (card.equals(p.getString(K_LIVE_CARD, null))) return;
        p.edit().putString(K_LIVE_CARD, card).apply();
        h.emitCard(card);
    }

    private static void cancelAlertLocked(Host h) {
        SharedPreferences p = h.prefs();
        if (!p.getBoolean(K_ALERT_SHOWN, false)) return;
        h.cancel(WorkoutNotifications.ID_ALERT);
        p.edit().putBoolean(K_ALERT_SHOWN, false).apply();
    }

    private static void unscheduleAll(Host h) {
        h.unschedule(T_LIVE);
        h.unschedule(T_PROMO);
        h.unschedule(T_DONE);
        h.unschedule(T_GRACE);
        h.unschedule(T_REPOST);
    }

    /** Builds the current card for the service's startForeground (null: no session, or saved). */
    static Notification currentNotification(Context ctx) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            if (!mirror.active() || suspended || pendingSave) return null;
            WorkoutLiveView v = view(h, h.now());
            if (v.done()) return h.done(v, true);
            boolean live = WorkoutNotifications.STYLE_LIVE.equals(styleLocked(h));
            return h.card(v, live, !h.prefs().getBoolean(K_NO_PROMO, false), true, noRecording(h));
        }
    }

    /** The current watch state message (Garmin 'hello' / heartbeat). */
    static Map<String, Object> watchState(Context ctx) {
        Host h = host(ctx);
        synchronized (LOCK) {
            ensureLoaded(h);
            long now = h.now();
            if (mirror.active() && suspended && !pendingSave) return WorkoutWatch.idleSuspended(now, rv, mirror.plan().sessionId);
            if (!mirror.active() || suspended || pendingSave) return idleMessage(h, now);
            return pinned(WorkoutWatch.state(mirror.plan(), mirror.state(), now, rv));
        }
    }

    /** A rest timer rest is active that this session does not show (its own alert is the cue). Under LOCK. */
    private static boolean restTimerOwnsCue(Host h) {
        long timer = h.restTimerActiveEndsAt();
        return timerOwnsCue(timer, timer > 0L && coversRest(h.prefs(), h.now(), timer));
    }

    /** Under LOCK: arms the stale alarm for the current touchedAt (re-armed only when it moved). */
    private static void armStaleLocked(Host h) {
        if (touchedAt == staleArmedFor) return;
        long at = staleAlarmAt(touchedAt);
        if (at <= 0L) return;
        h.armStale(at);
        staleArmedFor = touchedAt;
    }

    // =========================================================================================
    // JSON for the bridge
    // =========================================================================================

    static JSONArray toJs(List<WorkoutMirror.Command> list) {
        return WorkoutSessionJson.commands(list);
    }
}
