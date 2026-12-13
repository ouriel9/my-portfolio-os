package app.forma.training;

import android.content.ActivityNotFoundException;
import android.content.Context;
import android.content.Intent;
import android.content.SharedPreferences;
import android.content.pm.PackageManager;
import android.net.Uri;
import android.os.Handler;
import android.os.Looper;
import android.os.SystemClock;
import com.garmin.android.connectiq.ConnectIQ;
import com.garmin.android.connectiq.IQApp;
import com.garmin.android.connectiq.IQDevice;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Phone side of the Garmin Connect IQ companion (watch protocol v1, docs/V2-CONTRACTS.md §7;
 * notes and limits in docs/NATIVE-V2.md). Uses the Connect IQ Mobile SDK in WIRELESS mode, which
 * talks to the watch through the Garmin Connect app:
 * <ul>
 *   <li>runs from app start while the watch toggle is on, so a 'hello' always gets an answer;</li>
 *   <li>sends {t:'state'} on every session change, on the watch's 'hello' and 30 s after the last
 *       delivery while a workout is active ({t:'state', ph:'idle'} when it ends or none is open);
 *       each send is stamped when it goes out, a failed one is retried, and a state the watch
 *       already has is not sent again unless it is owed as a reply (sync design, N1);</li>
 *   <li>queues the watch's {t:'cmd'} presses like notification buttons (source 'watch');</li>
 *   <li>reports a status for Settings (getGarminStatus);</li>
 *   <li>Garmin phase 2b (docs/V3-CONTRACTS.md "Garmin 2b"): hands {t:'hr'} and {t:'rec'} to
 *       WatchMetrics (the plugin's 'metrics' event), puts the heart-rate ack ({@code hg} /
 *       {@code hn}) on every state it sends, and asks the watch once per session to open Spotter
 *       when no message arrived 20 s after the start (V3-SPEC §7.9);</li>
 *   <li>sync v4 (D38, the sync design §5): a watch at level 4 ({@code av} 4, or any message with
 *       {@code ws}) sends its presses as one acknowledged batch ({@code cs}), which
 *       WorkoutSession.pressWatchBatch applies; each send to it carries the sync keys
 *       ({@link #outgoing}), and an older watch gets the state without them;</li>
 *   <li>tennis on the watch (the tennis design §5.2, §5.4): a match summary ({t:'tennis'}) goes to
 *       TennisStore and JS hears 'tennis'; the watch that sent it gets {@code tk} [mid, v, hg, hn]
 *       on a forced reply and on every state sent to it for {@link #TENNIS_ACK_MS}
 *       ({@link TennisAcks}). Tennis traffic does not count as the watch app showing the workout
 *       ({@link #showsWorkout}).</li>
 * </ul>
 * Garmin Connect missing, too old, or the SDK failing in any way only makes the status
 * 'unavailable': nothing here may break the workout. Every SDK call runs on the main thread
 * (the SDK creates Handlers and registers its receiver there).
 */
final class GarminLink {

    static final String APP_ID = "d486cfd7-3e24-43ad-9edf-33c6edf910d5"; // CONNECT_IQ_APP_ID in src/native/workoutSession.ts
    static final String GCM_PACKAGE = "com.garmin.android.apps.connectmobile";

    /** A device that has had no state delivered for this long gets the current one again (forced). */
    static final long HEARTBEAT_MS = 30_000L;
    /** The heartbeat looks again at most this often (a device it cannot reach is not polled in a loop). */
    private static final long HEARTBEAT_MIN_MS = 1_000L;
    /** The same command again within this long is a duplicate delivery (X16; tested in GarminLinkTest). */
    static final long DEDUPE_MS = 1_500L;
    /**
     * A send without the SDK's callback after this long counts as failed (enforced by a timer, so
     * a lost callback cannot hold the device's next state back).
     */
    static final long SEND_TIMEOUT_MS = 6_000L;
    /**
     * A send whose status has not come this long after it went to the SDK is taken to get none, so
     * it stops holding its place among the statuses owed (well past the 6-8 s a message crossing
     * another one can take, CIQQA-4866). See {@link Lane#statusOf}.
     */
    static final long STATUS_LOST_MS = 20_000L;
    /** A failed send is tried again this many times, this long apart, unless a newer state waits. */
    static final int SEND_RETRIES = 2;
    static final long RETRY_SEND_MS = 500L;
    /** After a failed start (Garmin Connect updating, its service not answering): retry 30 s, 60 s, … up to 5 min. */
    private static final long RETRY_MIN_MS = 30_000L;
    private static final long RETRY_MAX_MS = 5L * 60_000L;
    /** A start that has not reached onSdkReady after this long counts as failed. */
    private static final long START_TIMEOUT_MS = 60_000L;
    /**
     * An app-info request without an answer is not repeated sooner than this. Garmin Connect may
     * never answer one (e.g. while it is in the background), and the Settings status poll and the
     * heartbeat would otherwise pile up requests and listeners in the SDK.
     */
    static final long APP_INFO_RETRY_MS = 15_000L;
    /**
     * The watch app has a Connect IQ Store listing. While it is sideloaded (not published),
     * ConnectIQ.openStore() would land on an empty store page, so "open the watch app" opens
     * Garmin Connect instead.
     */
    static final boolean STORE_LISTED = false;

    /**
     * The watch app counts as open this long after its last message. During a workout it says
     * hello at least every 30 s (garmin/source/Session.mc {@code ALIVE_MS}), so a lost message or
     * two is covered. Exit app on the watch (and, best effort, any other way out) sends 'bye', which
     * ends this at once; a watch app closed without one counts as open for at most this long.
     */
    static final long WATCH_APP_OPEN_MS = 75_000L;

    /** V3-SPEC §7.9: a focus session that has not heard from the watch app this long after its start asks the watch to open it. */
    static final long OPEN_APP_AFTER_MS = 20_000L;
    /** The SDK not ready yet at that moment: looked at again this many times, OPEN_APP_AFTER_MS apart. */
    private static final int OPEN_APP_TRIES = 3;
    /** openWatchApp() resolves with 'no-answer' when Garmin Connect has not answered within this long. */
    static final long OPEN_APP_TIMEOUT_MS = 15_000L;
    /** The watch app's feature level in its hello: 3 = one-tap map, recording and heart rate (Garmin 2b). */
    static final int WATCH_APP_V3 = 3;

    /** How long a watch gets the {@code tk} of a summary on every state sent to it (the tennis design §5.2). */
    static final long TENNIS_ACK_MS = 10L * 60_000L;

    private static final String PREFS = "garmin_link";
    private static final String K_OPEN_ASKED = "openAskedSid";
    private static final String K_OPEN_RESULT = "openResult";

    interface StatusCallback {
        void onStatus(String state, String device);
    }

    interface OpenCallback {
        /** 'prompt-shown' | 'prompt-not-shown' | 'not-installed' | 'already-running' | 'failed' | 'no-answer' | 'no-watch' | 'unavailable'. */
        void onResult(String status);
    }

    private static GarminLink instance;
    /**
     * elapsedRealtime of the last valid message (hello or cmd) from the watch app, 0 = none. Only
     * a message proves the app is open: a sendMessage reports success once the watch has it, also
     * when the app is closed (it waits in the app's mailbox).
     */
    private static volatile long watchHeardAt;
    /** Garmin Connect knows a watch (the card's "watch not recording" hint needs one). */
    private static volatile boolean anyDevice;
    /** The watch app's feature level per device, from its hellos. */
    private static final Levels levels = new Levels();

    static synchronized GarminLink get(Context ctx) {
        if (instance == null) instance = new GarminLink(ctx.getApplicationContext());
        return instance;
    }

    private enum Sdk {
        OFF,
        STARTING,
        READY,
        UNAVAILABLE,
    }

    private final Context app;
    private final Handler main = new Handler(Looper.getMainLooper());

    // ---- main thread only --------------------------------------------------------------------
    private ConnectIQ ciq;
    private Sdk sdk = Sdk.OFF;
    /** Bumped on every start and teardown: callbacks of an older start are ignored. */
    private int generation;
    private long startingSince;
    /** UNAVAILABLE only because Garmin Connect is not installed (retried as soon as it is). */
    private boolean gcmMissing;
    private long retryDelayMs = RETRY_MIN_MS;
    private long nextRetryAt;
    private final Map<Long, IQDevice> devices = new LinkedHashMap<>();
    /** Per device: the watch app as Garmin Connect reported it (null = not known yet). */
    private final Map<Long, IQApp> apps = new HashMap<>();
    private final Map<Long, Boolean> installed = new HashMap<>();
    /** Per device: its send path (one message in flight, what waits, retries). */
    private final Map<Long, Lane> lanes = new HashMap<>();
    /** Identifies each transmit (never reused in this process, so a late callback of an earlier SDK start matches nothing). */
    private int sends;
    /** Per device: when the unanswered app-info request was sent (elapsedRealtime). */
    private final Map<Long, Long> appInfoAskedAt = new HashMap<>();
    private final Latest latest = new Latest();
    /** Per device: the tennis summary ack its states carry ({@code tk}). */
    private final TennisAcks tennisAcks = new TennisAcks();
    private boolean sessionActive;
    private WorkoutWatch.Message lastCmd;
    private long lastCmdAt;
    private int openTries;

    private GarminLink(Context app) {
        this.app = app;
    }

    // =========================================================================================
    // Called from WorkoutSession / the plugin (any thread)
    // =========================================================================================

    /**
     * The watch's newest 'state' (WorkoutWatch.state / idle); {@code active}: a workout is running.
     * On the main thread (a card, music or watch press, an alarm) it is handled at once, so the
     * reply to a watch press leaves without waiting for a post; from another thread (the plugin)
     * it is posted. A posted state can then arrive after a newer inline one: {@link Latest} drops
     * it by its {@code rv}.
     */
    void onSessionChanged(Map<String, Object> state, boolean active) {
        if (Looper.myLooper() == Looper.getMainLooper()) applySessionChange(state, active);
        else main.post(() -> applySessionChange(state, active));
    }

    /** Main thread. */
    private void applySessionChange(Map<String, Object> state, boolean active) {
        if (!latest.offer(state)) return; // older than the state already held
        boolean wasActive = sessionActive;
        sessionActive = active;
        if (!enabled()) return;
        ensureStarted();
        maybeRetry();
        sendToAll();
        if (active && !wasActive) {
            scheduleHeartbeat();
            openTries = 0;
            main.removeCallbacks(openCheck);
            main.postDelayed(openCheck, OPEN_APP_AFTER_MS);
        }
    }

    /**
     * The newest state for the watch (pure, GarminLinkTest). WorkoutSession bumps {@code rv} on
     * every change, so a state with a lower {@code rv} than the one held is older and is dropped.
     * An equal {@code rv} is taken: WorkoutSession.watchState (a hello, the heartbeat) rebuilds the
     * current state without a bump.
     */
    static final class Latest {
        Map<String, Object> state;
        Long rv;

        /** True when {@code s} is now the state held. */
        boolean offer(Map<String, Object> s) {
            if (s == null) return false;
            Long r = rvOf(s);
            if (!accept(rv, r)) return false;
            state = s;
            if (r != null) rv = r;
            return true;
        }
    }

    /** {@code rv} of a state, or null when it has none. */
    static Long rvOf(Map<?, ?> state) {
        Object v = state != null ? state.get("rv") : null;
        return v instanceof Number ? ((Number) v).longValue() : null;
    }

    /** A state with revision {@code rv} may replace the one held at {@code latestRv}: not older. */
    static boolean accept(Long latestRv, Long rv) {
        return latestRv == null || rv == null || rv >= latestRv;
    }

    void setEnabled(boolean on) {
        if (!on) watchHeardAt = 0L;
        main.post(() -> {
            if (on) {
                ensureStarted();
                maybeRetry();
            } else {
                main.removeCallbacks(heartbeat);
                main.removeCallbacks(openCheck);
                teardown();
            }
        });
    }

    /** The Spotter watch app is open on a watch, so it gives the rest-end buzz itself (any thread). */
    static boolean watchAppOpen(Context ctx) {
        return WorkoutSession.garminEnabled(ctx) && watchAppOpenAt(watchHeardAt, SystemClock.elapsedRealtime());
    }

    /** Garmin Connect lists at least one watch for Spotter (any thread). */
    static boolean anyWatchKnown() {
        return anyDevice;
    }

    /** 'v3' (records and streams heart rate), 'v2', or null before the watch app said hello (getGarminStatus): the watch heard last. */
    static String watchAppVersion() {
        return versionOf(levels.last());
    }

    /** The feature level of the watch app on device {@code id} (its last hello), or null before one. */
    static Integer levelOf(long id) {
        return levels.of(id);
    }

    /** 'v3', 'v2' or null for a level (pure, GarminLinkTest). */
    static String versionOf(Integer av) {
        return av == null ? null : av >= WATCH_APP_V3 ? "v3" : "v2";
    }

    /**
     * The watch app's feature level per device (pure, GarminLinkTest): the {@code av} of its last
     * hello, 2 when a hello had none (a v2 watch app). Two watches can run different versions, so
     * what one says never decides what the other gets. Any thread.
     */
    static final class Levels {
        private final Map<Long, Integer> byDevice = new ConcurrentHashMap<>();
        private volatile Long last;

        void onHello(long id, Integer av) {
            byDevice.put(id, av != null ? av : 2);
            last = id;
        }

        /** D38: a message carrying {@code ws} comes from a watch app at sync level 4 or above. */
        void atLeast(long id, int level) {
            byDevice.merge(id, level, Math::max);
            last = id;
        }

        Integer of(long id) {
            return byDevice.get(id);
        }

        /** The level of the device that said hello last, or null before any hello. */
        Integer last() {
            Long id = last;
            return id == null ? null : byDevice.get(id);
        }
    }

    /** The last open request: {sid, status, at} as JSON text, or null (getGarminStatus). */
    String lastOpenRequest() {
        return prefs().getString(K_OPEN_RESULT, null);
    }

    /**
     * Pure (GarminLinkTest): ask the watch to open Spotter for {@code sid} (the session that may ask,
     * WorkoutSession.openWatchAppSession) only when the app is not open and this session has not
     * asked before: once per session (V3-SPEC §7.9).
     */
    static boolean shouldAskToOpen(String sid, String askedSid, boolean appOpen) {
        return sid != null && !sid.isEmpty() && !appOpen && !sid.equals(askedSid);
    }

    /** Pure (GarminLinkTest): the SDK's IQOpenApplicationStatus name as the plugin reports it. */
    static String openStatus(String sdkName) {
        if (sdkName == null) return "failed";
        switch (sdkName) {
            case "PROMPT_SHOWN_ON_DEVICE":
                return "prompt-shown";
            case "PROMPT_NOT_SHOWN_ON_DEVICE":
                return "prompt-not-shown";
            case "APP_IS_NOT_INSTALLED":
                return "not-installed";
            case "APP_IS_ALREADY_RUNNING":
                return "already-running";
            default:
                return "failed";
        }
    }

    /**
     * openWatchApp() (V3-SPEC §7.9): asks the first connected watch that may have the app to open
     * it (ConnectIQ.openApplication; the watch shows its own prompt). Resolves on the main thread.
     */
    void openWatchApp(OpenCallback cb) {
        main.post(() -> openApplication(null, cb));
    }

    private SharedPreferences prefs() {
        return app.getSharedPreferences(PREFS, Context.MODE_PRIVATE);
    }

    /** 20 s after a focus session started: the once-per-session open request (main thread). */
    private final Runnable openCheck = new Runnable() {
        @Override
        public void run() {
            if (!sessionActive || !enabled()) return;
            if (sdk != Sdk.READY) {
                if (++openTries < OPEN_APP_TRIES) main.postDelayed(this, OPEN_APP_AFTER_MS);
                maybeRetry();
                return;
            }
            String sid = WorkoutSession.openWatchAppSession(app);
            String asked = prefs().getString(K_OPEN_ASKED, null);
            if (!shouldAskToOpen(sid, asked, watchAppOpenAt(watchHeardAt, SystemClock.elapsedRealtime()))) return;
            prefs().edit().putString(K_OPEN_ASKED, sid).apply(); // once, whatever the answer
            openApplication(sid, status -> { });
        }
    };

    /** Main thread. {@code sid}: the session an automatic request is for (null: the plugin call). */
    private void openApplication(String sid, OpenCallback cb) {
        final boolean[] done = {false};
        final OpenCallback once = status -> {
            if (done[0]) return;
            done[0] = true;
            recordOpen(sid, status);
            cb.onResult(status);
        };
        if (!enabled() || sdk != Sdk.READY || ciq == null) {
            once.onResult("unavailable");
            return;
        }
        refreshDevices();
        IQDevice target = null;
        for (IQDevice d : devices.values()) {
            if (d.getStatus() != IQDevice.IQDeviceStatus.CONNECTED) continue;
            if (Boolean.FALSE.equals(installed.get(d.getDeviceIdentifier()))) continue;
            target = d;
            break;
        }
        if (target == null) {
            once.onResult("no-watch");
            return;
        }
        main.postDelayed(() -> once.onResult("no-answer"), OPEN_APP_TIMEOUT_MS);
        try {
            ciq.openApplication(target, appFor(target.getDeviceIdentifier()), (device, a, status) -> main.post(() -> once.onResult(openStatus(status != null ? status.name() : null))));
        } catch (Exception | LinkageError e) {
            once.onResult("failed");
        }
    }

    private void recordOpen(String sid, String status) {
        try {
            org.json.JSONObject o = new org.json.JSONObject().put("status", status).put("at", System.currentTimeMillis()).put("auto", sid != null);
            if (sid != null) o.put("sid", sid);
            prefs().edit().putString(K_OPEN_RESULT, o.toString()).apply();
        } catch (org.json.JSONException | RuntimeException ignored) {
            // the status only
        }
    }

    /** Pure (JUnit-tested): a message from the watch app arrived within {@link #WATCH_APP_OPEN_MS}. */
    static boolean watchAppOpenAt(long heardAt, long now) {
        return heardAt > 0L && now >= heardAt && now - heardAt <= WATCH_APP_OPEN_MS;
    }

    /** Resolves on the main thread. */
    void status(StatusCallback cb) {
        main.post(() -> {
            if (!enabled()) {
                cb.onStatus("disabled", null);
                return;
            }
            ensureStarted();
            maybeRetry(); // Garmin Connect installed meanwhile: at once; a failed start: on the backoff
            if (sdk == Sdk.READY) refreshDevices();
            reportStatus(cb);
        });
    }

    /**
     * Opens Garmin Connect (where the watch's Connect IQ apps are managed), else its Play listing.
     * The watch app's own store page only once it is published ({@link #STORE_LISTED}).
     */
    void openStore(Runnable done) {
        main.post(() -> {
            boolean opened = false;
            if (STORE_LISTED && sdk == Sdk.READY && ciq != null) {
                try {
                    opened = ciq.openStore(APP_ID);
                } catch (Exception | LinkageError e) {
                    opened = false;
                }
            }
            if (!opened) {
                Intent i = app.getPackageManager().getLaunchIntentForPackage(GCM_PACKAGE);
                if (i == null) i = new Intent(Intent.ACTION_VIEW, Uri.parse("market://details?id=" + GCM_PACKAGE));
                i.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK);
                try {
                    app.startActivity(i);
                } catch (ActivityNotFoundException | SecurityException e) {
                    // no store either: nothing to open
                }
            }
            done.run();
        });
    }

    // =========================================================================================
    // SDK lifecycle (main thread)
    // =========================================================================================

    private boolean enabled() {
        return WorkoutSession.garminEnabled(app);
    }

    private boolean gcmInstalled() {
        try {
            app.getPackageManager().getPackageInfo(GCM_PACKAGE, 0);
            return true;
        } catch (PackageManager.NameNotFoundException e) {
            return false;
        } catch (RuntimeException e) {
            return false;
        }
    }

    private void ensureStarted() {
        if (sdk != Sdk.OFF) return;
        // Checked first: without Garmin Connect the SDK reports an error after registering its
        // receiver, and with autoUI it would show a dialog. Neither is wanted.
        if (!gcmInstalled()) {
            sdk = Sdk.UNAVAILABLE;
            gcmMissing = true;
            return;
        }
        gcmMissing = false;
        sdk = Sdk.STARTING;
        startingSince = SystemClock.elapsedRealtime();
        final int gen = ++generation;
        try {
            if (ciq == null) ciq = ConnectIQ.getInstance(app, ConnectIQ.IQConnectType.WIRELESS);
            ciq.initialize(app, false, new ConnectIQ.ConnectIQListener() {
                @Override
                public void onSdkReady() {
                    if (gen != generation) return;
                    sdk = Sdk.READY;
                    retryDelayMs = RETRY_MIN_MS;
                    refreshDevices(); // listens for 'hello' also with no workout open (answered with ph:'idle')
                    if (sessionActive) {
                        sendToAll();
                        scheduleHeartbeat();
                    }
                }

                @Override
                public void onInitializeError(ConnectIQ.IQSdkErrorStatus status) {
                    if (gen != generation) return;
                    failed();
                }

                @Override
                public void onSdkShutDown() {
                    if (gen != generation) return;
                    // Garmin Connect's service went away (an update, a crash). The SDK keeps its binding,
                    // which normally reconnects by itself (onSdkReady again); if it does not within
                    // START_TIMEOUT_MS, maybeRetry() starts over.
                    sdk = Sdk.STARTING;
                    startingSince = SystemClock.elapsedRealtime();
                    clearDevices();
                }
            });
        } catch (Exception | LinkageError e) {
            // e.g. a missing runtime dependency or an SDK / Garmin Connect mismatch
            failed();
        }
    }

    /** A start failed: UNAVAILABLE until the next retry (exponential backoff). */
    private void failed() {
        sdk = Sdk.UNAVAILABLE;
        clearDevices();
        nextRetryAt = SystemClock.elapsedRealtime() + retryDelayMs;
        retryDelayMs = Math.min(retryDelayMs * 2, RETRY_MAX_MS);
    }

    /**
     * Called from every session change, the heartbeat and the status poll: a start that hangs
     * counts as failed, and a failed one starts over once its backoff has passed (or at once when
     * Garmin Connect was missing and is installed now).
     */
    private void maybeRetry() {
        if (!enabled()) return;
        long now = SystemClock.elapsedRealtime();
        if (sdk == Sdk.STARTING && now - startingSince > START_TIMEOUT_MS) failed();
        if (sdk != Sdk.UNAVAILABLE) return;
        if (gcmMissing ? !gcmInstalled() : now < nextRetryAt) return;
        teardown(); // the failed attempt's receiver and binding first, so they are never doubled
        ensureStarted();
    }

    /** Ends the SDK instance (receiver, binding, listeners), whatever state it reached. */
    private void teardown() {
        generation++; // its onSdkShutDown (and any late callback) is ignored
        if (ciq != null) {
            try {
                ciq.shutdown(app); // also unregisterAllForEvents(); throws when never initialized
            } catch (Exception | LinkageError ignored) {
                // not initialized: nothing registered
            }
        }
        sdk = Sdk.OFF;
        clearDevices();
    }

    private void clearDevices() {
        devices.clear();
        anyDevice = false;
        apps.clear();
        installed.clear();
        lanes.clear();
        appInfoAskedAt.clear();
    }

    /** Known (paired) devices: listen for status changes and watch-app messages, ask whether the app is installed. */
    private void refreshDevices() {
        if (sdk != Sdk.READY || ciq == null) return;
        List<IQDevice> known;
        try {
            known = ciq.getKnownDevices();
        } catch (Exception | LinkageError e) {
            return;
        }
        if (known == null) return;
        for (IQDevice d : known) {
            if (d == null) continue;
            long id = d.getDeviceIdentifier();
            boolean isNew = !devices.containsKey(id);
            devices.put(id, d);
            try {
                d.setStatus(ciq.getDeviceStatus(d));
            } catch (Exception | LinkageError ignored) {
                // keep the last status
            }
            if (isNew) {
                try {
                    ciq.registerForDeviceEvents(d, deviceListener);
                } catch (Exception | LinkageError ignored) {
                    // status changes will be picked up on the next refresh
                }
                try {
                    ciq.registerForAppEvents(d, appFor(id), appListener);
                } catch (Exception | LinkageError ignored) {
                    // retried on the next refresh
                    devices.remove(id);
                    continue;
                }
            }
            if (d.getStatus() == IQDevice.IQDeviceStatus.CONNECTED && installed.get(id) == null) requestAppInfo(d);
        }
        anyDevice = !devices.isEmpty();
    }

    /** Asks Garmin Connect whether the watch app is installed; at most one unanswered request per device per {@link #APP_INFO_RETRY_MS}. */
    private void requestAppInfo(IQDevice d) {
        final long id = d.getDeviceIdentifier();
        long now = SystemClock.elapsedRealtime();
        if (!appInfoDue(appInfoAskedAt.get(id), now)) return;
        appInfoAskedAt.put(id, now);
        final int gen = generation;
        try {
            ciq.getApplicationInfo(APP_ID, d, new ConnectIQ.IQApplicationInfoListener() {
                @Override
                public void onApplicationInfoReceived(IQApp a) {
                    if (gen != generation) return; // an earlier SDK start: its maps are gone
                    appInfoAskedAt.remove(id);
                    apps.put(id, a);
                    installed.put(id, a == null || a.getStatus() != IQApp.IQAppStatus.NOT_INSTALLED);
                    sendTo(id, true); // (re)connected: the watch app may have missed states meanwhile
                }

                @Override
                public void onApplicationNotInstalled(String applicationId) {
                    if (gen != generation) return;
                    appInfoAskedAt.remove(id);
                    installed.put(id, false);
                }
            });
        } catch (Exception | LinkageError ignored) {
            // unknown: messages are still attempted; asked again after APP_INFO_RETRY_MS
        }
    }

    /** Pure (JUnit-tested): no request yet, or the last one is {@link #APP_INFO_RETRY_MS} old without an answer. */
    static boolean appInfoDue(Long askedAt, long now) {
        return askedAt == null || now - askedAt >= APP_INFO_RETRY_MS;
    }

    private IQApp appFor(long id) {
        IQApp a = apps.get(id);
        return a != null ? a : new IQApp(APP_ID);
    }

    private final ConnectIQ.IQDeviceEventListener deviceListener = (device, status) -> {
        IQDevice d = devices.get(device.getDeviceIdentifier());
        if (d == null) return;
        d.setStatus(status);
        if (status == IQDevice.IQDeviceStatus.CONNECTED) {
            installed.remove(d.getDeviceIdentifier()); // re-check: the app may have been installed meanwhile
            requestAppInfo(d);
            sendTo(d.getDeviceIdentifier(), true); // it may have missed states while away
        } else {
            Lane lane = lanes.get(d.getDeviceIdentifier());
            if (lane != null) lane.drop(); // that send will not complete: nothing waits for it
        }
    };

    private final ConnectIQ.IQApplicationEventListener appListener = (device, iqApp, messages, status) -> {
        if (status != ConnectIQ.IQMessageStatus.SUCCESS || messages == null) return;
        long id = device != null ? device.getDeviceIdentifier() : -1L;
        if (id >= 0) installed.put(id, true); // it talks to us, so it is installed
        for (Object raw : messages) onWatchMessage(id, raw);
    };

    private void onWatchMessage(long deviceId, Object raw) {
        WorkoutWatch.Message m = WorkoutWatch.parse(raw);
        if (m == null) return;
        if (m.isBye()) {
            watchHeardAt = 0L; // the watch app is closing: the phone alerts at rest end again, at once
            return;
        }
        // the app is open (see watchAppOpen), unless the message is tennis: then the watch shows the match
        if (showsWorkout(m)) watchHeardAt = SystemClock.elapsedRealtime();
        // no device on the message (the SDK gave none) with one watch known: it is that watch (its
        // level and its ack are per device)
        if (deviceId < 0 && devices.size() == 1) deviceId = devices.keySet().iterator().next();
        int mark = deviceId >= 0 ? laneOf(deviceId).started : 0;
        handle(deviceId, m);
        answer(deviceId, m, mark);
    }

    /** What a message does on the phone; {@link #answer} replies to it. Main thread. */
    private void handle(long deviceId, WorkoutWatch.Message m) {
        noteLevel(levels, deviceId, m);
        if (m.ws != null) {
            // D38: a level-4 watch app. Its batch carries its own echo; any other message updates it.
            if (m.isBatch()) {
                WorkoutSession.pressWatchBatch(app, deviceId, m, System.currentTimeMillis()); // cs bypasses isDuplicate: q decides
                return;
            }
            WorkoutSession.onWatchMessage(app, deviceId, m.ws, m.t0, System.currentTimeMillis());
        }
        if (m.isTennis()) {
            onTennis(deviceId, m.tennis); // answered with a forced state that carries tk (answer)
            return;
        }
        if (m.isHr() || m.isRec()) onMetrics(m); // Garmin 2b: stored for JS, the 'metrics' event
        if (m.isRec()) {
            WorkoutSession.onWatchRec(app, m.sid, m.st); // §10.6: the recording's fate ends the save grace
            return;
        }
        if (m.isHr() || m.isHello()) return;
        if (!m.isCmd()) return;
        long now = SystemClock.elapsedRealtime();
        if (isDuplicate(lastCmd, lastCmdAt, m, now)) return; // delivered twice: answered, not applied again
        lastCmd = m;
        lastCmdAt = now;
        if (m.sk != null) {
            // v3 log / nreps (V3-WORKOUT-UX §2.8): the set sk names in the plan this phone holds. A
            // key the plan does not know (a stale watch) drops the press; the answer shows the plan.
            String id = WorkoutSession.setIdForStepKey(app, m.sk);
            if (id == null) return;
            Press p = pressFor(m);
            WorkoutSession.pressWatch(app, p.c, p.v, id, p.r, m.ph);
            return;
        }
        WorkoutSession.press(app, m.c, m.v, WorkoutMirror.SRC_WATCH, null);
    }

    /**
     * The current state goes back to the watch that sent {@code m}, forced (also when it has that
     * state already), unless a send to it started while {@code m} was handled: that send is the
     * answer. See {@link #replyTo} and {@link #replyDue}. Main thread.
     */
    private void answer(long deviceId, WorkoutWatch.Message m, int mark) {
        int kind = replyTo(m);
        if (kind == REPLY_NONE) return;
        if (deviceId < 0) {
            // no device on the message (the SDK gave none): a hello or a command still gets its answer, on every watch
            if (kind == REPLY_PACED) return;
            latest.offer(WorkoutSession.watchState(app));
            for (Long id : new ArrayList<>(devices.keySet())) sendTo(id, true);
            return;
        }
        if (!replyDue(kind, laneOf(deviceId), mark, SystemClock.elapsedRealtime())) return;
        latest.offer(WorkoutSession.watchState(app));
        sendTo(deviceId, true);
    }

    /** No answer (bye). */
    static final int REPLY_NONE = 0;
    /** Answered with the current state, forced. */
    static final int REPLY = 1;
    /** Answered like {@link #REPLY}, but at most every {@link #HR_REPLY_MS} (a heart-rate batch). */
    static final int REPLY_PACED = 2;
    /**
     * A heart-rate batch comes every 5 s; answering each would put a phone message on the link every
     * 5 s, where a watch press would cross it. Its ack (on every state) is answered this often at
     * most, and only when nothing else went to that watch meanwhile.
     */
    static final long HR_REPLY_MS = 15_000L;

    /**
     * How a watch message is answered (pure, GarminLinkTest): every command (applied, rejected,
     * a duplicate delivery, a set the plan does not know), every hello (the watch's ALIVE hello must
     * be answered even when nothing changed) and every recording change get the current state;
     * a heart-rate batch gets it paced ({@link #REPLY_PACED}) for its ack; bye gets nothing.
     */
    static int replyTo(WorkoutWatch.Message m) {
        if (m == null || m.isBye()) return REPLY_NONE;
        return m.isHr() ? REPLY_PACED : REPLY;
    }

    /**
     * Pure (GarminLinkTest): the answer must still be sent. Not when a send to the device started
     * while the message was handled ({@code lane.started} moved past {@code mark}): the press's own
     * refresh went out first and carries its result. A paced answer also waits while a send is in
     * flight or one started within {@link #HR_REPLY_MS}.
     */
    static boolean replyDue(int kind, Lane lane, int mark, long now) {
        if (kind == REPLY_NONE || lane.started != mark) return false;
        if (kind == REPLY_PACED) return lane.flight == 0 && (lane.flightAt <= 0L || now - lane.flightAt >= HR_REPLY_MS);
        return true;
    }

    /**
     * Pure (GarminLinkTest): the message counts as the watch app showing the phone workout
     * ({@link #watchAppOpen}: the phone then leaves the rest-end alert to the watch). Not a tennis
     * summary, nor the heart rate or recording of a match ({@code tw…}): during a match the watch
     * shows tennis and Session's buzzes are muted, so the phone must alert itself (the tennis
     * design §5.4, §6.2). Nor the recorder's refusal of a phone session while a match records
     * ({@code rec failed err:'busy'}, §6.2), nor any message marked {@code tn:1} (the watch app
     * says tennis is on its screen).
     */
    static boolean showsWorkout(WorkoutWatch.Message m) {
        if (m == null || m.isTennis() || m.tennisOnTop) return false;
        if ((m.isHr() || m.isRec()) && WorkoutWatch.isTennisSid(m.sid)) return false;
        return !(m.isRec() && m.rec != null && "failed".equals(m.rec.st) && WorkoutWatch.ERR_BUSY.equals(m.rec.err));
    }

    /**
     * A match summary: stored (TennisStore), JS told ('tennis') when it is new, and the watch that
     * sent it ({@code deviceId}; every known watch when the SDK named none) gets its {@code tk} from
     * now on for {@link #TENNIS_ACK_MS}. A summary that could not be written gets none, so the watch
     * sends it again. Main thread.
     */
    private void onTennis(long deviceId, WorkoutWatch.Tennis t) {
        TennisStore.Received r = TennisStore.get(app).receive(t, System.currentTimeMillis());
        if (r.ack) {
            long now = SystemClock.elapsedRealtime();
            if (deviceId >= 0) tennisAcks.put(deviceId, t.mid, r.v, now);
            else for (Long id : devices.keySet()) tennisAcks.put(id, t.mid, r.v, now);
        }
        if (r.stored) WorkoutSessionPlugin.emitTennis(t.mid, t.v);
    }

    /**
     * The tennis summary acks per device (pure, GarminLinkTest): the newest one put for a device is
     * on every state sent to it for {@link #TENNIS_ACK_MS} after it was put. A summary the watch
     * sends again puts it again, so a lost reply is mended by the next state (a hello's answer, the
     * heartbeat) or by the next resend. Kept in memory: after a restart of the phone's process the
     * watch's resend brings it back. Main thread.
     */
    static final class TennisAcks {
        private final Map<Long, TennisAck> byDevice = new HashMap<>();

        void put(long deviceId, String mid, int v, long now) {
            byDevice.put(deviceId, new TennisAck(mid, v, now));
        }

        /** The ack device {@code deviceId} gets at {@code now}, or null (none, or older than {@link #TENNIS_ACK_MS}). */
        TennisAck of(long deviceId, long now) {
            TennisAck a = byDevice.get(deviceId);
            if (a == null) return null;
            if (now - a.at >= TENNIS_ACK_MS || now < a.at) {
                byDevice.remove(deviceId);
                return null;
            }
            return a;
        }
    }

    /** One summary ack: the match, the revision acknowledged, when (elapsedRealtime). */
    static final class TennisAck {
        final String mid;
        final int v;
        final long at;

        TennisAck(String mid, int v, long at) {
            this.mid = mid;
            this.v = v;
            this.at = at;
        }
    }

    /**
     * {@code msg} with {@code tk: [mid, v, hg, hn]} (pure, GarminLinkTest): the summary ack and the
     * heart-rate ack of the match ({@code hr}, WatchMetrics.ackFor(mid); -1, -1 when nothing is
     * stored), so the watch drops the summary and rewinds the match's stream if the phone missed
     * lines. {@code msg} itself when {@code tk} is null. Changes {@code msg} in place.
     */
    static Map<String, Object> withTennisAck(Map<String, Object> msg, TennisAck tk, int[] hr) {
        if (msg == null || tk == null) return msg;
        List<Object> l = new ArrayList<>(4);
        l.add(tk.mid);
        l.add(tk.v);
        l.add(hr != null ? hr[0] : -1);
        l.add(hr != null ? hr[1] : -1);
        msg.put("tk", l);
        return msg;
    }

    /** An hr batch or a rec change: WatchMetrics stores it; JS hears it as 'metrics'. Main thread. */
    private void onMetrics(WorkoutWatch.Message m) {
        long now = System.currentTimeMillis();
        WatchMetrics store = WatchMetrics.get(app);
        WatchMetrics.Update u = m.isHr() ? store.onHr(m.hr, now) : store.onRec(m.rec, now);
        if (u != null) WorkoutSessionPlugin.emitMetrics(u.toJson());
    }

    /** The mirror press a set-bound watch command makes: name, value and reps (pure, GarminLinkTest). */
    static final class Press {
        final String c;
        final Double v;
        final Double r;

        Press(String c, Double v, Double r) {
            this.c = c;
            this.v = v;
            this.r = r;
        }
    }

    /**
     * {@code log {sk}} → LOG; {@code nreps {v, sk}} → SET_NEXT {r: v}; auto pace (V3-CONTRACTS
     * §14.3): {@code hold {v, sk}} → setHold {v}; {@code ae} / {@code as} → autoEnd / autoStart.
     * The caller adds the set id {@code sk} names.
     */
    static Press pressFor(WorkoutWatch.Message m) {
        if (WorkoutMirror.C_NEXT.equals(m.c)) return new Press(WorkoutMirror.C_NEXT, null, m.v);
        if (WorkoutMirror.C_SET_HOLD.equals(m.c)) return new Press(WorkoutMirror.C_SET_HOLD, m.v, null);
        return new Press(m.c, null, null);
    }

    /**
     * Pure (GarminLinkTest, AC-U10): {@code m} repeats the last command (same name, value, set and
     * state revision) within {@link #DEDUPE_MS}. Values, not deltas (V3-SPEC §5.1), so a real second
     * press always differs.
     */
    static boolean isDuplicate(WorkoutWatch.Message last, long lastAt, WorkoutWatch.Message m, long now) {
        return m != null && m.sameAs(last) && now >= lastAt && now - lastAt < DEDUPE_MS;
    }

    // =========================================================================================
    // Sending (main thread)
    // =========================================================================================

    private void sendToAll() {
        if (sdk != Sdk.READY) return;
        for (Long id : new ArrayList<>(devices.keySet())) sendTo(id);
    }

    private void sendTo(long id) {
        sendTo(id, false);
    }

    /**
     * At most one message in flight per device; the newest state goes next, built and stamped at
     * the moment it is sent. {@code force}: this send must happen even when it waits for one in
     * flight (a reply).
     */
    private void sendTo(long id, boolean force) {
        if (sdk != Sdk.READY || ciq == null || latest.state == null) return;
        IQDevice d = devices.get(id);
        if (d == null || d.getStatus() != IQDevice.IQDeviceStatus.CONNECTED) return;
        if (Boolean.FALSE.equals(installed.get(id))) return;
        Lane lane = laneOf(id);
        // What this device gets (its level, its ack), built now: the content key is of that message.
        Map<String, Object> msg = outgoingTo(id, latest.state, ackFor(latest.state), WorkoutSession.watchAck(app, id), levels.of(id), System.currentTimeMillis());
        TennisAck tk = tennisAcks.of(id, SystemClock.elapsedRealtime());
        withTennisAck(msg, tk, tk != null ? WatchMetrics.get(app).ackFor(tk.mid) : null);
        String key = contentKey(msg, WorkoutWatch.anchorsOf(latest.state));
        if (!lane.want(key, force)) return;
        if (++sends == 0) sends = 1;
        final int token = sends;
        lane.begin(token, key, force, SystemClock.elapsedRealtime());
        main.postDelayed(() -> onSent(id, token, false), SEND_TIMEOUT_MS);
        lane.issued(token, SystemClock.elapsedRealtime());
        try {
            ciq.sendMessage(d, appFor(id), msg, (device, a, status) -> {
                boolean ok = status == ConnectIQ.IQMessageStatus.SUCCESS;
                if (Looper.myLooper() == Looper.getMainLooper()) onStatus(id, ok);
                else main.post(() -> onStatus(id, ok));
            });
        } catch (Exception | LinkageError e) {
            lane.unissued(token); // refused at once: no status will come for it
            onSent(id, token, false);
        }
    }

    /**
     * The SDK's status of a send to device {@code id}. The SDK keeps one send listener per device
     * and app, and the status names no message, so after a timeout the late status of the earlier
     * send reaches the newer send's listener: it is credited to the oldest send still owed one
     * ({@link Lane#statusOf}), never to the newer send. Main thread.
     */
    private void onStatus(long id, boolean ok) {
        Lane lane = lanes.get(id);
        if (lane == null) return; // the SDK started over meanwhile
        onSent(id, lane.statusOf(SystemClock.elapsedRealtime()), ok);
    }

    private Lane laneOf(long id) {
        Lane lane = lanes.get(id);
        if (lane == null) {
            lane = new Lane();
            lanes.put(id, lane);
        }
        return lane;
    }

    /** Transmit {@code token} to device {@code id} ended: delivered ({@code ok}), failed or timed out. Main thread. */
    private void onSent(long id, int token, boolean ok) {
        Lane lane = lanes.get(id);
        if (lane == null) return; // the SDK started over meanwhile
        int next = lane.end(token, ok, SystemClock.elapsedRealtime());
        if (next == Lane.SEND) {
            sendTo(id, lane.takeForce());
        } else if (next == Lane.RETRY) {
            main.postDelayed(() -> {
                if (lanes.get(id) == lane && lane.retryDue(token)) sendTo(id, lane.takeForce());
            }, RETRY_SEND_MS);
        }
    }

    /** The heart-rate ack of the state's session (V3-SPEC §7.3) when one is stored. */
    private int[] ackFor(Map<String, Object> state) {
        Object sid = state.get("sid");
        return sid instanceof String ? WatchMetrics.get(app).ackFor((String) sid) : null;
    }

    /**
     * The level a send to a device uses (pure, GarminLinkTest): the one it told ({@link Levels}),
     * else {@link WorkoutWatch#SYNC_LEVEL} when an ack is stored for it, since only a v4 message
     * stores one. The levels live in memory: after the phone's process restarts, a v4 watch keeps
     * getting {@code cy} instead of dropping to legacy until it speaks.
     */
    static Integer sendLevel(Integer known, WatchSync.Ack stored) {
        return known != null ? known : stored != null ? (Integer) WorkoutWatch.SYNC_LEVEL : null;
    }

    /** The sync ack a send of {@code state} to device {@code deviceId} carries (pure): {@link WatchSync#asBuilt}. */
    static WatchSync.Ack syncAck(Map<String, Object> state, long deviceId, WatchSync.Ack live) {
        return WatchSync.asBuilt(WorkoutWatch.pinnedAck(state, deviceId), live);
    }

    /** The level message {@code m} tells of device {@code deviceId} (pure): a hello sets it, any message with {@code ws} raises it to at least 4. */
    static void noteLevel(Levels levels, long deviceId, WorkoutWatch.Message m) {
        if (m.isHello()) levels.onHello(deviceId, m.av);
        if (m.ws != null) levels.atLeast(deviceId, WorkoutWatch.SYNC_LEVEL);
    }

    /**
     * What a send of {@code state} to device {@code id} transmits (pure): {@link #outgoing} at the
     * level the device gets ({@link #sendLevel}: {@code known}, the level it told, or its stored
     * ack's) with the sync ack it gets ({@link #syncAck}: {@code live}, its WatchAck now, as the state
     * was built).
     */
    static Map<String, Object> outgoingTo(long id, Map<String, Object> state, int[] hrAck, WatchSync.Ack live, Integer known, long now) {
        return outgoing(state, hrAck, syncAck(state, id, live), sendLevel(known, live), now);
    }

    /** {@link #outgoing} for a device whose level is not known (no sync keys). */
    static Map<String, Object> outgoing(Map<String, Object> state, int[] ack, long now) {
        return outgoing(state, ack, null, null, now);
    }

    /**
     * What one send to one device transmits (pure, GarminLinkTest): a copy of {@code state} with
     * its clock keys ({@code ts el rl wt}) stamped at {@code now} from the state's anchors, and the
     * heart-rate ack. D38: a device at {@code level} ≥ {@link WorkoutWatch#SYNC_LEVEL} also gets
     * {@code cy} (an idle state too) and its sync keys from {@code sync} ({@code aw aq ad}, and
     * with a plan {@code tp tw tr}: WatchSync.put); a device below it, or of unknown level, gets
     * the state without the v4 keys (WorkoutWatch.stripV4).
     */
    static Map<String, Object> outgoing(Map<String, Object> state, int[] ack, WatchSync.Ack sync, Integer level, long now) {
        Map<String, Object> m = new LinkedHashMap<>(state);
        WorkoutWatch.Anchors a = WorkoutWatch.anchorsOf(state);
        WorkoutWatch.stamp(m, a, now);
        if (level == null || level < WorkoutWatch.SYNC_LEVEL) {
            WorkoutWatch.stripV4(m);
        } else {
            m.put("cy", 1);
            WatchSync.put(m, a != null ? a.startedAt : null, sync, now);
        }
        return ack != null ? WorkoutWatch.withAck(m, ack[0], ack[1]) : m;
    }

    /**
     * Keys that change with the clock or ride along (the revision, times, echoes, the heart-rate
     * ack): a state that differs from the last one delivered only in these is not sent again unless
     * forced. Time itself is judged by the state's anchors instead (see {@link #contentKey}).
     */
    static final Set<String> CLOCK_KEYS = Collections.unmodifiableSet(new HashSet<>(Arrays.asList("ts", "el", "rl", "wt", "rv", "tp", "tw", "tr", "hg", "hn")));

    /**
     * What a state shows, for the "already delivered" check (pure, GarminLinkTest): every key but
     * {@link #CLOCK_KEYS}, in key order, and the state's anchors. With the anchors in it, a moved
     * rest end (+30 s, which only changes {@code rl}) still counts as a change, while time
     * passing does not.
     */
    static String contentKey(Map<String, Object> state) {
        return contentKey(state, WorkoutWatch.anchorsOf(state));
    }

    /**
     * The key of a message built for one device ({@link #outgoing}: no anchors of its own) with the
     * anchors {@code a} of the state it was built from. Its sync keys count: a new {@code aq},
     * {@code aw} or {@code ad} is a change for that watch (each batch's answer is forced anyway;
     * a deferred undo that ends needs no forced push). So does a tennis {@code tk}, by its match and
     * revision: its heart-rate ack rides along like {@code hg} / {@code hn}.
     */
    static String contentKey(Map<String, Object> state, WorkoutWatch.Anchors a) {
        if (state == null) return null;
        StringBuilder b = new StringBuilder();
        for (String k : new TreeSet<>(state.keySet())) {
            if (CLOCK_KEYS.contains(k)) continue;
            Object val = state.get(k);
            if ("tk".equals(k) && val instanceof List && ((List<?>) val).size() >= 2) val = ((List<?>) val).subList(0, 2);
            String v = String.valueOf(val);
            b.append(k).append('=').append(v.length()).append(':').append(v).append(';');
        }
        if (a != null) b.append('@').append(a.key());
        return b.toString();
    }

    /**
     * How long until device's heartbeat is due (pure, GarminLinkTest): {@link #HEARTBEAT_MS} after
     * the last delivery to it or the last heartbeat asked of it, whichever is later; at once when
     * neither happened. 0 or less: due.
     */
    static long heartbeatIn(long deliveredAt, long beatAt, long now) {
        long last = Math.max(deliveredAt, beatAt);
        return last <= 0L ? 0L : last + HEARTBEAT_MS - now;
    }

    /**
     * One device's send path (pure, GarminLinkTest). One message in flight at a time; a state that
     * changes meanwhile waits ({@code pending}) and goes as soon as the one in flight ends, and a
     * forced send asked meanwhile ({@code pendingForce}) survives that wait. A state whose
     * {@link #contentKey} equals the last one delivered is not sent unless forced. A failed send (the
     * SDK's status, or no callback within {@link #SEND_TIMEOUT_MS}) is tried again
     * {@link #SEND_RETRIES} times, {@link #RETRY_SEND_MS} apart, unless a newer state waits, which
     * then goes instead. A status is credited to the send it is about ({@link #statusOf}), not to
     * whichever send is in flight when it comes.
     */
    static final class Lane {
        static final int IDLE = 0;
        /** Send the newest state now, forced as {@link #takeForce} says. */
        static final int SEND = 1;
        /** Send the newest state again after {@link #RETRY_SEND_MS} (when {@link #retryDue}). */
        static final int RETRY = 2;

        /** The transmit in flight, 0 = none. */
        int flight;
        String flightKey;
        boolean flightForced;
        /** When the last transmit started (elapsedRealtime; 0 = none yet). */
        long flightAt;
        /** Transmits started so far (an answer is not owed when one started while its message was handled). */
        int started;
        boolean pending;
        boolean pendingForce;
        int retries;
        /** The failed transmit a scheduled retry is for, 0 = none. */
        int retryOf;
        /** The content key of the last state delivered, and when (elapsedRealtime; 0 = never). */
        String deliveredKey;
        long deliveredAt;
        /** When the heartbeat last asked for a send to this device (0 = never). */
        long beatAt;
        /**
         * Transmits handed to the SDK whose status has not come yet, oldest first: {token, when}.
         * The SDK keeps one send listener per device and app and its status names no message, so
         * a status belongs to the oldest of these (the SDK sends to a device in order).
         */
        final ArrayDeque<long[]> owed = new ArrayDeque<>();
        /**
         * A status came while {@link #flight} flew and was credited to an older send that had
         * already ended. Statuses come in order, so when the flight's timer then ends it with its
         * own status still owed, a status of an older send never came and that one was the
         * flight's: it is owed none any more. Otherwise one lost status would credit every later
         * status to the send before it, each send ending only by its timer, for as long as sends
         * follow each other within {@link #STATUS_LOST_MS}.
         */
        boolean stray;

        /** Transmit {@code token} went to the SDK at {@code now}: a status is owed for it. */
        void issued(int token, long now) {
            giveUp(now); // bounded even when the SDK never reports
            owed.addLast(new long[] {token, now});
        }

        /** Statuses owed longer than {@link #STATUS_LOST_MS} will not come. */
        private void giveUp(long now) {
            while (!owed.isEmpty() && now - owed.peekFirst()[1] > STATUS_LOST_MS) owed.pollFirst();
        }

        /** The SDK refused transmit {@code token} at once (it threw): no status will come for it. */
        void unissued(int token) {
            owed.removeIf(e -> e[0] == token);
        }

        /**
         * The transmit a status that just came is about (0 = none owed): the oldest one owed a
         * status, once those owed for longer than {@link #STATUS_LOST_MS} are given up. The caller
         * ends it ({@link #end}); a late status of a transmit that already ended changes nothing.
         */
        int statusOf(long now) {
            giveUp(now);
            long[] e = owed.pollFirst();
            int token = e != null ? (int) e[0] : 0;
            if (token != 0 && flight != 0 && token != flight) stray = true;
            return token;
        }

        private boolean owes(int token) {
            for (long[] e : owed) if (e[0] == token) return true;
            return false;
        }

        /**
         * A send of a state with content {@code key} is asked for. True: transmit now
         * ({@link #begin}); false: it waits for the one in flight, or the device already has it.
         */
        boolean want(String key, boolean force) {
            if (flight != 0) {
                pending = true;
                if (force) pendingForce = true;
                return false;
            }
            boolean go = force || key == null || !key.equals(deliveredKey);
            // it goes in place of a retry that waits (the retry itself clears retryOf first): its own tries
            if (go && retryOf != 0) retries = 0;
            return go;
        }

        void begin(int token, String key, boolean force, long now) {
            started++;
            flight = token;
            flightKey = key;
            flightForced = force;
            flightAt = now;
            pending = false;
            pendingForce = false;
            retryOf = 0;
            stray = false;
        }

        /** Transmit {@code token} ended; returns {@link #IDLE}, {@link #SEND} or {@link #RETRY}. */
        int end(int token, boolean ok, long now) {
            if (token == 0 || token != flight) return IDLE; // a late callback, or the timeout of one that already ended
            if (stray && owes(token)) unissued(token); // its timer, after its status went to an older send (stray)
            stray = false;
            flight = 0;
            if (ok) {
                retries = 0;
                deliveredKey = flightKey;
                deliveredAt = now;
                return pending || pendingForce ? SEND : IDLE;
            }
            if (flightForced) pendingForce = true; // what failed was owed to the watch: still owed
            if (pending) {
                retries = 0; // a newer state goes instead, with its own tries
                return SEND;
            }
            if (retries < SEND_RETRIES) {
                retries++;
                pending = true;
                retryOf = token;
                return RETRY;
            }
            retries = 0;
            pendingForce = false;
            return IDLE;
        }

        /** The retry scheduled after transmit {@code token} failed is still wanted (no send started since). */
        boolean retryDue(int token) {
            return flight == 0 && retryOf == token && token != 0;
        }

        /** Whether the waiting send is forced; clears what waited. */
        boolean takeForce() {
            boolean f = pendingForce;
            pending = false;
            pendingForce = false;
            retryOf = 0;
            return f;
        }

        /** The device went away: its send in flight will not complete, nothing waits, no status is owed. */
        void drop() {
            flight = 0;
            retryOf = 0;
            retries = 0;
            owed.clear();
            stray = false;
        }
    }

    /**
     * While a workout runs, a device that has had nothing delivered for {@link #HEARTBEAT_MS} gets
     * the current state, forced (content suppression would otherwise hold back an unchanged one):
     * 30 s after the last delivery to it, not every 30 s.
     */
    private final Runnable heartbeat = new Runnable() {
        @Override
        public void run() {
            if (!sessionActive || !enabled()) return;
            long next = HEARTBEAT_MS;
            if (sdk == Sdk.READY) {
                refreshDevices();
                long now = SystemClock.elapsedRealtime();
                boolean rebuilt = false;
                for (Long id : new ArrayList<>(devices.keySet())) {
                    Lane lane = laneOf(id);
                    long wait = heartbeatIn(lane.deliveredAt, lane.beatAt, now);
                    if (wait <= 0L) {
                        if (!rebuilt) latest.offer(WorkoutSession.watchState(app)); // also refreshes what depends on time
                        rebuilt = true;
                        lane.beatAt = now;
                        sendTo(id, true);
                        wait = HEARTBEAT_MS;
                    }
                    next = Math.min(next, wait);
                }
            } else {
                maybeRetry();
            }
            main.postDelayed(this, Math.max(HEARTBEAT_MIN_MS, next));
        }
    };

    private void scheduleHeartbeat() {
        main.removeCallbacks(heartbeat);
        main.postDelayed(heartbeat, HEARTBEAT_MS);
    }

    // =========================================================================================
    // Status (main thread)
    // =========================================================================================

    private void reportStatus(StatusCallback cb) {
        if (sdk == Sdk.UNAVAILABLE) {
            cb.onStatus("unavailable", null);
            return;
        }
        if (sdk != Sdk.READY) {
            cb.onStatus("searching", null);
            return;
        }
        IQDevice missing = null;
        for (IQDevice d : devices.values()) {
            if (d.getStatus() != IQDevice.IQDeviceStatus.CONNECTED) continue;
            Boolean ok = installed.get(d.getDeviceIdentifier());
            if (Boolean.TRUE.equals(ok)) {
                cb.onStatus("connected", name(d));
                return;
            }
            if (Boolean.FALSE.equals(ok) && missing == null) missing = d;
        }
        if (missing != null) cb.onStatus("app-missing", name(missing));
        else cb.onStatus("searching", null);
    }

    private static String name(IQDevice d) {
        String n = d.getFriendlyName();
        return n != null && !n.trim().isEmpty() ? n.trim() : "Garmin";
    }
}
