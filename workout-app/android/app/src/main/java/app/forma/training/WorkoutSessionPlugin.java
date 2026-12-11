package app.forma.training;

import android.Manifest;
import android.app.Activity;
import android.content.Context;
import android.content.Intent;
import android.os.Build;
import android.provider.Settings;
import android.webkit.WebView;
import androidx.core.app.NotificationManagerCompat;
import com.getcapacitor.Bridge;
import com.getcapacitor.JSObject;
import com.getcapacitor.PermissionState;
import com.getcapacitor.Plugin;
import com.getcapacitor.PluginCall;
import com.getcapacitor.PluginMethod;
import com.getcapacitor.WebViewListener;
import com.getcapacitor.annotation.CapacitorPlugin;
import com.getcapacitor.annotation.Permission;
import com.getcapacitor.annotation.PermissionCallback;
import java.lang.ref.WeakReference;
import java.util.List;
import org.json.JSONArray;
import org.json.JSONObject;

/**
 * JS bridge of the live-workout session (contract: WorkoutSessionBridge in
 * src/native/workoutSession.ts; JS side: src/native/workoutSession.android.ts). Registered in
 * MainActivity. The work happens in WorkoutSession (and LiveActivityNotifications for the live
 * activity, docs/V3-CONTRACTS.md §10.4); this class only parses calls, reports whether Spotter is
 * on screen, forwards native presses as 'event', the card's rendering as 'card', the live
 * activity's presses as 'activity' and a stored watch tennis summary as 'tennis', and opens the
 * route a notification asks for.
 */
@CapacitorPlugin(
    name = "WorkoutSession",
    permissions = { @Permission(strings = { Manifest.permission.POST_NOTIFICATIONS }, alias = WorkoutSessionPlugin.NOTIFICATIONS) }
)
public class WorkoutSessionPlugin extends Plugin {

    static final String NOTIFICATIONS = "notifications";

    private static volatile WeakReference<WorkoutSessionPlugin> instance;
    private static volatile boolean appVisible;

    /** Route to open once the page has loaded (cold start from the notification). Main thread. */
    private String pendingRoute;

    // ---- lifecycle ---------------------------------------------------------------------------

    @Override
    public void load() {
        instance = new WeakReference<>(this);
        Context ctx = getContext();
        // A new JS context: commands queued but not acknowledged are delivered again on the next drain.
        WorkoutSession.onBridgeLoaded(ctx);
        // With the watch toggle on, the companion runs from app start, so a watch app opened with no
        // workout open gets its idle state in reply to 'hello'.
        if (WorkoutSession.garminEnabled(ctx)) GarminLink.get(ctx).setEnabled(true);
        Activity a = getActivity();
        pendingRoute = a != null ? routeOf(a.getIntent()) : null;
        if (pendingRoute != null && a != null) a.getIntent().removeExtra(WorkoutNotifications.EXTRA_ROUTE);
        getBridge()
            .addWebViewListener(
                new WebViewListener() {
                    @Override
                    public void onPageStarted(WebView webView) {
                        // A reload in the same bridge (location.reload(), renderer restart): commands the
                        // old page drained but never acknowledged are delivered again.
                        WorkoutSession.onPageStarted(getContext());
                    }

                    @Override
                    public void onPageLoaded(WebView webView) {
                        String r = pendingRoute;
                        pendingRoute = null;
                        if (r != null) navigate(r);
                    }
                }
            );
    }

    @Override
    protected void handleOnResume() {
        appVisible = true;
        // The foreground service may only start while Spotter is on screen (Android 12+).
        WorkoutSession.onAppVisible(getContext());
    }

    /** Not onPause: a paused but visible activity (split screen, a dialog) still plays the in-app cue. */
    @Override
    protected void handleOnStop() {
        appVisible = false;
    }

    @Override
    protected void handleOnDestroy() {
        appVisible = false;
        WeakReference<WorkoutSessionPlugin> ref = instance;
        if (ref != null && ref.get() == this) instance = null;
    }

    @Override
    protected void handleOnNewIntent(Intent intent) {
        String r = routeOf(intent);
        if (r != null) navigate(r);
    }

    static boolean isAppVisible() {
        return appVisible;
    }

    /** The routes a notification may open: focus mode, the live activity and its End form. */
    static String routeOf(Intent i) {
        return i == null ? null : routeOf(i.getStringExtra(WorkoutNotifications.EXTRA_ROUTE));
    }

    /** The same allow-list on the route string (a hash path: no query string, wouter keeps it in the path). */
    static String routeOf(String r) {
        if (WorkoutNotifications.ROUTE_FOCUS.equals(r)) return r;
        if (LiveActivityNotifications.ROUTE_LIVE.equals(r) || LiveActivityNotifications.ROUTE_LIVE_END.equals(r)) return r;
        return null;
    }

    /** The card's rendering changed: 'promoted' | 'classic' | 'none' (§10.3). */
    static void emitCard(String liveCard) {
        WeakReference<WorkoutSessionPlugin> ref = instance;
        WorkoutSessionPlugin p = ref != null ? ref.get() : null;
        if (p == null) return;
        JSObject data = new JSObject();
        data.put("liveCard", liveCard);
        p.notifyListeners("card", data);
    }

    /** The live activity's Pause / Resume (§10.4), also kept for activityDrain(). */
    static void emitActivity(JSONArray commands) {
        WeakReference<WorkoutSessionPlugin> ref = instance;
        WorkoutSessionPlugin p = ref != null ? ref.get() : null;
        if (p == null || commands.length() == 0) return;
        JSObject data = new JSObject();
        data.put("commands", commands);
        p.notifyListeners("activity", data);
    }

    /**
     * Garmin 2b: an hr batch or a rec change from the watch, as stored by WatchMetrics:
     * {@code {sid, g, at, bpm?, kcal?, rec?}}. JS drains getWatchMetrics() on it (throttled).
     */
    static void emitMetrics(JSONObject update) {
        WeakReference<WorkoutSessionPlugin> ref = instance;
        WorkoutSessionPlugin p = ref != null ? ref.get() : null;
        if (p == null || update == null) return;
        try {
            p.notifyListeners("metrics", JSObject.fromJSONObject(update));
        } catch (org.json.JSONException ignored) {
            // a plain object: cannot fail
        }
    }

    /** Tennis on the watch (the tennis design §5.4): a match summary was stored, {@code {mid, v}}. JS lists and acknowledges it. */
    static void emitTennis(String mid, int v) {
        WeakReference<WorkoutSessionPlugin> ref = instance;
        WorkoutSessionPlugin p = ref != null ? ref.get() : null;
        if (p == null || mid == null) return;
        JSObject data = new JSObject();
        data.put("mid", mid);
        data.put("v", v);
        p.notifyListeners("tennis", data);
    }

    /** Hash-router navigation (wouter); a focus sub-page (details) is kept. */
    private void navigate(String route) {
        Bridge b = getBridge();
        if (b == null) return;
        String js =
            "(function(){var r=" + JSONObject.quote(route) + ";var h=location.hash||'';" +
            "if(h!=='#'+r&&h.indexOf('#'+r+'/')!==0){location.hash=r;}})()";
        b.eval(js, null);
    }

    /** Native presses → JS (the same commands stay queued until a snapshot acknowledges them). */
    static void emitCommands(List<WorkoutMirror.Command> commands) {
        WeakReference<WorkoutSessionPlugin> ref = instance;
        WorkoutSessionPlugin p = ref != null ? ref.get() : null;
        if (p == null || commands.isEmpty()) return;
        JSObject data = new JSObject();
        data.put("commands", WorkoutSession.toJs(commands));
        p.notifyListeners("event", data);
    }

    // ---- session -----------------------------------------------------------------------------

    @PluginMethod
    public void start(PluginCall call) {
        JSObject plan = call.getObject("plan");
        JSObject snapshot = call.getObject("snapshot");
        if (plan == null || snapshot == null) {
            call.reject("plan and snapshot are required", "INVALID_ARGUMENT");
            return;
        }
        JSObject r = new JSObject();
        r.put("accepted", WorkoutSession.start(getContext(), plan, snapshot));
        call.resolve(r);
    }

    @PluginMethod
    public void update(PluginCall call) {
        JSObject snapshot = call.getObject("snapshot");
        if (snapshot == null) {
            call.reject("snapshot is required", "INVALID_ARGUMENT");
            return;
        }
        WorkoutSession.UpdateResult result = WorkoutSession.update(getContext(), snapshot);
        JSObject r = new JSObject();
        r.put("accepted", result == WorkoutSession.UpdateResult.ACCEPTED);
        // No session (e.g. dropped after 3 h untouched while a focus page stayed open): JS calls start() again.
        r.put("needsStart", result == WorkoutSession.UpdateResult.NO_SESSION);
        call.resolve(r);
    }

    /** stop(o?: {nativeSeq?, reason?: 'save' | 'discard' | 'end'}) (§10.3). */
    @PluginMethod
    public void stop(PluginCall call) {
        Double seq = call.getDouble("nativeSeq");
        String reason = call.getString("reason");
        if (reason != null && !"save".equals(reason) && !"discard".equals(reason) && !"end".equals(reason)) reason = null;
        WorkoutSession.stop(getContext(), seq != null && !seq.isNaN() ? (Long) Math.round(seq) : null, reason);
        call.resolve();
    }

    @PluginMethod
    public void refreshCard(PluginCall call) {
        JSObject r = new JSObject();
        r.put("liveCard", WorkoutSession.refreshCard(getContext()));
        call.resolve(r);
    }

    @PluginMethod
    public void restore(PluginCall call) {
        try {
            call.resolve(JSObject.fromJSONObject(WorkoutSession.restore(getContext())));
        } catch (org.json.JSONException e) {
            JSObject r = new JSObject();
            r.put("active", false);
            r.put("pendingSave", false);
            call.resolve(r);
        }
    }

    /** The Live Updates switch of Spotter (Android 16+), else the app's notification settings. */
    @PluginMethod
    public void openPromotionSettings(PluginCall call) {
        boolean opened = Build.VERSION.SDK_INT >= 36 && open(new Intent(Settings.ACTION_APP_NOTIFICATION_PROMOTION_SETTINGS));
        if (!opened) opened = open(new Intent(Settings.ACTION_APP_NOTIFICATION_SETTINGS));
        JSObject r = new JSObject();
        r.put("opened", opened);
        call.resolve(r);
    }

    @PluginMethod
    public void openSettings(PluginCall call) {
        JSObject r = new JSObject();
        r.put("opened", open(new Intent(Settings.ACTION_APP_NOTIFICATION_SETTINGS)));
        call.resolve(r);
    }

    private boolean open(Intent i) {
        Context ctx = getContext();
        i.putExtra(Settings.EXTRA_APP_PACKAGE, ctx.getPackageName()).addFlags(Intent.FLAG_ACTIVITY_NEW_TASK);
        try {
            Activity a = getActivity();
            if (a != null) a.startActivity(i);
            else ctx.startActivity(i);
            return true;
        } catch (RuntimeException e) {
            return false;
        }
    }

    // ---- live activity (7404 / 7405, §10.4) ----------------------------------------------------

    @PluginMethod
    public void activityStart(PluginCall call) {
        if (!LiveActivityNotifications.start(getContext(), call.getData())) {
            call.reject("sid, type, label and startedAt are required", "INVALID_ARGUMENT");
            return;
        }
        call.resolve();
    }

    @PluginMethod
    public void activityUpdate(PluginCall call) {
        LiveActivityNotifications.update(getContext(), call.getData());
        call.resolve();
    }

    @PluginMethod
    public void activityStop(PluginCall call) {
        LiveActivityNotifications.stop(getContext(), call.getString("sid"));
        call.resolve();
    }

    @PluginMethod
    public void activityDrain(PluginCall call) {
        JSObject r = new JSObject();
        r.put("commands", LiveActivityNotifications.drain(getContext()));
        call.resolve(r);
    }

    @PluginMethod
    public void drainEvents(PluginCall call) {
        JSONArray list = WorkoutSession.toJs(WorkoutSession.drain(getContext()));
        JSObject r = new JSObject();
        r.put("commands", list);
        call.resolve(r);
    }

    @PluginMethod
    public void setMediaControl(PluginCall call) {
        WorkoutSession.setMediaControl(getContext(), Boolean.TRUE.equals(call.getBoolean("enabled", false)));
        call.resolve();
    }

    @PluginMethod
    public void setGarminEnabled(PluginCall call) {
        WorkoutSession.setGarminEnabled(getContext(), Boolean.TRUE.equals(call.getBoolean("enabled", true)));
        call.resolve();
    }

    @PluginMethod
    public void getGarminStatus(PluginCall call) {
        GarminLink link = GarminLink.get(getContext());
        link.status((state, device) -> {
            JSObject r = new JSObject();
            r.put("state", state);
            if (device != null) r.put("device", device);
            // Garmin 2b: which watch app said hello ('v3' records and streams heart rate) and the last open request
            String app = GarminLink.watchAppVersion();
            if (app != null) r.put("watchApp", app);
            // The watch app sent a message within the last 75 s (focus mode's watch strip, V3-SPEC §7.9)
            r.put("appOpen", GarminLink.watchAppOpen(getContext()));
            String open = link.lastOpenRequest();
            if (open != null) {
                try {
                    r.put("openRequest", new JSObject(open));
                } catch (org.json.JSONException ignored) {
                    // left out
                }
            }
            call.resolve(r);
        });
    }

    @PluginMethod
    public void openGarminApp(PluginCall call) {
        GarminLink.get(getContext()).openStore(call::resolve);
    }

    // ---- Garmin 2b (docs/V3-CONTRACTS.md "Garmin 2b") ------------------------------------------

    /** getWatchMetrics({sid}): the stored lines (oldest first), segments {g, anchor, hn}, latest, rec, upTo. */
    @PluginMethod
    public void getWatchMetrics(PluginCall call) {
        String sid = call.getString("sid");
        if (sid == null || sid.isEmpty()) {
            call.reject("sid is required", "INVALID_ARGUMENT");
            return;
        }
        try {
            call.resolve(JSObject.fromJSONObject(WatchMetrics.get(getContext()).read(sid)));
        } catch (org.json.JSONException e) {
            call.reject("unreadable metrics", e);
        }
    }

    /** ackWatchMetrics({sid, upToLine}): drops the stored lines up to upToLine; {left}. */
    @PluginMethod
    public void ackWatchMetrics(PluginCall call) {
        String sid = call.getString("sid");
        Double upTo = call.getDouble("upToLine");
        if (sid == null || sid.isEmpty() || upTo == null) {
            call.reject("sid and upToLine are required", "INVALID_ARGUMENT");
            return;
        }
        JSObject r = new JSObject();
        r.put("left", WatchMetrics.get(getContext()).ack(sid, upTo.longValue()));
        call.resolve(r);
    }

    /** dropWatchMetrics({keepSids}): deletes every other session's metrics (after a backup restore); {dropped} files. */
    @PluginMethod
    public void dropWatchMetrics(PluginCall call) {
        List<String> keep = new java.util.ArrayList<>();
        com.getcapacitor.JSArray arr = call.getArray("keepSids");
        if (arr != null) {
            for (int k = 0; k < arr.length(); k++) {
                String sid = arr.optString(k, null);
                if (sid != null) keep.add(sid);
            }
        }
        JSObject r = new JSObject();
        r.put("dropped", WatchMetrics.get(getContext()).drop(keep));
        call.resolve(r);
    }

    // ---- tennis on the watch (the tennis design §5.4; src/native/tennisWatch.ts) ------------------

    /** getTennisMatches(): {matches: [{mid, v, json, bad?, why?}]}, the oldest match first (TennisStore.listJson). */
    @PluginMethod
    public void getTennisMatches(PluginCall call) {
        try {
            call.resolve(JSObject.fromJSONObject(TennisStore.get(getContext()).listJson()));
        } catch (org.json.JSONException e) {
            call.reject("unreadable matches", e);
        }
    }

    /**
     * ackTennisMatch({mid, v}): the match is in the log at revision v. Deletes the stored summary when
     * its revision is ≤ v and keeps the tombstone mid → v; {ok: false} for an invalid mid or v.
     */
    @PluginMethod
    public void ackTennisMatch(PluginCall call) {
        String mid = call.getString("mid");
        Double v = call.getDouble("v");
        boolean whole = v != null && !v.isNaN() && !v.isInfinite() && v == Math.rint(v);
        JSObject r = new JSObject();
        r.put("ok", whole && TennisStore.get(getContext()).ack(mid, v.longValue()));
        call.resolve(r);
    }

    /** setGarminRecording({on}): Settings.garminRecord changed during a workout. */
    @PluginMethod
    public void setGarminRecording(PluginCall call) {
        WorkoutSession.setGarminRecording(getContext(), Boolean.TRUE.equals(call.getBoolean("on", true)));
        call.resolve();
    }

    /** openWatchApp(): asks the watch to open Spotter (V3-SPEC §7.9); {status}. */
    @PluginMethod
    public void openWatchApp(PluginCall call) {
        GarminLink.get(getContext()).openWatchApp(status -> {
            JSObject r = new JSObject();
            r.put("status", status);
            call.resolve(r);
        });
    }

    // ---- permissions -------------------------------------------------------------------------

    @Override
    @PluginMethod
    public void checkPermissions(PluginCall call) {
        call.resolve(permissionStatus());
    }

    @Override
    @PluginMethod
    public void requestPermissions(PluginCall call) {
        if (Build.VERSION.SDK_INT >= 33 && getPermissionState(NOTIFICATIONS) != PermissionState.GRANTED) {
            requestPermissionForAlias(NOTIFICATIONS, call, "onNotificationPermission");
        } else {
            call.resolve(permissionStatus());
        }
    }

    @PermissionCallback
    private void onNotificationPermission(PluginCall call) {
        // The session notification could not be posted before the grant: post it now.
        WorkoutSession.onAppVisible(getContext());
        RestTimerNotifications.refresh(getContext());
        if (call != null) call.resolve(permissionStatus());
    }

    /** {notifications, promoted, exactAlarm, liveCard} (exactAlarm for information: the rest timer's settings flow grants it). */
    private JSObject permissionStatus() {
        Context ctx = getContext();
        NotificationManagerCompat nmc = NotificationManagerCompat.from(ctx);
        String notifications;
        if (Build.VERSION.SDK_INT >= 33) {
            PermissionState st = getPermissionState(NOTIFICATIONS);
            if (st == PermissionState.GRANTED) notifications = nmc.areNotificationsEnabled() ? "granted" : "denied";
            else if (st == PermissionState.DENIED) notifications = "denied";
            else notifications = "prompt"; // prompt / prompt-with-rationale
        } else {
            notifications = nmc.areNotificationsEnabled() ? "granted" : "denied";
        }
        String promoted = "unsupported";
        if (Build.VERSION.SDK_INT >= 36) {
            try {
                promoted = nmc.canPostPromotedNotifications() ? "granted" : "denied";
            } catch (RuntimeException | LinkageError e) {
                promoted = "unsupported"; // 36.0 without the Live Updates API
            }
        }
        JSObject r = new JSObject();
        r.put("notifications", notifications);
        r.put("promoted", promoted);
        r.put("exactAlarm", RestTimerNotifications.canScheduleExact(ctx) ? "granted" : "denied");
        r.put("liveCard", WorkoutSession.liveCard(ctx));
        return r;
    }
}
