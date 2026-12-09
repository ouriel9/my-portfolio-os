package app.forma.training;

import android.Manifest;
import android.app.Activity;
import android.content.Context;
import android.content.Intent;
import android.os.Build;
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
 * MainActivity. The work happens in WorkoutSession; this class only parses calls, reports
 * whether Spotter is on screen, forwards native presses as 'event', and opens focus mode when the
 * notification is tapped.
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

    private static String routeOf(Intent i) {
        if (i == null) return null;
        String r = i.getStringExtra(WorkoutNotifications.EXTRA_ROUTE);
        return WorkoutNotifications.ROUTE_FOCUS.equals(r) ? r : null;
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

    @PluginMethod
    public void stop(PluginCall call) {
        WorkoutSession.stop(getContext());
        call.resolve();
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
        GarminLink.get(getContext()).status((state, device) -> {
            JSObject r = new JSObject();
            r.put("state", state);
            if (device != null) r.put("device", device);
            call.resolve(r);
        });
    }

    @PluginMethod
    public void openGarminApp(PluginCall call) {
        GarminLink.get(getContext()).openStore(call::resolve);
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

    /** {notifications, promoted, exactAlarm} (the last one for information: the rest timer's settings flow grants it). */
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
        return r;
    }
}
