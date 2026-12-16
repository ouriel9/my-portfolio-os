package app.forma.training;

import android.Manifest;
import android.content.ActivityNotFoundException;
import android.content.Context;
import android.content.Intent;
import android.net.Uri;
import android.os.Build;
import android.os.PowerManager;
import android.provider.Settings;
import androidx.activity.result.ActivityResult;
import androidx.annotation.Nullable;
import androidx.core.app.NotificationManagerCompat;
import com.getcapacitor.JSObject;
import com.getcapacitor.PermissionState;
import com.getcapacitor.Plugin;
import com.getcapacitor.PluginCall;
import com.getcapacitor.PluginMethod;
import com.getcapacitor.annotation.ActivityCallback;
import com.getcapacitor.annotation.CapacitorPlugin;
import com.getcapacitor.annotation.Permission;
import com.getcapacitor.annotation.PermissionCallback;
import java.lang.ref.WeakReference;
import org.json.JSONObject;

/**
 * JS bridge for the rest timer. Registered in MainActivity; JS: registerPlugin('RestTimer')
 * (src/native/restTimer.ts).
 *
 * <p>JS owns the timer while the app is open and pushes every change (start / update / stop).
 * Native owns it while the app is backgrounded or dead (notification buttons, end alarm) and
 * reports back through the "action" event and getState().
 */
@CapacitorPlugin(
    name = "RestTimer",
    permissions = { @Permission(strings = { Manifest.permission.POST_NOTIFICATIONS }, alias = RestTimerPlugin.NOTIFICATIONS) }
)
public class RestTimerPlugin extends Plugin {

    static final String NOTIFICATIONS = "notifications";
    /** Settings.ACTION_APP_NOTIFICATION_PROMOTION_SETTINGS (API 36), as a literal. */
    private static final String ACTION_PROMOTION_SETTINGS = "android.settings.APP_NOTIFICATION_PROMOTION_SETTINGS";

    @Nullable
    private static volatile WeakReference<RestTimerPlugin> instance;

    private static volatile boolean appVisible;

    /**
     * What this instance's last resume saw, so a resume can tell what was turned on while away.
     * Both start false: a new instance (also an activity recreated in a live process, where
     * restoreOnce() does nothing) re-renders once on its first resume. refresh() is idempotent.
     */
    private boolean couldPost;
    private boolean couldExact;

    // ---- lifecycle ---------------------------------------------------------------------------

    @Override
    public void load() {
        instance = new WeakReference<>(this);
        // After a force-stop the persisted rest is still "active" but its alarm and countdown are gone.
        RestTimerNotifications.restoreOnce(getContext());
    }

    @Override
    protected void handleOnResume() {
        appVisible = true;
        // Notifications (or exact alarms) turned on in system settings while the app was away: the
        // running rest's countdown was never posted (post() skips while they are off) and its alarm
        // may be inexact. Re-render it now instead of waiting for the next rest.
        Context ctx = getContext();
        boolean can = RestTimerNotifications.canPost(ctx);
        boolean exact = RestTimerNotifications.canScheduleExact(ctx);
        if ((can && !couldPost) || (exact && !couldExact)) RestTimerNotifications.refresh(ctx);
        couldPost = can;
        couldExact = exact;
    }

    /**
     * Not handleOnPause: JS plays the in-app cue while Capacitor's appStateChange says active, and
     * that turns false only in onStop. A paused but still visible activity (Android 7-9
     * split-screen, a dialog on top) would otherwise get the in-app cue and the system alert.
     */
    @Override
    protected void handleOnStop() {
        appVisible = false;
    }

    @Override
    protected void handleOnDestroy() {
        appVisible = false;
        WeakReference<RestTimerPlugin> ref = instance;
        if (ref != null && ref.get() == this) instance = null;
    }

    static boolean isAppVisible() {
        return appVisible;
    }

    /** Forwards a native-originated change to JS if the bridge is alive (main thread). */
    static void emitAction(String action, RestTimerNotifications.State state, Context ctx) {
        WeakReference<RestTimerPlugin> ref = instance;
        RestTimerPlugin plugin = ref != null ? ref.get() : null;
        if (plugin == null) return; // app process started just for the receiver: JS reconciles via getState()
        JSObject data = new JSObject();
        data.put("action", action);
        data.put("state", state.toJs(ctx));
        plugin.notifyListeners("action", data);
    }

    // ---- timer -------------------------------------------------------------------------------

    @PluginMethod
    public void start(PluginCall call) {
        RestTimerNotifications.Patch p = readPatch(call);
        if (p.endsAt == null || p.endsAt <= System.currentTimeMillis()) {
            call.reject("endsAt must be a future epoch-ms timestamp", "INVALID_ARGUMENT");
            return;
        }
        if (p.totalSec == null || p.totalSec <= 0) {
            call.reject("totalSec must be > 0", "INVALID_ARGUMENT");
            return;
        }
        if (p.title == null || p.title.trim().isEmpty()) {
            call.reject("title is required", "INVALID_ARGUMENT");
            return;
        }
        if (p.body == null) p.body = "";
        p.pausedSet = false;
        call.resolve(RestTimerNotifications.start(getContext(), p).toJs(getContext()));
    }

    @PluginMethod
    public void update(PluginCall call) {
        RestTimerNotifications.Patch p = readPatch(call);
        boolean resuming = p.pausedSet && (p.pausedLeftSec == null || p.pausedLeftSec <= 0);
        if (resuming && p.endsAt == null) {
            call.reject("endsAt is required when pausedLeftSec is null (resume)", "INVALID_ARGUMENT");
            return;
        }
        call.resolve(RestTimerNotifications.update(getContext(), p).toJs(getContext()));
    }

    @PluginMethod
    public void stop(PluginCall call) {
        boolean finished = Boolean.TRUE.equals(call.getBoolean("finished", false));
        boolean clearFinished = Boolean.TRUE.equals(call.getBoolean("clearFinished", false));
        Long finishedAt = num(call.getData(), "finishedAt");
        call.resolve(RestTimerNotifications.stop(getContext(), finished, clearFinished, finishedAt).toJs(getContext()));
    }

    @PluginMethod
    public void getState(PluginCall call) {
        call.resolve(RestTimerNotifications.snapshot(getContext()).toJs(getContext()));
    }

    /** Removes a "rest over" notification that is still in the shade (the user came back to the app). */
    @PluginMethod
    public void dismissFinished(PluginCall call) {
        RestTimerNotifications.dismissFinished(getContext());
        call.resolve();
    }

    // ---- permissions & settings --------------------------------------------------------------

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
            call.resolve(permissionStatus()); // < 33: install-time; the user can only toggle it in Settings
        }
    }

    @PermissionCallback
    private void onNotificationPermission(PluginCall call) {
        // The first rest starts before this prompt, so its countdown was never posted: post it now.
        RestTimerNotifications.refresh(getContext());
        if (call != null) call.resolve(permissionStatus());
    }

    @PluginMethod
    public void openExactAlarmSettings(PluginCall call) {
        if (Build.VERSION.SDK_INT < 31 || RestTimerNotifications.canScheduleExact(getContext())) {
            call.resolve(permissionStatus());
            return;
        }
        Uri pkg = Uri.parse("package:" + getContext().getPackageName());
        launchSettings(call, new Intent(Settings.ACTION_REQUEST_SCHEDULE_EXACT_ALARM, pkg));
    }

    /** options.promoted = true opens the Live Updates toggle (Android 16+) when available. */
    @PluginMethod
    public void openNotificationSettings(PluginCall call) {
        String pkg = getContext().getPackageName();
        Intent i;
        if (Boolean.TRUE.equals(call.getBoolean("promoted", false)) && Build.VERSION.SDK_INT >= 36) {
            i = new Intent(ACTION_PROMOTION_SETTINGS).putExtra(Settings.EXTRA_APP_PACKAGE, pkg);
        } else if (Build.VERSION.SDK_INT >= 26) {
            i = new Intent(Settings.ACTION_APP_NOTIFICATION_SETTINGS).putExtra(Settings.EXTRA_APP_PACKAGE, pkg);
        } else {
            i = new Intent(Settings.ACTION_APPLICATION_DETAILS_SETTINGS, Uri.parse("package:" + pkg));
        }
        launchSettings(call, i);
    }

    /** Opens the system "battery optimization" list (no special permission needed). */
    @PluginMethod
    public void openBatterySettings(PluginCall call) {
        launchSettings(call, new Intent(Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS));
    }

    @ActivityCallback
    private void onSettingsResult(PluginCall call, ActivityResult result) {
        // The user may have granted "Alarms & reminders" (upgrade the rest to an exact alarm) or
        // turned notifications on (post the countdown that could not be posted before).
        RestTimerNotifications.refresh(getContext());
        if (call != null) call.resolve(permissionStatus());
    }

    private void launchSettings(PluginCall call, Intent intent) {
        try {
            startActivityForResult(call, intent, "onSettingsResult");
        } catch (ActivityNotFoundException e) {
            try {
                Uri pkg = Uri.parse("package:" + getContext().getPackageName());
                startActivityForResult(call, new Intent(Settings.ACTION_APPLICATION_DETAILS_SETTINGS, pkg), "onSettingsResult");
            } catch (ActivityNotFoundException e2) {
                call.reject("No settings screen available", "UNAVAILABLE");
            }
        }
    }

    private JSObject permissionStatus() {
        Context ctx = getContext();
        NotificationManagerCompat nmc = NotificationManagerCompat.from(ctx);
        String notifications;
        if (Build.VERSION.SDK_INT >= 33) {
            PermissionState st = getPermissionState(NOTIFICATIONS);
            notifications = st != null ? st.toString() : PermissionState.PROMPT.toString();
            if (st == PermissionState.GRANTED && !nmc.areNotificationsEnabled()) notifications = "denied";
        } else {
            notifications = nmc.areNotificationsEnabled() ? "granted" : "denied";
        }
        String promoted = Build.VERSION.SDK_INT >= 36 ? (nmc.canPostPromotedNotifications() ? "granted" : "denied") : "unavailable";
        PowerManager pm = (PowerManager) ctx.getSystemService(Context.POWER_SERVICE);
        boolean unrestricted = pm != null && pm.isIgnoringBatteryOptimizations(ctx.getPackageName());

        JSObject r = new JSObject();
        r.put("notifications", notifications);
        r.put("exactAlarm", RestTimerNotifications.canScheduleExact(ctx) ? "granted" : "denied");
        r.put("promoted", promoted);
        r.put("batteryUnrestricted", unrestricted);
        return r;
    }

    // ---- argument parsing --------------------------------------------------------------------

    private static RestTimerNotifications.Patch readPatch(PluginCall call) {
        JSObject d = call.getData();
        RestTimerNotifications.Patch p = new RestTimerNotifications.Patch();
        p.endsAt = num(d, "endsAt");
        Long total = num(d, "totalSec");
        p.totalSec = total != null ? (int) (long) total : null;
        p.title = call.getString("title");
        p.body = call.getString("body");
        p.alertMode = call.getString("alertMode");
        Object vibrate = d.opt("vibrate");
        p.vibrate = vibrate instanceof Boolean ? (Boolean) vibrate : null;
        Long step = num(d, "stepSec");
        p.stepSec = step != null ? (int) (long) step : null;
        p.accentColor = call.getString("accentColor");
        if (d.has("pausedLeftSec")) {
            p.pausedSet = true;
            Long paused = num(d, "pausedLeftSec"); // JSON null -> resume
            p.pausedLeftSec = paused != null ? (int) (long) paused : null;
        }
        Object strings = d.opt("strings");
        p.strings = strings instanceof JSONObject ? (JSONObject) strings : null;
        // v3 (optional, §4.17): the rest's language and the §4.2 rendering choice
        p.locale = call.getString("locale");
        p.notificationStyle = call.getString("notificationStyle");
        Object force = d.opt("debugForceLive");
        p.debugForceLive = force instanceof Boolean ? (Boolean) force : null;
        // 3.2.0 (requests §9, D63): the rest display bits (1 counts up, 2 shows the length)
        Long rd = num(d, "restDisplay");
        p.restDisplay = rd != null ? (int) (long) rd : null;
        return p;
    }

    /**
     * PluginCall.getLong() only accepts values that org.json parsed as Long; Date.now() fits that,
     * but a fractional value (e.g. performance-derived) arrives as Double. Accept any Number.
     */
    @Nullable
    private static Long num(JSONObject d, String key) {
        Object v = d.opt(key);
        if (!(v instanceof Number)) return null;
        return Math.round(((Number) v).doubleValue());
    }
}
