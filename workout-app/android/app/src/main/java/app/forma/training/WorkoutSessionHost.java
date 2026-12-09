package app.forma.training;

import android.app.AlarmManager;
import android.app.Notification;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.content.Context;
import android.content.Intent;
import android.content.SharedPreferences;
import android.media.AudioDeviceInfo;
import android.media.AudioManager;
import android.os.Build;
import android.os.Handler;
import android.os.Looper;
import android.os.PowerManager;
import android.util.Log;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** {@link WorkoutSession.Host} on Android: notifications, the service, alarms, timers, media, the watch, the bridge. */
final class WorkoutSessionHost implements WorkoutSession.Host {

    private static final String TAG = "SpotterSession";
    private static final int REQ_ALARM = 7430;
    private static final int REQ_STALE = 7431;

    private static final Handler MAIN = new Handler(Looper.getMainLooper());
    /** Guarded by itself: the pending timer of each key. */
    private static final Map<String, Runnable> TIMERS = new HashMap<>();

    private final Context ctx;

    WorkoutSessionHost(Context ctx) {
        this.ctx = ctx.getApplicationContext();
    }

    @Override
    public SharedPreferences prefs() {
        return ctx.getSharedPreferences(WorkoutSession.PREFS, Context.MODE_PRIVATE);
    }

    @Override
    public long now() {
        return System.currentTimeMillis();
    }

    @Override
    public boolean appVisible() {
        return WorkoutSessionPlugin.isAppVisible() || RestTimerPlugin.isAppVisible();
    }

    @Override
    public boolean watchAppOpen() {
        return GarminLink.watchAppOpen(ctx);
    }

    @Override
    public boolean watchKnown() {
        return GarminLink.anyWatchKnown();
    }

    @Override
    public boolean interactive() {
        PowerManager pm = (PowerManager) ctx.getSystemService(Context.POWER_SERVICE);
        return pm == null || pm.isInteractive();
    }

    @Override
    public boolean headset() {
        AudioManager am = (AudioManager) ctx.getSystemService(Context.AUDIO_SERVICE);
        if (am == null) return false;
        try {
            for (AudioDeviceInfo d : am.getDevices(AudioManager.GET_DEVICES_OUTPUTS)) {
                if (isHeadset(d.getType())) return true;
            }
        } catch (RuntimeException ignored) {
            // no answer: no chime
        }
        return false;
    }

    static boolean isHeadset(int type) {
        switch (type) {
            case AudioDeviceInfo.TYPE_BLUETOOTH_A2DP:
            case AudioDeviceInfo.TYPE_BLUETOOTH_SCO:
            case AudioDeviceInfo.TYPE_WIRED_HEADSET:
            case AudioDeviceInfo.TYPE_WIRED_HEADPHONES:
                return true;
            default:
                if (Build.VERSION.SDK_INT >= 26 && type == AudioDeviceInfo.TYPE_USB_HEADSET) return true;
                return Build.VERSION.SDK_INT >= 31 && (type == AudioDeviceInfo.TYPE_BLE_HEADSET || type == AudioDeviceInfo.TYPE_BLE_SPEAKER);
        }
    }

    @Override
    public boolean canPost() {
        return RestTimerNotifications.canPost(ctx);
    }

    @Override
    public boolean liveEligible(String style, boolean forceLive) {
        return WorkoutNotifications.liveEligible(ctx, style, forceLive);
    }

    @Override
    public boolean promotable(Notification n) {
        return WorkoutNotifications.promotable(n);
    }

    @Override
    public Boolean promoted(int id) {
        return WorkoutNotifications.promoted(ctx, id);
    }

    @Override
    public Notification card(WorkoutLiveView v, boolean live, boolean requestPromotion, boolean fgs, boolean noRecording) {
        return live ? WorkoutNotifications.live(ctx, v, requestPromotion, noRecording) : WorkoutNotifications.classic(ctx, v, fgs, noRecording);
    }

    @Override
    public Notification done(WorkoutLiveView v, boolean fgs) {
        return WorkoutNotifications.done(ctx, v, fgs);
    }

    @Override
    public Notification saved(WorkoutMirror.Plan plan, WorkoutMirror.Snapshot snap) {
        return WorkoutNotifications.saved(ctx, plan, snap);
    }

    @Override
    public void alert(WorkoutLiveView v, boolean loud) {
        String channel = loud ? RestTimerNotifications.alertChannel(ctx) : WorkoutNotifications.CH_REST_QUIET;
        post(WorkoutNotifications.ID_ALERT, WorkoutNotifications.alert(ctx, v, channel, loud));
        if (loud) RestTimerNotifications.vibrateIfDirect(ctx, channel);
    }

    @Override
    public void post(int id, Notification n) {
        if (n == null || !RestTimerNotifications.canPost(ctx)) return;
        NotificationManager nm = (NotificationManager) ctx.getSystemService(Context.NOTIFICATION_SERVICE);
        if (nm == null) return;
        try {
            nm.notify(id, n);
        } catch (RuntimeException e) {
            // permission revoked meanwhile, or a vendor notification bug: state and alarm still work
            Log.w(TAG, "post " + id + " failed: " + e);
        }
    }

    @Override
    public void cancel(int id) {
        NotificationManager nm = (NotificationManager) ctx.getSystemService(Context.NOTIFICATION_SERVICE);
        if (nm != null) nm.cancel(id);
    }

    @Override
    public boolean serviceRunning() {
        return WorkoutSessionService.isRunning();
    }

    @Override
    public void startService() {
        WorkoutSessionService.start(ctx);
    }

    @Override
    public void stopService(boolean detach) {
        WorkoutSessionService.stop(ctx, detach);
    }

    private PendingIntent alarmIntent(long endsAt, int flags) {
        Intent i = new Intent(ctx, WorkoutSessionReceiver.class)
            .setAction(WorkoutSessionReceiver.ACTION_ALARM)
            .putExtra(WorkoutSessionReceiver.EXTRA_ENDS_AT, endsAt);
        return PendingIntent.getBroadcast(ctx, REQ_ALARM, i, PendingIntent.FLAG_IMMUTABLE | flags);
    }

    /** Exact when "Alarms & reminders" allows it (the FGS-start exemption, §4.12), else inexact. */
    @Override
    public void armAlarm(long endsAt) {
        AlarmManager am = (AlarmManager) ctx.getSystemService(Context.ALARM_SERVICE);
        if (am == null) return;
        PendingIntent pi = alarmIntent(endsAt, PendingIntent.FLAG_UPDATE_CURRENT);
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

    @Override
    public void cancelAlarm() {
        PendingIntent pi = alarmIntent(0L, PendingIntent.FLAG_NO_CREATE);
        if (pi == null) return;
        AlarmManager am = (AlarmManager) ctx.getSystemService(Context.ALARM_SERVICE);
        if (am != null) am.cancel(pi);
        pi.cancel();
    }

    private PendingIntent staleIntent(int flags) {
        Intent i = new Intent(ctx, WorkoutSessionReceiver.class).setAction(WorkoutSessionReceiver.ACTION_STALE);
        return PendingIntent.getBroadcast(ctx, REQ_STALE, i, PendingIntent.FLAG_IMMUTABLE | flags);
    }

    /** Inexact: no exact-alarm permission needed; replaces the previous one. */
    @Override
    public void armStale(long at) {
        AlarmManager am = (AlarmManager) ctx.getSystemService(Context.ALARM_SERVICE);
        if (am == null) return;
        try {
            am.setAndAllowWhileIdle(AlarmManager.RTC_WAKEUP, at, staleIntent(PendingIntent.FLAG_UPDATE_CURRENT));
        } catch (RuntimeException ignored) {
            // e.g. the per-app alarm limit: the next trigger still saves a stale session
        }
    }

    @Override
    public void cancelStale() {
        PendingIntent pi = staleIntent(PendingIntent.FLAG_NO_CREATE);
        if (pi == null) return;
        AlarmManager am = (AlarmManager) ctx.getSystemService(Context.ALARM_SERVICE);
        if (am != null) am.cancel(pi);
        pi.cancel();
    }

    @Override
    public void schedule(String key, long delayMs, Runnable r) {
        final Runnable[] self = new Runnable[1];
        self[0] = () -> {
            synchronized (TIMERS) {
                if (TIMERS.get(key) != self[0]) return; // replaced or cancelled meanwhile
                TIMERS.remove(key);
            }
            r.run();
        };
        synchronized (TIMERS) {
            Runnable old = TIMERS.put(key, self[0]);
            if (old != null) MAIN.removeCallbacks(old);
        }
        MAIN.postDelayed(self[0], Math.max(0L, delayMs));
    }

    @Override
    public void unschedule(String key) {
        synchronized (TIMERS) {
            Runnable old = TIMERS.remove(key);
            if (old != null) MAIN.removeCallbacks(old);
        }
    }

    @Override
    public void media(WorkoutLiveView v) {
        WorkoutMedia.update(ctx, v);
    }

    @Override
    public void mediaRelease() {
        WorkoutMedia.release();
    }

    @Override
    public void watch(Map<String, Object> msg, boolean active) {
        GarminLink.get(ctx).onSessionChanged(msg, active);
    }

    @Override
    public void emit(List<WorkoutMirror.Command> commands) {
        WorkoutSessionPlugin.emitCommands(commands);
    }

    @Override
    public void emitCard(String liveCard) {
        WorkoutSessionPlugin.emitCard(liveCard);
    }

    @Override
    public long restTimerActiveEndsAt() {
        return RestTimerNotifications.activeRestEndsAt(ctx);
    }

    @Override
    public void restTimerRefresh() {
        RestTimerNotifications.refresh(ctx);
    }

    @Override
    public void chime() {
        WorkoutChime.play(ctx);
    }

    @Override
    public void log(String msg) {
        Log.i(TAG, msg);
    }
}
