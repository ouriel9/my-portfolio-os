package app.forma.training;

import android.app.Notification;
import android.app.Service;
import android.content.Context;
import android.content.Intent;
import android.content.pm.ServiceInfo;
import android.os.Build;
import android.os.IBinder;

/**
 * Foreground service of the live workout (type specialUse, see the manifest property): keeps the
 * process alive while the screen is off so the notification buttons, the music buttons and the
 * Garmin watch keep working, and owns the ongoing notification (WorkoutNotifications.ID_ONGOING).
 *
 * <p>Started only while Spotter is on screen (Android 12+ forbids starting a foreground service
 * from the background); WorkoutSession posts the same notification as a plain one when it cannot.
 * It holds no state: everything comes from WorkoutSession.
 */
public class WorkoutSessionService extends Service {

    private static volatile boolean running;
    /** A start was requested and onStartCommand has not run yet. */
    private static volatile boolean starting;

    static boolean isRunning() {
        return running;
    }

    static void start(Context ctx) {
        Intent i = new Intent(ctx, WorkoutSessionService.class);
        starting = true;
        try {
            if (Build.VERSION.SDK_INT >= 26) ctx.startForegroundService(i);
            else ctx.startService(i);
        } catch (RuntimeException e) {
            starting = false;
            // ForegroundServiceStartNotAllowedException (12+, app no longer in the foreground),
            // IllegalStateException (background start, 8+), SecurityException: the plain
            // notification WorkoutSession already posted stays; the next resume tries again.
        }
    }

    static void stop(Context ctx) {
        // Stopping a startForegroundService() start before it reached startForeground() crashes the
        // app (Android 9+); onStartCommand finds no session then and ends the service itself.
        if (starting && !running) return;
        try {
            ctx.stopService(new Intent(ctx, WorkoutSessionService.class));
        } catch (RuntimeException ignored) {
            // not running
        }
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        starting = false;
        Notification n = WorkoutSession.currentNotification(this);
        // The workout may have ended meanwhile. A startForegroundService() start must still reach
        // startForeground() (stopping before it crashes the app on Android 9+), so a placeholder is
        // shown for a moment and removed right away.
        boolean ended = n == null;
        if (ended) n = WorkoutNotifications.placeholder(this);
        try {
            if (Build.VERSION.SDK_INT >= 34) {
                startForeground(WorkoutNotifications.ID_ONGOING, n, ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE);
            } else {
                startForeground(WorkoutNotifications.ID_ONGOING, n);
            }
        } catch (RuntimeException e) {
            // e.g. a sticky restart after process death while Spotter is in the background (12+): the
            // old notification died with the process, so post it again as a plain one (and re-arm
            // the alarm, reconnect the watch); the service starts again on the next resume.
            running = false;
            stopSelf(startId);
            if (!ended) WorkoutSession.onServiceStartFailed(this);
            return START_NOT_STICKY;
        }
        if (ended) {
            stopForeground(STOP_FOREGROUND_REMOVE);
            running = false;
            stopSelf(startId);
            return START_NOT_STICKY;
        }
        running = true;
        return START_STICKY;
    }

    @Override
    public void onDestroy() {
        running = false;
        super.onDestroy();
    }

    @Override
    public IBinder onBind(Intent intent) {
        return null;
    }
}
