package app.forma.training;

import android.app.Notification;
import android.app.Service;
import android.content.BroadcastReceiver;
import android.content.Context;
import android.content.Intent;
import android.content.IntentFilter;
import android.content.pm.ServiceInfo;
import android.os.Build;
import android.os.IBinder;

/**
 * Foreground service of the live workout (type specialUse, see the manifest property): keeps the
 * process alive while the screen is off so the notification buttons, the music buttons and the
 * Garmin watch keep working, and owns the ongoing notification (WorkoutNotifications.ID_ONGOING).
 *
 * <p>Started (docs/V3-WORKOUT-UX.md §4.12) while Spotter is on screen, from a press on the card
 * (the user-interaction exemption) and from the exact rest-end alarm; never from a watch or media
 * command. WorkoutSession posts the same card as a plain notification when a start is refused.
 * DONE keeps the service; after the native save it detaches (the SAVED card stays) and never comes
 * back for that session ({@link WorkoutSession#isSaved}). While running it listens for SCREEN_ON
 * and USER_PRESENT (§4.11: the card is re-posted; an unlock clears a sounded alert). It holds no
 * state: everything comes from WorkoutSession.
 */
public class WorkoutSessionService extends Service {

    private static volatile boolean running;
    /** A start was requested and onStartCommand has not run yet. */
    private static volatile boolean starting;

    static boolean isRunning() {
        return running;
    }

    static void start(Context ctx) {
        if (WorkoutSession.isSaved(ctx)) return; // §4.12 gate: never back with the old card
        Intent i = new Intent(ctx, WorkoutSessionService.class);
        starting = true;
        try {
            if (Build.VERSION.SDK_INT >= 26) ctx.startForegroundService(i);
            else ctx.startService(i);
        } catch (RuntimeException e) {
            starting = false;
            // ForegroundServiceStartNotAllowedException (12+: e.g. the Play build's inexact alarm),
            // IllegalStateException (background start, 8+), SecurityException: the plain card
            // WorkoutSession already posted stays; the next press or resume tries again.
        }
    }

    static void stop(Context ctx) {
        stop(ctx, false);
    }

    /** {@code detach}: the card stays posted (STOP_FOREGROUND_DETACH), e.g. for the SAVED card. */
    static void stop(Context ctx, boolean detach) {
        // Stopping a startForegroundService() start before it reached startForeground() crashes the
        // app (Android 9+); onStartCommand finds no session then and ends the service itself.
        if (starting && !running) return;
        WorkoutSessionService s = instance;
        if (detach && s != null) {
            try {
                s.stopForeground(STOP_FOREGROUND_DETACH);
            } catch (RuntimeException ignored) {
                // already in the background
            }
        }
        try {
            ctx.stopService(new Intent(ctx, WorkoutSessionService.class));
        } catch (RuntimeException ignored) {
            // not running
        }
    }

    /** The running service, for the detach (main thread). */
    private static volatile WorkoutSessionService instance;

    private final BroadcastReceiver screen = new BroadcastReceiver() {
        @Override
        public void onReceive(Context context, Intent intent) {
            String a = intent != null ? intent.getAction() : null;
            if (Intent.ACTION_SCREEN_ON.equals(a)) WorkoutSession.onScreen(context, false);
            else if (Intent.ACTION_USER_PRESENT.equals(a)) WorkoutSession.onScreen(context, true);
        }
    };
    private boolean screenRegistered;

    @Override
    public void onCreate() {
        super.onCreate();
        instance = this;
        IntentFilter f = new IntentFilter();
        f.addAction(Intent.ACTION_SCREEN_ON);
        f.addAction(Intent.ACTION_USER_PRESENT);
        try {
            // System broadcasts: no export flag needed, but 34+ wants one stated for a dynamic receiver.
            if (Build.VERSION.SDK_INT >= 33) registerReceiver(screen, f, Context.RECEIVER_NOT_EXPORTED);
            else registerReceiver(screen, f);
            screenRegistered = true;
        } catch (RuntimeException ignored) {
            // no screen events: the card still updates on every state change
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
        int id = foregroundId(ended);
        try {
            if (Build.VERSION.SDK_INT >= 34) {
                startForeground(id, n, ServiceInfo.FOREGROUND_SERVICE_TYPE_SPECIAL_USE);
            } else {
                startForeground(id, n);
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

    /**
     * The id the service starts in the foreground with: the card's, or the placeholder's own when the
     * workout ended (was saved) before onStartCommand, so removing the placeholder leaves the SAVED
     * card on {@link WorkoutNotifications#ID_ONGOING} in place.
     */
    static int foregroundId(boolean ended) {
        return ended ? WorkoutNotifications.ID_PLACEHOLDER : WorkoutNotifications.ID_ONGOING;
    }

    @Override
    public void onDestroy() {
        running = false;
        if (instance == this) instance = null;
        if (screenRegistered) {
            try {
                unregisterReceiver(screen);
            } catch (RuntimeException ignored) {
                // already gone
            }
            screenRegistered = false;
        }
        super.onDestroy();
    }

    @Override
    public IBinder onBind(Intent intent) {
        return null;
    }
}
