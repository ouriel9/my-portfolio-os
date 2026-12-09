package app.forma.training;

import android.content.BroadcastReceiver;
import android.content.Context;
import android.content.Intent;

/**
 * Receives the end-of-rest alarm and the notification buttons (+30 s / −15 s / end rest / resume,
 * +30 s on the "rest over" alert, swipe-away),
 * plus two system broadcasts: "Alarms &amp; reminders" granted and boot completed.
 * Declared android:exported="false": only this app's PendingIntents and the system reach it.
 * Works when the app process is dead (state lives in SharedPreferences).
 */
public class RestTimerReceiver extends BroadcastReceiver {

    @Override
    public void onReceive(Context context, Intent intent) {
        String action = intent != null ? intent.getAction() : null;
        if (action == null) return;
        Context app = context.getApplicationContext();
        long session = intent.getLongExtra(RestTimerNotifications.EXTRA_SESSION, -1L);
        switch (action) {
            case RestTimerNotifications.ACTION_ALARM:
                RestTimerNotifications.onAlarm(app, session);
                break;
            case RestTimerNotifications.ACTION_MINUS:
                RestTimerNotifications.adjust(app, session, -1);
                break;
            case RestTimerNotifications.ACTION_PLUS:
                RestTimerNotifications.adjust(app, session, +1);
                break;
            case RestTimerNotifications.ACTION_SKIP:
                RestTimerNotifications.skip(app, session);
                break;
            case RestTimerNotifications.ACTION_RESUME:
                RestTimerNotifications.resume(app, session);
                break;
            case RestTimerNotifications.ACTION_EXTEND:
                RestTimerNotifications.extendFinished(app, session);
                break;
            case RestTimerNotifications.ACTION_DISMISSED:
                RestTimerNotifications.onDismissed(app, session);
                break;
            case RestTimerNotifications.ACTION_EXACT_ALARM_PERMISSION_CHANGED:
                // User granted "Alarms & reminders" (API 31+): upgrade a running rest to an exact alarm.
                RestTimerNotifications.rescheduleIfRunning(app);
                break;
            case Intent.ACTION_BOOT_COMPLETED:
                // Alarms and notifications do not survive a reboot: re-arm a rest that is still running,
                // and show a workout session that is still active.
                RestTimerNotifications.onBoot(app);
                WorkoutSession.onBoot(app);
                LiveActivityNotifications.onBoot(app);
                break;
            default:
                break;
        }
    }
}
