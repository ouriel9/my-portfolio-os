package app.forma.training;

import android.content.BroadcastReceiver;
import android.content.Context;
import android.content.Intent;

/**
 * The workout notification's buttons ([Finish set] / [Start set] / [+30] / [Skip] / [Undo]), its
 * swipe-away, the end-of-rest alarm and the stale-session alarm (3 h untouched). Declared android:exported="false": only this app's
 * PendingIntents reach it. Works after process death (WorkoutSession restores from its prefs).
 */
public class WorkoutSessionReceiver extends BroadcastReceiver {

    static final String ACTION_COMMAND = "app.forma.training.workout.COMMAND";
    static final String ACTION_ALARM = "app.forma.training.workout.ALARM";
    static final String ACTION_DISMISSED = "app.forma.training.workout.DISMISSED";
    static final String ACTION_STALE = "app.forma.training.workout.STALE";

    static final String EXTRA_COMMAND = "c";
    static final String EXTRA_VALUE = "v";
    static final String EXTRA_SESSION = "sessionId";
    static final String EXTRA_ENDS_AT = "endsAt";
    static final String EXTRA_KEY = "key";

    @Override
    public void onReceive(Context context, Intent intent) {
        String action = intent != null ? intent.getAction() : null;
        if (action == null) return;
        Context app = context.getApplicationContext();
        switch (action) {
            case ACTION_COMMAND: {
                String c = intent.getStringExtra(EXTRA_COMMAND);
                Double v = intent.hasExtra(EXTRA_VALUE) ? intent.getDoubleExtra(EXTRA_VALUE, 0d) : null;
                WorkoutSession.press(app, c, v, WorkoutMirror.SRC_NOTIFICATION, intent.getStringExtra(EXTRA_SESSION));
                break;
            }
            case ACTION_ALARM:
                WorkoutSession.onAlarm(app, intent.getLongExtra(EXTRA_ENDS_AT, 0L));
                break;
            case ACTION_DISMISSED:
                WorkoutSession.onDismissed(app, intent.getStringExtra(EXTRA_KEY));
                break;
            case ACTION_STALE:
                WorkoutSession.onStaleAlarm(app);
                break;
            default:
                break;
        }
    }
}
