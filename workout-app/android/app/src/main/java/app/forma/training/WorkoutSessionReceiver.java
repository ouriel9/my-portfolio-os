package app.forma.training;

import android.content.BroadcastReceiver;
import android.content.Context;
import android.content.Intent;
import android.net.Uri;
import android.os.Build;
import android.os.VibrationEffect;
import android.os.Vibrator;
import java.util.List;

/**
 * The card's buttons and pill, its swipe-away, the rest-end alert's body tap, the end-of-rest
 * alarm and the stale-session alarm (docs/V3-WORKOUT-UX.md §4.7). Declared
 * android:exported="false": only this app's PendingIntents reach it. Works after process death
 * (WorkoutSession restores from its prefs).
 *
 * <p>A button's set id comes from its data URI ({@code spotter-session://<c>/<setId>}, one
 * PendingIntent per set under the same request code), so a stale rendering names the set it
 * showed and the mirror drops it (§2.5 row 2). An applied press gives a short vibration that
 * follows the rest-vibration setting: a click, a double click for an undo (§4.7).
 */
public class WorkoutSessionReceiver extends BroadcastReceiver {

    static final String ACTION_COMMAND = "app.forma.training.workout.COMMAND";
    static final String ACTION_ALARM = "app.forma.training.workout.ALARM";
    static final String ACTION_DISMISSED = "app.forma.training.workout.DISMISSED";
    static final String ACTION_STALE = "app.forma.training.workout.STALE";
    static final String ACTION_ALERT_DISMISS = "app.forma.training.workout.ALERT_DISMISS";
    /** The live activity's Pause / Resume and the "Still going?" Resume (LiveActivityNotifications). */
    static final String ACTION_ACTIVITY = "app.forma.training.activity.COMMAND";
    static final String ACTION_ACTIVITY_CHECK = "app.forma.training.activity.CHECK";

    static final String EXTRA_COMMAND = "c";
    static final String EXTRA_VALUE = "v";
    static final String EXTRA_SET = "id";
    static final String EXTRA_R = "r";
    static final String EXTRA_W = "w";
    static final String EXTRA_HAS_W = "hasW";
    static final String EXTRA_SESSION = "sessionId";
    static final String EXTRA_ENDS_AT = "endsAt";
    static final String EXTRA_KEY = "key";

    /** The click's length below API 29 (no predefined effects). */
    static final long CLICK_MS = 20L;

    @Override
    public void onReceive(Context context, Intent intent) {
        String action = intent != null ? intent.getAction() : null;
        if (action == null) return;
        Context app = context.getApplicationContext();
        switch (action) {
            case ACTION_COMMAND: {
                String c = intent.getStringExtra(EXTRA_COMMAND);
                Double v = intent.hasExtra(EXTRA_VALUE) ? intent.getDoubleExtra(EXTRA_VALUE, 0d) : null;
                Double r = intent.hasExtra(EXTRA_R) ? intent.getDoubleExtra(EXTRA_R, 0d) : null;
                boolean hasW = intent.getBooleanExtra(EXTRA_HAS_W, false);
                Double w = hasW && intent.hasExtra(EXTRA_W) ? intent.getDoubleExtra(EXTRA_W, 0d) : null;
                String id = setIdOf(intent.getData(), intent.getStringExtra(EXTRA_SET));
                int feedback = WorkoutSession.pressFromCard(app, c, v, id, r, w, hasW, intent.getStringExtra(EXTRA_SESSION));
                if (feedback != WorkoutSession.FEEDBACK_NONE && restVibration(app)) vibrate(app, feedback == WorkoutSession.FEEDBACK_DOUBLE);
                break;
            }
            case ACTION_ALARM:
                WorkoutSession.onAlarm(app, intent.getLongExtra(EXTRA_ENDS_AT, 0L));
                break;
            case ACTION_DISMISSED:
                WorkoutSession.onDismissed(app, intent.getStringExtra(EXTRA_KEY));
                break;
            case ACTION_ALERT_DISMISS:
                WorkoutSession.onAlertDismiss(app);
                break;
            case ACTION_STALE:
                WorkoutSession.onStaleAlarm(app);
                break;
            case ACTION_ACTIVITY:
                LiveActivityNotifications.onCommand(app, intent.getStringExtra(EXTRA_SESSION), intent.getStringExtra(EXTRA_COMMAND));
                break;
            case ACTION_ACTIVITY_CHECK:
                LiveActivityNotifications.onCheckAlarm(app, intent.getStringExtra(EXTRA_SESSION));
                break;
            default:
                break;
        }
    }

    /** The set id of a button: its data URI's path ("-" = none), else the extra. */
    static String setIdOf(Uri data, String extra) {
        if (data != null) {
            List<String> seg = data.getPathSegments();
            String last = seg != null && !seg.isEmpty() ? seg.get(seg.size() - 1) : null;
            if (last != null && !last.isEmpty()) return "-".equals(last) ? null : last;
        }
        return extra != null && !extra.isEmpty() ? extra : null;
    }

    /** restVibration (the rest timer's alert mode): on unless sound-only or silent. */
    private static boolean restVibration(Context ctx) {
        RestTimerNotifications.State s = RestTimerNotifications.load(ctx);
        String mode = s.alertMode;
        if (RestTimerNotifications.MODE_SOUND.equals(mode) || RestTimerNotifications.MODE_SILENT.equals(mode)) return false;
        return !RestTimerNotifications.MODE_ALARM.equals(mode) || s.vibrate;
    }

    @SuppressWarnings("deprecation") // Vibrator service lookup and the API 24-25 one-shot
    private static void vibrate(Context ctx, boolean twice) {
        try {
            Vibrator v = (Vibrator) ctx.getSystemService(Context.VIBRATOR_SERVICE);
            if (v == null || !v.hasVibrator()) return;
            if (Build.VERSION.SDK_INT >= 29) {
                v.vibrate(VibrationEffect.createPredefined(twice ? VibrationEffect.EFFECT_DOUBLE_CLICK : VibrationEffect.EFFECT_CLICK));
            } else if (Build.VERSION.SDK_INT >= 26) {
                v.vibrate(twice ? VibrationEffect.createWaveform(new long[] { 0L, CLICK_MS, 80L, CLICK_MS }, -1) : VibrationEffect.createOneShot(CLICK_MS, VibrationEffect.DEFAULT_AMPLITUDE));
            } else {
                v.vibrate(twice ? new long[] { 0L, CLICK_MS, 80L, CLICK_MS } : new long[] { 0L, CLICK_MS }, -1);
            }
        } catch (RuntimeException ignored) {
            // no vibration: the card still changes
        }
    }
}
