package app.forma.training;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.content.Context;
import android.content.Intent;
import android.content.res.Configuration;
import android.graphics.drawable.Icon;
import android.os.Build;
import android.os.Bundle;
import android.os.SystemClock;
import android.view.View;
import android.widget.RemoteViews;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Builds the workout session notifications (docs/NATIVE-V2.md):
 * <ul>
 *   <li>the ONE ongoing notification (id {@link #ID_ONGOING}, also the foreground-service
 *       notification): working = exercise, "Set 2/4 · 80 kg × 8", progress, count-up timer,
 *       [Finish set]; rest = countdown to restEndsAt, the next set, [Start set] [+30] [Skip].
 *       Android 16+: Notification.ProgressStyle (segments = exercises, points = set boundaries)
 *       and a Live Update request; older: a decorated custom view (collapsed + expanded).</li>
 *   <li>the rest-end alert (id {@link #ID_ALERT}, shared with the rest timer's "rest over" so the
 *       two can never both show): auto-cancelling, loud on the rest timer's channel for the
 *       chosen alert mode, quiet while Spotter is on screen (the in-app cue plays then).</li>
 * </ul>
 * Text comes from res/values(-iw)/workout_session.xml in the plan's language (not the system
 * language), so the notification matches the app.
 */
final class WorkoutNotifications {

    private WorkoutNotifications() {}

    static final int ID_ONGOING = 7401;
    /** Same id as the rest timer's "rest over" notification (RestTimerNotifications.ID_FINISHED). */
    static final int ID_ALERT = RestTimerNotifications.ID_FINISHED;

    static final String CH_SESSION = "forma_workout_session";
    static final String CH_REST_QUIET = "forma_workout_rest_quiet";

    static final String EXTRA_ROUTE = "app.forma.training.ROUTE";
    static final String ROUTE_FOCUS = "/focus";

    private static final int REQ_OPEN = 7420;
    private static final int REQ_DISMISSED = 7421;
    private static final int REQ_START = 7422;
    private static final int REQ_FINISH = 7423;
    private static final int REQ_PLUS = 7424;
    private static final int REQ_SKIP = 7425;
    private static final int REQ_UNDO = 7426;
    private static final int REQ_ALERT_START = 7427;
    private static final int REQ_ALERT_PLUS = 7428;

    static final int ADJUST_REST_SEC = 30;
    private static final long ALERT_TIMEOUT_MS = 5L * 60_000L;

    /** Bidi isolates (LRI … PDI): only around signed numbers ("+30", "+5 kg"), see isolateSigned(). */
    private static final char LRI = '⁦';
    private static final char PDI = '⁩';

    // =========================================================================================
    // Language
    // =========================================================================================

    /** A context whose resources (and layout direction) follow the plan's language. */
    @SuppressWarnings("deprecation") // new Locale(...): "iw" is the code Android's resources use for Hebrew (values-iw)
    static Context localized(Context ctx, String locale) {
        Locale l = "he".equals(locale) ? new Locale("iw", "IL") : Locale.ENGLISH;
        Configuration c = new Configuration(ctx.getResources().getConfiguration());
        c.setLocale(l);
        c.setLayoutDirection(l);
        try {
            return ctx.createConfigurationContext(c);
        } catch (RuntimeException e) {
            return ctx;
        }
    }

    /**
     * In Hebrew a leading "+" / "−" would be mirrored to the far side of its number ("30+"), so a
     * signed number is wrapped in an LTR isolate. Plain numbers ("2/4", "80", "11/32") are left
     * alone: they already render left-to-right, and fewer control characters is kinder to
     * watches that mirror the notification text.
     */
    static String isolateSigned(String s, boolean rtl) {
        if (!rtl || s == null || s.isEmpty()) return s;
        StringBuilder out = new StringBuilder(s.length() + 4);
        int i = 0;
        int n = s.length();
        while (i < n) {
            char ch = s.charAt(i);
            boolean sign = ch == '+' || ch == '-' || ch == '−';
            boolean startsToken = i == 0 || Character.isWhitespace(s.charAt(i - 1)) || s.charAt(i - 1) == '(';
            if (sign && startsToken && i + 1 < n && Character.isDigit(s.charAt(i + 1))) {
                int j = i + 1;
                while (j < n && (Character.isDigit(s.charAt(j)) || s.charAt(j) == '.' || s.charAt(j) == ',' || s.charAt(j) == ':')) j++;
                out.append(LRI).append(s, i, j).append(PDI);
                i = j;
            } else {
                out.append(ch);
                i++;
            }
        }
        return out.toString();
    }

    /** Everything the renderers need, captured under WorkoutSession's lock. */
    static final class Frame {
        final WorkoutMirror.Plan plan;
        final WorkoutMirror.Snapshot state;
        /** Cursor step (rest: the upcoming one), null when done. */
        final WorkoutMirror.Step step;
        /** ready / working: the open step after the cursor; rest: null (the cursor is the next set). */
        final WorkoutMirror.Step after;
        final boolean canUndo;
        final long now;

        Frame(WorkoutMirror.Plan plan, WorkoutMirror.Snapshot state, WorkoutMirror.Step step, WorkoutMirror.Step after, boolean canUndo, long now) {
            this.plan = plan;
            this.state = state;
            this.step = step;
            this.after = after;
            this.canUndo = canUndo;
            this.now = now;
        }

        boolean rest() {
            return WorkoutMirror.REST.equals(state.phase);
        }

        boolean overtime() {
            return rest() && (state.restEndsAt == null || state.restEndsAt <= now);
        }

        /** Changes whenever the phase or the cursor set changes (the dismissal key). */
        String phaseKey() {
            return plan.sessionId + "|" + state.phase + "|" + (step != null ? step.setId : "") + "|" + state.phaseStartedAt;
        }
    }

    /** Text of one frame in the plan's language. */
    static final class Texts {
        final Context lc;
        final String l;
        final boolean rtl;

        Texts(Context ctx, String locale) {
            this.l = "he".equals(locale) ? "he" : "en";
            this.rtl = "he".equals(l);
            this.lc = localized(ctx, l);
        }

        String s(int id, Object... args) {
            return isolateSigned(lc.getString(id, args), rtl);
        }

        /** "Set 2/4" / "Warm-up 1/2". */
        String setLabel(WorkoutMirror.Step st) {
            String n = st.setNo + "/" + st.setCount;
            return lc.getString(st.isWarmup() ? R.string.ws_warmup_n : R.string.ws_set_n, n);
        }

        /** "80 kg × 8", "45 s", "8" (no load), "" — with the given reps for the cursor set. */
        String load(WorkoutMirror.Step st, Integer reps) {
            String w = st.weightLabel.get(l);
            String what;
            if (st.durationSec != null) what = lc.getString(R.string.ws_seconds, String.valueOf(st.durationSec));
            else if (reps != null) what = String.valueOf(reps);
            else what = "";
            if (w.isEmpty()) return what;
            if (what.isEmpty()) return w;
            return lc.getString(R.string.ws_load_reps, w, what);
        }

        /** "Set 2/4 · 80 kg × 8". */
        String setLine(WorkoutMirror.Step st, Integer reps) {
            String load = load(st, reps);
            return isolateSigned(load.isEmpty() ? setLabel(st) : setLabel(st) + " · " + load, rtl);
        }

        String exercise(WorkoutMirror.Step st) {
            return st.exercise.get(l);
        }

        /** "Exercise 3/8 · 11/32". */
        String progress(Frame f) {
            int exNo = f.step != null ? f.step.exerciseNo : f.state.exerciseNo;
            int exCount = Math.max(f.plan.exerciseCount, exNo);
            return lc.getString(R.string.ws_progress, exNo + "/" + exCount, f.state.setsDone + "/" + f.state.setsTotal);
        }
    }

    // =========================================================================================
    // Channels
    // =========================================================================================

    static void ensureChannels(Context ctx, Texts t) {
        if (Build.VERSION.SDK_INT < 26) return;
        NotificationManager nm = ctx.getSystemService(NotificationManager.class);
        if (nm == null) return;
        NotificationChannel session = new NotificationChannel(CH_SESSION, t.lc.getString(R.string.ws_channel_session), NotificationManager.IMPORTANCE_LOW);
        session.setDescription(t.lc.getString(R.string.ws_channel_session_desc));
        session.setShowBadge(false);
        session.setSound(null, null);
        session.enableVibration(false);
        session.setLockscreenVisibility(Notification.VISIBILITY_PUBLIC);
        NotificationChannel quiet = new NotificationChannel(CH_REST_QUIET, t.lc.getString(R.string.ws_channel_quiet), NotificationManager.IMPORTANCE_DEFAULT);
        quiet.setDescription(t.lc.getString(R.string.ws_channel_quiet_desc));
        quiet.setShowBadge(false);
        quiet.setSound(null, null);
        quiet.enableVibration(false);
        quiet.setLockscreenVisibility(Notification.VISIBILITY_PUBLIC);
        // Re-creating an existing channel only updates its name / description (language switch).
        nm.createNotificationChannel(session);
        nm.createNotificationChannel(quiet);
    }

    // =========================================================================================
    // The ongoing notification
    // =========================================================================================

    /**
     * @param fgs posted as the foreground service's notification: on Android 8-15 it is then
     *            colourised with the accent (the platform colours no other notification, so a plain
     *            one keeps the shade's own colours, and the custom views their theme text colours).
     */
    @SuppressWarnings("deprecation") // setPriority: API 24-25 have no channels
    static Notification ongoing(Context ctx, Frame f, int accent, boolean fgs) {
        Texts t = new Texts(ctx, f.plan.locale);
        ensureChannels(ctx, t);
        Notification.Builder b = builder(ctx, CH_SESSION)
            .setSmallIcon(R.drawable.ic_stat_forma)
            .setColor(accent)
            .setOngoing(true)
            .setOnlyAlertOnce(true)
            .setAutoCancel(false)
            .setVisibility(Notification.VISIBILITY_PUBLIC)
            .setContentIntent(openFocus(ctx, REQ_OPEN))
            .setDeleteIntent(dismissed(ctx, f.phaseKey()));
        if (Build.VERSION.SDK_INT >= 30) b.setCategory(Notification.CATEGORY_WORKOUT);
        else b.setCategory(Notification.CATEGORY_PROGRESS);
        if (Build.VERSION.SDK_INT >= 31) b.setForegroundServiceBehavior(Notification.FOREGROUND_SERVICE_IMMEDIATE);
        if (Build.VERSION.SDK_INT < 26) {
            b.setPriority(Notification.PRIORITY_LOW);
        }

        String title;
        String text;
        String chip;
        String next = null;
        // chronometer: base time (epoch ms) and direction; when 0 = none
        long chronoAt = 0L;
        boolean countDown = false;
        String sub = t.progress(f);
        List<Notification.Action> actions = new ArrayList<>();
        WorkoutMirror.Snapshot s = f.state;

        if (WorkoutMirror.DONE.equals(s.phase) || f.step == null) {
            title = t.s(s.ended ? R.string.ws_ended_title : R.string.ws_done_title);
            text = t.s(s.ended ? R.string.ws_ended_text : R.string.ws_done_text);
            chip = t.s(R.string.ws_chip_done);
            sub = t.lc.getString(R.string.ws_sets_done, s.setsDone + "/" + s.setsTotal);
            if (!s.ended && f.canUndo) actions.add(action(ctx, t.s(R.string.ws_action_undo), WorkoutMirror.C_UNDO, null, REQ_UNDO, f));
        } else if (f.rest()) {
            title = t.s(R.string.ws_rest_title, t.exercise(f.step));
            text = t.s(R.string.ws_next, t.setLine(f.step, f.step.reps));
            chip = t.s(R.string.ws_chip_rest);
            chronoAt = s.restEndsAt != null ? s.restEndsAt : f.now;
            countDown = true;
            actions.add(action(ctx, t.s(R.string.ws_action_start), WorkoutMirror.C_START, null, REQ_START, f));
            actions.add(action(ctx, t.s(R.string.ws_action_plus, ADJUST_REST_SEC), WorkoutMirror.C_ADJUST_REST, (double) ADJUST_REST_SEC, REQ_PLUS, f));
            if (!f.overtime()) actions.add(action(ctx, t.s(R.string.ws_action_skip), WorkoutMirror.C_END_REST, null, REQ_SKIP, f));
        } else if (WorkoutMirror.WORKING.equals(s.phase)) {
            title = t.exercise(f.step);
            text = t.setLine(f.step, s.pendingReps != null ? s.pendingReps : f.step.reps);
            chip = t.s(R.string.ws_chip_working);
            chronoAt = s.phaseStartedAt;
            if (f.after != null) next = nextLine(t, f.step, f.after);
            actions.add(action(ctx, t.s(R.string.ws_action_finish), WorkoutMirror.C_FINISH, null, REQ_FINISH, f));
        } else {
            // ready
            title = t.exercise(f.step);
            text = t.setLine(f.step, s.pendingReps != null ? s.pendingReps : f.step.reps);
            chip = t.s(R.string.ws_chip_ready);
            chronoAt = f.plan.startedAt > 0 ? f.plan.startedAt : 0L; // workout time
            if (f.after != null) next = nextLine(t, f.step, f.after);
            actions.add(action(ctx, t.s(R.string.ws_action_start), WorkoutMirror.C_START, null, REQ_START, f));
        }

        b.setContentTitle(title);
        for (Notification.Action a : actions) b.addAction(a);

        WorkoutProgress pg = WorkoutProgress.of(f.plan, s);
        if (Build.VERSION.SDK_INT >= 36) {
            // Android 16: system-rendered progress (no custom views: a Live Update must be a standard
            // template, uncolorized, ongoing, with a title). The header carries the progress text
            // and the system chronometer; the text also says what comes next (the custom views'
            // "next" line below 36), after the set line so a short line still shows the set.
            b.setContentText(withNext(text, next));
            b.setSubText(sub);
            if (chronoAt > 0) {
                b.setWhen(chronoAt).setShowWhen(true).setUsesChronometer(true).setChronometerCountDown(countDown);
            } else {
                b.setShowWhen(false).setUsesChronometer(false);
            }
            Notification.ProgressStyle style = new Notification.ProgressStyle().setStyledByProgress(true);
            for (int len : pg.segments) style.addProgressSegment(new Notification.ProgressStyle.Segment(len).setColor(accent));
            for (int p : pg.points) style.addProgressPoint(new Notification.ProgressStyle.Point(p).setColor(accent));
            if (pg.max > 0) style.setProgress(pg.progress);
            b.setStyle(style);
            Bundle extras = new Bundle();
            // Notification.EXTRA_REQUEST_PROMOTED_ONGOING ("android.requestPromotedOngoing"), API 36.1;
            // as an extra it compiles against API 36 and is ignored where unsupported.
            extras.putBoolean("android.requestPromotedOngoing", true);
            b.addExtras(extras);
        } else {
            // Android 7-15: the custom views carry the timer and the progress text, so the decorated
            // header shows neither (no second chronometer, no second "11/32").
            b.setContentText(text);
            b.setShowWhen(false).setUsesChronometer(false);
            Ink ink = Build.VERSION.SDK_INT >= 26 && fgs ? Ink.on(ctx, accent) : null;
            if (Build.VERSION.SDK_INT >= 26 && ink != null) b.setColorized(true);
            RemoteViews small = views(ctx, R.layout.notif_workout_collapsed, t, f, title, text, chip, null, null, chronoAt, countDown, pg, ink);
            RemoteViews big = views(ctx, R.layout.notif_workout_expanded, t, f, title, text, chip, next, sub, chronoAt, countDown, pg, ink);
            b.setStyle(new Notification.DecoratedCustomViewStyle()).setCustomContentView(small).setCustomBigContentView(big);
        }
        return b.build();
    }

    /**
     * Text colours for the custom views on an accent-coloured (colourised) notification: dark ink
     * from workout_session_colors.xml, used only when both ink colours reach 4.5:1 on the accent
     * (else the notification is not colourised at all).
     */
    static final class Ink {
        final int primary;
        final int secondary;
        final int accent;

        private Ink(int primary, int secondary, int accent) {
            this.primary = primary;
            this.secondary = secondary;
            this.accent = accent;
        }

        static Ink on(Context ctx, int accent) {
            int bg = accent | 0xFF000000;
            int primary = ctx.getColor(R.color.ws_ink);
            int secondary = ctx.getColor(R.color.ws_ink_secondary);
            if (contrast(primary, bg) < 4.5 || contrast(secondary, bg) < 4.5) return null;
            return new Ink(primary, secondary, bg);
        }
    }

    /** WCAG contrast ratio of two opaque colours (1..21). */
    static double contrast(int a, int b) {
        double la = luminance(a);
        double lb = luminance(b);
        return (Math.max(la, lb) + 0.05) / (Math.min(la, lb) + 0.05);
    }

    private static double luminance(int argb) {
        return 0.2126 * channel((argb >> 16) & 0xFF) + 0.7152 * channel((argb >> 8) & 0xFF) + 0.0722 * channel(argb & 0xFF);
    }

    private static double channel(int c8) {
        double c = c8 / 255.0;
        return c <= 0.04045 ? c / 12.92 : Math.pow((c + 0.055) / 1.055, 2.4);
    }

    /** A minimal notification for a service start that found no session (removed right away). */
    static Notification placeholder(Context ctx) {
        String lang = Locale.getDefault().getLanguage();
        Texts t = new Texts(ctx, "iw".equals(lang) || "he".equals(lang) ? "he" : "en");
        if (Build.VERSION.SDK_INT >= 26) {
            NotificationManager nm = ctx.getSystemService(NotificationManager.class);
            if (nm != null && nm.getNotificationChannel(CH_SESSION) == null) ensureChannels(ctx, t);
        }
        return builder(ctx, CH_SESSION)
            .setSmallIcon(R.drawable.ic_stat_forma)
            .setContentTitle(t.lc.getString(R.string.ws_channel_session))
            .setOngoing(true)
            .build();
    }

    /**
     * The one-line text of the Android 16 template: "Set 2/4 · 80 kg × 8 · Next: Set 3/4 · 80 kg × 8".
     * Both parts are already bidi-safe (isolateSigned is idempotent), so joining them keeps them so.
     */
    static String withNext(String text, String next) {
        return joinDot(text, next);
    }

    /** "Next: Set 2/2 · 80 kg × 8" (same exercise) or "Next: Curl · Set 1/3 · 12 kg × 10". */
    private static String nextLine(Texts t, WorkoutMirror.Step cur, WorkoutMirror.Step after) {
        String line = t.setLine(after, after.reps);
        if (after.exerciseIndex != cur.exerciseIndex) line = t.exercise(after) + " · " + line;
        return t.s(R.string.ws_next, line);
    }

    private static RemoteViews views(
        Context ctx,
        int layout,
        Texts t,
        Frame f,
        String title,
        String text,
        String chip,
        String next,
        String sub,
        long chronoAt,
        boolean countDown,
        WorkoutProgress pg,
        Ink ink
    ) {
        RemoteViews v = new RemoteViews(ctx.getPackageName(), layout);
        // The plan's language decides the direction, also when the system language differs.
        v.setInt(R.id.ws_root, "setLayoutDirection", t.rtl ? View.LAYOUT_DIRECTION_RTL : View.LAYOUT_DIRECTION_LTR);
        v.setTextViewText(R.id.ws_title, title);
        v.setTextViewText(R.id.ws_line, text);
        if (ink != null) {
            // On the accent background the theme's text colours (white in a dark shade) would be unreadable.
            v.setTextColor(R.id.ws_title, ink.primary);
            v.setTextColor(R.id.ws_chrono, ink.primary);
            v.setTextColor(R.id.ws_line, ink.secondary);
        }
        if (chronoAt > 0) {
            long base = SystemClock.elapsedRealtime() + (chronoAt - f.now);
            v.setChronometer(R.id.ws_chrono, base, null, true);
            v.setChronometerCountDown(R.id.ws_chrono, countDown);
            v.setViewVisibility(R.id.ws_chrono, View.VISIBLE);
        } else {
            v.setViewVisibility(R.id.ws_chrono, View.GONE);
        }
        if (layout == R.layout.notif_workout_expanded) {
            v.setTextViewText(R.id.ws_chip, chip);
            if (ink != null) {
                // The accent chip would vanish on the accent background: ink chip, accent letters.
                v.setInt(R.id.ws_chip, "setBackgroundResource", R.drawable.ws_chip_bg_ink);
                v.setTextColor(R.id.ws_chip, ink.accent);
                v.setTextColor(R.id.ws_next, ink.secondary);
                v.setTextColor(R.id.ws_progress_text, ink.secondary);
            }
            if (next != null && !next.isEmpty()) {
                v.setTextViewText(R.id.ws_next, next);
                v.setViewVisibility(R.id.ws_next, View.VISIBLE);
            } else {
                v.setViewVisibility(R.id.ws_next, View.GONE);
            }
            v.setTextViewText(R.id.ws_progress_text, sub != null ? sub : "");
            // Two bars with fixed tints (a ProgressBar tint is not settable remotely before Android 12):
            // accent on the shade's background, ink on the accent background.
            int shown = ink != null ? R.id.ws_progress_ink : R.id.ws_progress;
            int hidden = ink != null ? R.id.ws_progress : R.id.ws_progress_ink;
            v.setViewVisibility(hidden, View.GONE);
            if (pg.max > 0) {
                v.setProgressBar(shown, pg.max, pg.progress, false);
                v.setViewVisibility(shown, View.VISIBLE);
            } else {
                v.setViewVisibility(shown, View.GONE);
            }
        }
        return v;
    }

    // =========================================================================================
    // The rest-end alert
    // =========================================================================================

    /**
     * "Rest over · Set 3/4" / "Bench press · 80 kg × 8". {@code channel} is the rest timer's
     * channel for the alert mode (loud) or {@link #CH_REST_QUIET}.
     */
    @SuppressWarnings("deprecation") // setPriority: API 24-25 have no channels
    static Notification alert(Context ctx, Frame f, String channel, boolean loud, int accent) {
        Texts t = new Texts(ctx, f.plan.locale);
        ensureChannels(ctx, t);
        WorkoutMirror.Step st = f.step;
        String title = st != null ? t.s(R.string.ws_alert_title, t.setLabel(st)) : t.s(R.string.ws_alert_title_plain);
        String text = st != null ? isolateSigned(joinDot(t.exercise(st), t.load(st, st.reps)), t.rtl) : "";
        Notification.Builder b = builder(ctx, channel)
            .setSmallIcon(R.drawable.ic_stat_forma)
            .setColor(accent)
            .setContentTitle(title)
            .setContentText(text)
            .setCategory(Notification.CATEGORY_ALARM)
            .setVisibility(Notification.VISIBILITY_PUBLIC)
            .setAutoCancel(true)
            .setWhen(f.state.restEndsAt != null ? f.state.restEndsAt : f.now)
            .setShowWhen(true)
            .setContentIntent(openFocus(ctx, REQ_OPEN));
        if (Build.VERSION.SDK_INT >= 26) b.setTimeoutAfter(ALERT_TIMEOUT_MS);
        if (Build.VERSION.SDK_INT < 26) {
            b.setPriority(Notification.PRIORITY_HIGH);
            if (loud) RestTimerNotifications.applyLegacyAlert(ctx, b);
        }
        b.addAction(action(ctx, t.s(R.string.ws_action_start), WorkoutMirror.C_START, null, REQ_ALERT_START, f));
        b.addAction(action(ctx, t.s(R.string.ws_action_plus, ADJUST_REST_SEC), WorkoutMirror.C_ADJUST_REST, (double) ADJUST_REST_SEC, REQ_ALERT_PLUS, f));
        return b.build();
    }

    private static String joinDot(String a, String b) {
        if (a == null || a.isEmpty()) return b == null ? "" : b;
        if (b == null || b.isEmpty()) return a;
        return a + " · " + b;
    }

    // =========================================================================================
    // Intents
    // =========================================================================================

    @SuppressWarnings("deprecation")
    private static Notification.Builder builder(Context ctx, String channel) {
        return Build.VERSION.SDK_INT >= 26 ? new Notification.Builder(ctx, channel) : new Notification.Builder(ctx);
    }

    /** Opens Spotter in focus mode (MainActivity is singleTask: a running app gets onNewIntent). */
    static PendingIntent openFocus(Context ctx, int requestCode) {
        Intent i = new Intent(ctx, MainActivity.class)
            .setAction(Intent.ACTION_MAIN)
            .addCategory(Intent.CATEGORY_LAUNCHER)
            .putExtra(EXTRA_ROUTE, ROUTE_FOCUS)
            .addFlags(Intent.FLAG_ACTIVITY_NEW_TASK | Intent.FLAG_ACTIVITY_SINGLE_TOP);
        return PendingIntent.getActivity(ctx, requestCode, i, PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_UPDATE_CURRENT);
    }

    private static PendingIntent dismissed(Context ctx, String phaseKey) {
        Intent i = new Intent(ctx, WorkoutSessionReceiver.class)
            .setAction(WorkoutSessionReceiver.ACTION_DISMISSED)
            .putExtra(WorkoutSessionReceiver.EXTRA_KEY, phaseKey);
        return PendingIntent.getBroadcast(ctx, REQ_DISMISSED, i, PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_UPDATE_CURRENT);
    }

    private static Notification.Action action(Context ctx, String label, String command, Double value, int requestCode, Frame f) {
        Intent i = new Intent(ctx, WorkoutSessionReceiver.class)
            .setAction(WorkoutSessionReceiver.ACTION_COMMAND)
            .putExtra(WorkoutSessionReceiver.EXTRA_COMMAND, command)
            .putExtra(WorkoutSessionReceiver.EXTRA_SESSION, f.plan.sessionId);
        if (value != null) i.putExtra(WorkoutSessionReceiver.EXTRA_VALUE, value.doubleValue());
        PendingIntent pi = PendingIntent.getBroadcast(ctx, requestCode, i, PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_UPDATE_CURRENT);
        return new Notification.Action.Builder(Icon.createWithResource(ctx, R.drawable.ic_stat_forma), label, pi).build();
    }
}
