package app.forma.training;

import android.app.AlarmManager;
import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.content.Context;
import android.content.Intent;
import android.content.SharedPreferences;
import android.net.Uri;
import android.os.Build;
import android.os.SystemClock;
import android.util.TypedValue;
import android.view.View;
import android.widget.RemoteViews;
import androidx.core.app.NotificationCompat;
import androidx.core.content.ContextCompat;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

/**
 * The live activity card 7404 and its "Still going?" question 7405 (docs/V3-WORKOUT-UX.md §4.16,
 * docs/V3-CONTRACTS.md §10.4). No foreground service: the chronometer ticks by itself. The native
 * prefs are a cache JS overwrites on every change; a Pause / Resume pressed on the card is applied
 * here at once, queued with source 'notification', emitted as 'activity' and drained by JS.
 *
 * <p>CLASSIC (the default): the session's colour card with big buttons (owner directive): the
 * collapsed row with the hero over the title and a Pause / Resume pill; the expanded card with a 56 dp
 * hero, a full-width Pause / Resume button and End. LIVE (Android 16+, opt-in): a promoted
 * chronometer card with system actions, requested only when no lifting session is live (§2.10).
 */
final class LiveActivityNotifications {

    private LiveActivityNotifications() {}

    static final int ID_CARD = 7404;
    static final int ID_CHECK = 7405;
    static final String CH_ACTIVITY = "forma_live_activity";
    static final String CH_CHECK = "forma_live_activity_check";

    static final String ROUTE_LIVE = "/activity/live";
    static final String ROUTE_LIVE_END = "/activity/live/end";

    // Request codes 7440-7449 (§4.1)
    static final int REQ_OPEN = 7440;
    static final int REQ_PAUSE = 7441;
    static final int REQ_RESUME = 7442;
    static final int REQ_END = 7443;
    static final int REQ_CHECK_ALARM = 7444;
    static final int REQ_CHECK_OPEN = 7445;
    static final int REQ_CHECK_CONTINUE = 7446;
    static final int REQ_CHECK_END = 7447;
    static final int REQ_PILL = 7448;

    static final String C_PAUSE = "pause";
    static final String C_RESUME = "resume";
    static final String C_CONTINUE = "continue";

    static final long CHECK_TIMEOUT_MS = 30L * 60_000L;

    private static final String PREFS = "spotter_live_activity";
    private static final String K_STATE = "state";
    private static final String K_QUEUE = "queue";
    /** {@link #askedKey}: the question already asked; JS's start / update overwrite K_STATE, not this. */
    private static final String K_ASKED = "asked";
    private static final Object LOCK = new Object();

    /** The cached activity (JS's {@code activityStart} / {@code activityUpdate} fields). */
    static final class State {
        String sid = "";
        String type = "other";
        String label = "";
        long startedAt;
        Long pausedAt;
        long pausedMs;
        long checkAt;
        String locale = "he";
        String notificationStyle = "auto";

        boolean paused() {
            return pausedAt != null;
        }

        /** Active time at {@code now} (pauses excluded). */
        long activeMs(long now) {
            long end = pausedAt != null ? pausedAt : now;
            return Math.max(0L, end - startedAt - pausedMs);
        }

        JSONObject toJson() {
            JSONObject o = new JSONObject();
            try {
                o.put("sid", sid).put("type", type).put("label", label).put("startedAt", startedAt);
                o.put("pausedAt", pausedAt != null ? pausedAt : JSONObject.NULL);
                o.put("pausedMs", pausedMs).put("checkAt", checkAt).put("locale", locale).put("notificationStyle", notificationStyle);
            } catch (JSONException ignored) {
                // plain values
            }
            return o;
        }

        /** Merges the fields present in {@code o} (activityUpdate is a partial). */
        void merge(JSONObject o) {
            if (o.has("type")) type = o.optString("type", type);
            if (o.has("label")) label = o.optString("label", label);
            if (o.has("startedAt")) startedAt = o.optLong("startedAt", startedAt);
            if (o.has("pausedAt")) pausedAt = o.isNull("pausedAt") ? null : (Long) o.optLong("pausedAt");
            if (o.has("pausedMs")) pausedMs = Math.max(0L, o.optLong("pausedMs", pausedMs));
            if (o.has("checkAt")) checkAt = o.optLong("checkAt", checkAt);
            if (o.has("locale")) locale = WorkoutMirror.language(o.optString("locale"), WorkoutMirror.LANG_HE); // 'he' | 'en' | 'fr'
            if (o.has("notificationStyle")) {
                String st = o.optString("notificationStyle", "auto");
                notificationStyle = "card".equals(st) || "live".equals(st) ? st : "auto";
            }
        }

        static State fromJson(JSONObject o) {
            if (o == null || o.optString("sid", "").isEmpty()) return null;
            State s = new State();
            s.sid = o.optString("sid", "");
            s.merge(o);
            return s;
        }
    }

    private static SharedPreferences prefs(Context ctx) {
        return ctx.getApplicationContext().getSharedPreferences(PREFS, Context.MODE_PRIVATE);
    }

    static State load(Context ctx) {
        return State.fromJson(WorkoutSessionJson.parse(prefs(ctx).getString(K_STATE, null)));
    }

    private static void save(Context ctx, State s) {
        prefs(ctx).edit().putString(K_STATE, s.toJson().toString()).apply();
    }

    // =========================================================================================
    // JS → native
    // =========================================================================================

    static boolean start(Context ctx, JSONObject o) {
        State s = State.fromJson(o);
        if (s == null || s.label.isEmpty() || s.startedAt <= 0L) return false;
        synchronized (LOCK) {
            State before = load(ctx);
            if (before != null && !before.sid.equals(s.sid)) prefs(ctx).edit().remove(K_QUEUE).apply();
            save(ctx, s);
            render(ctx, s);
            armCheck(ctx, s);
        }
        return true;
    }

    static void update(Context ctx, JSONObject o) {
        if (o == null) return;
        synchronized (LOCK) {
            State s = load(ctx);
            if (s == null || !s.sid.equals(o.optString("sid", ""))) return;
            s.merge(o);
            save(ctx, s);
            render(ctx, s);
            armCheck(ctx, s);
        }
    }

    static void stop(Context ctx, String sid) {
        synchronized (LOCK) {
            State s = load(ctx);
            if (s != null && sid != null && !sid.isEmpty() && !s.sid.equals(sid)) return;
            prefs(ctx).edit().remove(K_STATE).remove(K_ASKED).apply();
            cancel(ctx, ID_CARD);
            cancel(ctx, ID_CHECK);
            cancelCheck(ctx);
        }
    }

    /** Returns and clears the queued presses: [{sid, c, at}]. */
    static JSONArray drain(Context ctx) {
        synchronized (LOCK) {
            JSONArray q = WorkoutSessionJson.parseArray(prefs(ctx).getString(K_QUEUE, null));
            prefs(ctx).edit().remove(K_QUEUE).apply();
            return q != null ? q : new JSONArray();
        }
    }

    // =========================================================================================
    // Presses (WorkoutSessionReceiver) and the 7405 alarm
    // =========================================================================================

    static void onCommand(Context ctx, String sid, String c) {
        JSONArray emitted = new JSONArray();
        synchronized (LOCK) {
            State s = load(ctx);
            if (s == null || sid == null || !s.sid.equals(sid)) return;
            long now = System.currentTimeMillis();
            if (C_CONTINUE.equals(c)) {
                cancel(ctx, ID_CHECK);
                return;
            }
            if (C_PAUSE.equals(c) && !s.paused()) {
                s.pausedAt = now;
            } else if (C_RESUME.equals(c) && s.paused()) {
                s.pausedMs += Math.max(0L, now - s.pausedAt);
                s.pausedAt = null;
            } else {
                return;
            }
            save(ctx, s);
            JSONArray q = WorkoutSessionJson.parseArray(prefs(ctx).getString(K_QUEUE, null));
            if (q == null) q = new JSONArray();
            try {
                JSONObject e = new JSONObject().put("sid", sid).put("c", c).put("at", now).put("source", "notification");
                q.put(e);
                emitted.put(e);
            } catch (JSONException ignored) {
                // plain values
            }
            prefs(ctx).edit().putString(K_QUEUE, q.toString()).apply();
            render(ctx, s);
        }
        WorkoutSessionPlugin.emitActivity(emitted);
    }

    static void onCheckAlarm(Context ctx, String sid) {
        synchronized (LOCK) {
            State s = load(ctx);
            if (s == null || sid == null || !s.sid.equals(sid)) return;
            if (!shouldAsk(s.sid, s.checkAt, prefs(ctx).getString(K_ASKED, null))) return;
            prefs(ctx).edit().putString(K_ASKED, askedKey(s.sid, s.checkAt)).apply();
            postCheck(ctx, s);
        }
    }

    /** The question asked for one activity at one checkAt. */
    static String askedKey(String sid, long checkAt) {
        return sid + "@" + checkAt;
    }

    /**
     * "Still going?" is asked once per checkAt (§4.16). JS re-sends the same checkAt with every
     * start (each app launch) and update (each pause or resume), and the boot path re-arms it; once
     * that time has passed, re-arming fired the alarm at once and asked again after every pause,
     * resume and app launch. A later checkAt (a new median) asks again.
     */
    static boolean shouldAsk(String sid, long checkAt, String asked) {
        return checkAt > 0L && !askedKey(sid, checkAt).equals(asked);
    }

    /** After a reboot: the card and the check alarm come back. */
    static void onBoot(Context ctx) {
        synchronized (LOCK) {
            State s = load(ctx);
            if (s == null) return;
            render(ctx, s);
            armCheck(ctx, s);
        }
    }

    // =========================================================================================
    // Rendering
    // =========================================================================================

    static WorkoutCopy.Strings strings(Context ctx, String locale) {
        return new WorkoutNotifications.AndroidStrings(ctx, locale);
    }

    private static void ensureChannels(Context ctx, WorkoutCopy.Strings s) {
        if (Build.VERSION.SDK_INT < 26) return;
        NotificationManager nm = ctx.getSystemService(NotificationManager.class);
        if (nm == null) return;
        NotificationChannel card = new NotificationChannel(CH_ACTIVITY, s.get("la_ch"), NotificationManager.IMPORTANCE_DEFAULT);
        card.setDescription(s.get("la_ch_desc"));
        card.setShowBadge(false);
        card.setSound(null, null);
        card.enableVibration(false);
        card.setLockscreenVisibility(Notification.VISIBILITY_PUBLIC);
        NotificationChannel check = new NotificationChannel(CH_CHECK, s.get("la_ch_check"), NotificationManager.IMPORTANCE_DEFAULT);
        check.setDescription(s.get("la_ch_check_desc"));
        check.setShowBadge(false);
        check.setLockscreenVisibility(Notification.VISIBILITY_PUBLIC);
        nm.createNotificationChannel(card);
        nm.createNotificationChannel(check);
    }

    static int typeIcon(String type, boolean paused) {
        if (paused) return R.drawable.ic_stat_pause;
        switch (type == null ? "" : type) {
            case "tennis":
                return R.drawable.ic_stat_act_tennis;
            case "run":
                return R.drawable.ic_stat_act_run;
            case "treadmill":
                return R.drawable.ic_stat_act_treadmill;
            case "jumprope":
                return R.drawable.ic_stat_act_jumprope;
            default:
                return R.drawable.ic_stat_act_other;
        }
    }

    /** "18:05" in the locale's 24 h form. */
    static String clockOf(long at) {
        return new SimpleDateFormat("HH:mm", Locale.ROOT).format(new Date(at));
    }

    /** "42:10" / "1:42:10": active time, frozen while paused. */
    static String elapsed(long ms) {
        long sec = Math.max(0L, ms / 1000L);
        long h = sec / 3600L;
        long m = (sec % 3600L) / 60L;
        long s = sec % 60L;
        return h > 0 ? String.format(Locale.ROOT, "%d:%02d:%02d", h, m, s) : String.format(Locale.ROOT, "%d:%02d", m, s);
    }

    /** §4.16 durations: under 2 h in minutes, 2 h "שעתיים", then hours. */
    static String duration(WorkoutCopy.Strings s, long ms) {
        long min = Math.max(0L, ms / 60_000L);
        if (min < 120) return s.get("la_dur_min", (int) min);
        long h = min / 60L;
        if (h == 2) return s.get("la_dur_2h");
        return s.get("la_dur_h", (int) h);
    }

    static String title(WorkoutCopy.Strings s, State st) {
        String label = WorkoutBidi.strip(st.label);
        return st.paused() ? s.get("la_title_paused", label) : label;
    }

    static String text(WorkoutCopy.Strings s, State st, long now) {
        return st.paused() ? s.get("la_text_active", elapsed(st.activeMs(now))) : s.get("la_text_started", clockOf(st.startedAt));
    }

    private static void render(Context ctx, State st) {
        if (!RestTimerNotifications.canPost(ctx)) return;
        long now = System.currentTimeMillis();
        WorkoutCopy.Strings s = strings(ctx, st.locale);
        ensureChannels(ctx, s);
        boolean rtl = WorkoutMirror.rtl(st.locale);
        String title = title(s, st);
        String text = text(s, st, now);
        WorkoutCopy.Action primary = st.paused()
            ? new WorkoutCopy.Action(WorkoutCopy.K_LOG, s.get("la_pill_resume"), REQ_RESUME, C_RESUME, st.sid, null, null, null, false)
            : new WorkoutCopy.Action(WorkoutCopy.K_LOG, s.get("la_pill_pause"), REQ_PAUSE, C_PAUSE, st.sid, null, null, null, false);
        PendingIntent primaryPi = command(ctx, primary.req, st.sid, primary.c);
        PendingIntent endPi = WorkoutNotifications.openRoute(ctx, REQ_END, ROUTE_LIVE_END);
        String endLabel = s.get("la_action_end");
        boolean live = !WorkoutSession.isActive(ctx) && WorkoutNotifications.liveEligible(ctx, st.notificationStyle, false);
        Notification n;
        if (live) {
            NotificationCompat.Builder b = new NotificationCompat.Builder(ctx, CH_ACTIVITY)
                .setSmallIcon(typeIcon(st.type, st.paused()))
                .setContentTitle(title)
                .setContentText(text)
                .setOngoing(true)
                .setOnlyAlertOnce(true)
                .setLocalOnly(true)
                .setCategory(Notification.CATEGORY_WORKOUT)
                .setVisibility(NotificationCompat.VISIBILITY_PUBLIC)
                .setColor(ContextCompat.getColor(ctx, R.color.ws_go_bar))
                .setContentIntent(WorkoutNotifications.openRoute(ctx, REQ_OPEN, ROUTE_LIVE))
                .setRequestPromotedOngoing(true)
                .addAction(new NotificationCompat.Action.Builder(0, primary.label, primaryPi).build())
                .addAction(new NotificationCompat.Action.Builder(0, endLabel, endPi).build());
            if (st.paused()) {
                b.setShowWhen(false).setShortCriticalText(elapsed(st.activeMs(now)));
            } else {
                b.setWhen(now - st.activeMs(now)).setShowWhen(true).setUsesChronometer(true);
            }
            n = b.build();
        } else {
            String tone = st.paused() ? WorkoutCopy.TONE_PAUSE : WorkoutCopy.TONE_GO;
            Notification.Builder b = WorkoutNotifications.builder(ctx, CH_ACTIVITY)
                .setSmallIcon(typeIcon(st.type, st.paused()))
                .setContentTitle(title)
                .setContentText(text)
                .setShowWhen(false)
                .setColor(WorkoutNotifications.cardColor(ctx, tone))
                .setOngoing(true)
                .setOnlyAlertOnce(true)
                .setLocalOnly(true)
                .setVisibility(Notification.VISIBILITY_PUBLIC)
                .setContentIntent(WorkoutNotifications.openRoute(ctx, REQ_OPEN, ROUTE_LIVE))
                .setCategory(Build.VERSION.SDK_INT >= 30 ? Notification.CATEGORY_WORKOUT : Notification.CATEGORY_PROGRESS)
                .setCustomContentView(collapsed(ctx, st, s, title, text, primary, primaryPi, tone, rtl, now))
                .setCustomBigContentView(expanded(ctx, st, s, title, text, primary, primaryPi, endLabel, endPi, tone, rtl, now))
                .setStyle(new Notification.DecoratedCustomViewStyle());
            n = b.build();
        }
        post(ctx, ID_CARD, n);
    }

    /** @param chronoDp the chronometer's size in dp; 0 = the layout's own */
    private static void bindHero(RemoteViews r, State st, long now, int dp, int chronoDp) {
        if (chronoDp > 0) r.setTextViewTextSize(R.id.ws_hero_chrono, TypedValue.COMPLEX_UNIT_DIP, chronoDp);
        if (st.paused()) {
            r.setChronometer(R.id.ws_hero_chrono, SystemClock.elapsedRealtime(), null, false);
            r.setViewVisibility(R.id.ws_hero_chrono, View.GONE);
            r.setTextViewText(R.id.ws_hero_text, elapsed(st.activeMs(now)));
            r.setTextViewTextSize(R.id.ws_hero_text, TypedValue.COMPLEX_UNIT_DIP, dp);
            r.setViewVisibility(R.id.ws_hero_text, View.VISIBLE);
        } else {
            r.setChronometer(R.id.ws_hero_chrono, SystemClock.elapsedRealtime() - st.activeMs(now), null, true);
            r.setChronometerCountDown(R.id.ws_hero_chrono, false);
            r.setViewVisibility(R.id.ws_hero_chrono, View.VISIBLE);
            r.setViewVisibility(R.id.ws_hero_text, View.GONE);
        }
    }

    private static RemoteViews collapsed(Context ctx, State st, WorkoutCopy.Strings s, String title, String text, WorkoutCopy.Action primary, PendingIntent pi, String tone, boolean rtl, long now) {
        RemoteViews r = new RemoteViews(ctx.getPackageName(), R.layout.notif_workout_collapsed);
        r.setInt(R.id.ws_root, "setLayoutDirection", rtl ? View.LAYOUT_DIRECTION_RTL : View.LAYOUT_DIRECTION_LTR);
        r.setInt(R.id.ws_root, "setBackgroundResource", WorkoutNotifications.cardBackground(tone));
        bindHero(r, st, now, WorkoutCopy.collapsedHeroDp(elapsed(st.activeMs(now))), 0);
        r.setTextViewText(R.id.ws_title, title);
        r.setViewVisibility(R.id.ws_pill_box, View.VISIBLE);
        r.setInt(R.id.ws_pill_box, "setBackgroundResource", R.drawable.bg_pill_fill);
        r.setTextViewText(R.id.ws_pill, primary.label);
        r.setTextColor(R.id.ws_pill, WorkoutNotifications.cardColor(ctx, tone));
        r.setOnClickPendingIntent(R.id.ws_pill_box, pi);
        r.setContentDescription(R.id.ws_pill_box, primary.label);
        return r;
    }

    private static RemoteViews expanded(Context ctx, State st, WorkoutCopy.Strings s, String title, String text, WorkoutCopy.Action primary, PendingIntent pi, String endLabel, PendingIntent endPi, String tone, boolean rtl, long now) {
        RemoteViews r = new RemoteViews(ctx.getPackageName(), R.layout.notif_workout_expanded);
        r.setInt(R.id.ws_root, "setLayoutDirection", rtl ? View.LAYOUT_DIRECTION_RTL : View.LAYOUT_DIRECTION_LTR);
        r.setInt(R.id.ws_root, "setBackgroundResource", WorkoutNotifications.cardBackground(tone));
        float scale = WorkoutNotifications.textScale(ctx);
        int widthDp = ctx.getResources().getConfiguration().screenWidthDp;
        String shown = elapsed(st.activeMs(now));
        int heroDp = WorkoutCopy.expandedHeroDp(shown, WorkoutCopy.expandedHeroDp(shown), widthDp, title, 18f * scale);
        // the running chronometer shows the same digits ("23:05", "1:02:03")
        int chronoDp = WorkoutCopy.expandedHeroDp(shown, WorkoutNotifications.EXPANDED_TIME_DP, widthDp, title, 18f * scale);
        bindHero(r, st, now, heroDp, chronoDp);
        r.setTextViewTextSize(R.id.ws_title, TypedValue.COMPLEX_UNIT_DIP, 18f * scale);
        r.setTextViewTextSize(R.id.ws_line, TypedValue.COMPLEX_UNIT_DIP, 15f * scale);
        r.setTextViewText(R.id.ws_title, WorkoutCopy.viewTitle(title));
        r.setViewVisibility(R.id.ws_line_chrono, View.GONE);
        r.setTextViewText(R.id.ws_line, text);
        r.setTextViewText(R.id.ws_btn1_label, primary.label);
        r.setTextColor(R.id.ws_btn1_label, WorkoutNotifications.cardColor(ctx, tone));
        r.setOnClickPendingIntent(R.id.ws_btn1, pi);
        r.setContentDescription(R.id.ws_btn1, primary.label);
        r.setViewVisibility(R.id.ws_row2, View.VISIBLE);
        r.setViewVisibility(R.id.ws_btn2, View.VISIBLE);
        r.setTextViewText(R.id.ws_btn2_label, endLabel);
        r.setOnClickPendingIntent(R.id.ws_btn2, endPi);
        r.setContentDescription(R.id.ws_btn2, endLabel);
        r.setViewVisibility(R.id.ws_gap2, View.GONE);
        r.setViewVisibility(R.id.ws_btn3, View.GONE);
        return r;
    }

    private static void postCheck(Context ctx, State st) {
        if (!RestTimerNotifications.canPost(ctx)) return;
        long now = System.currentTimeMillis();
        WorkoutCopy.Strings s = strings(ctx, st.locale);
        ensureChannels(ctx, s);
        String label = WorkoutBidi.strip(st.label);
        Notification.Builder b = WorkoutNotifications.builder(ctx, CH_CHECK)
            .setSmallIcon(typeIcon(st.type, false))
            .setContentTitle(s.get("la_check_title"))
            .setContentText(s.get("la_check_text", label, duration(s, st.activeMs(now))))
            .setAutoCancel(true)
            .setLocalOnly(true)
            .setVisibility(Notification.VISIBILITY_PUBLIC)
            .setColor(ContextCompat.getColor(ctx, R.color.ws_go_bar))
            .setContentIntent(WorkoutNotifications.openRoute(ctx, REQ_CHECK_OPEN, ROUTE_LIVE))
            .addAction(new Notification.Action.Builder(null, s.get("la_pill_resume"), command(ctx, REQ_CHECK_CONTINUE, st.sid, C_CONTINUE)).build())
            .addAction(new Notification.Action.Builder(null, s.get("la_action_end"), WorkoutNotifications.openRoute(ctx, REQ_CHECK_END, ROUTE_LIVE_END)).build());
        if (Build.VERSION.SDK_INT >= 26) b.setTimeoutAfter(CHECK_TIMEOUT_MS);
        post(ctx, ID_CHECK, b.build());
    }

    private static PendingIntent command(Context ctx, int req, String sid, String c) {
        Intent i = new Intent(ctx, WorkoutSessionReceiver.class)
            .setAction(WorkoutSessionReceiver.ACTION_ACTIVITY)
            .setData(Uri.parse("spotter-activity://" + c + "/" + Uri.encode(sid)))
            .putExtra(WorkoutSessionReceiver.EXTRA_COMMAND, c)
            .putExtra(WorkoutSessionReceiver.EXTRA_SESSION, sid);
        return PendingIntent.getBroadcast(ctx, req, i, PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_UPDATE_CURRENT);
    }

    private static PendingIntent checkIntent(Context ctx, String sid, int flags) {
        Intent i = new Intent(ctx, WorkoutSessionReceiver.class)
            .setAction(WorkoutSessionReceiver.ACTION_ACTIVITY_CHECK)
            .putExtra(WorkoutSessionReceiver.EXTRA_SESSION, sid);
        return PendingIntent.getBroadcast(ctx, REQ_CHECK_ALARM, i, PendingIntent.FLAG_IMMUTABLE | flags);
    }

    /** Inexact (no permission needed): "Still going?" at checkAt, unless it was asked already. */
    private static void armCheck(Context ctx, State st) {
        if (!shouldAsk(st.sid, st.checkAt, prefs(ctx).getString(K_ASKED, null))) {
            cancelCheck(ctx);
            return;
        }
        AlarmManager am = (AlarmManager) ctx.getSystemService(Context.ALARM_SERVICE);
        if (am == null) return;
        try {
            am.setAndAllowWhileIdle(AlarmManager.RTC_WAKEUP, st.checkAt, checkIntent(ctx, st.sid, PendingIntent.FLAG_UPDATE_CURRENT));
        } catch (RuntimeException ignored) {
            // the per-app alarm limit: no question this time
        }
    }

    private static void cancelCheck(Context ctx) {
        PendingIntent pi = checkIntent(ctx, "", PendingIntent.FLAG_NO_CREATE);
        if (pi == null) return;
        AlarmManager am = (AlarmManager) ctx.getSystemService(Context.ALARM_SERVICE);
        if (am != null) am.cancel(pi);
        pi.cancel();
    }

    private static void post(Context ctx, int id, Notification n) {
        NotificationManager nm = (NotificationManager) ctx.getSystemService(Context.NOTIFICATION_SERVICE);
        if (nm == null) return;
        try {
            nm.notify(id, n);
        } catch (RuntimeException ignored) {
            // permission revoked meanwhile
        }
    }

    private static void cancel(Context ctx, int id) {
        NotificationManager nm = (NotificationManager) ctx.getSystemService(Context.NOTIFICATION_SERVICE);
        if (nm != null) nm.cancel(id);
    }

    /** Tests and the plugin: the queued presses as a list. */
    static List<String> queuedCommands(Context ctx) {
        List<String> out = new ArrayList<>();
        JSONArray q = WorkoutSessionJson.parseArray(prefs(ctx).getString(K_QUEUE, null));
        if (q == null) return out;
        for (int k = 0; k < q.length(); k++) {
            JSONObject o = q.optJSONObject(k);
            if (o != null) out.add(o.optString("c"));
        }
        return out;
    }
}
