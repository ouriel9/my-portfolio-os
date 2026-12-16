package app.forma.training;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.content.Context;
import android.content.Intent;
import android.content.res.Configuration;
import android.content.res.Resources;
import android.graphics.drawable.Icon;
import android.net.Uri;
import android.os.Build;
import android.os.SystemClock;
import android.service.notification.StatusBarNotification;
import android.util.Log;
import android.util.TypedValue;
import android.view.View;
import android.widget.RemoteViews;
import androidx.core.app.NotificationCompat;
import androidx.core.content.ContextCompat;
import androidx.core.graphics.drawable.IconCompat;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Builds the workout notifications (docs/V3-WORKOUT-UX.md §4, the owner directive):
 * <ul>
 *   <li>{@link #classic}: the v3 default on every Android version. A colour card with its own big
 *       buttons drawn inside the custom layouts (collapsed: the hero over the title and a 96 × 48 dp pill;
 *       expanded: a 56 dp hero, a 64 dp primary button across the full width and up to two 56 dp
 *       secondary buttons). No system action row (except the {@link #CLASSIC_COMPACT_ACTIONS}
 *       fallback).</li>
 *   <li>{@link #live}: Android 16+, opt-in until verified. NotificationCompat + ProgressStyle with a
 *       promotion request; system-sized actions (a Live Update cannot carry custom views).</li>
 *   <li>{@link #done} / {@link #saved}: the end of the workout (§4.6, §4.12).</li>
 *   <li>{@link #alert}: the rest-end alert {@link #ID_ALERT} (§4.10): a custom heads-up view of at most 88 dp
 *       with one big +30 s button.</li>
 * </ul>
 * All text comes from {@link WorkoutCopy} with the plan's language (res/values(-iw)/workout_session.xml).
 */
final class WorkoutNotifications {

    private WorkoutNotifications() {}

    private static final String TAG = "SpotterCard";

    static final int ID_ONGOING = 7401;
    /**
     * The service's placeholder for a start that raced the end of the workout: its own id, so its
     * removal (STOP_FOREGROUND_REMOVE) never takes the SAVED card on {@link #ID_ONGOING} with it.
     */
    static final int ID_PLACEHOLDER = 7406;
    /** Same id as the rest timer's "rest over" notification (RestTimerNotifications.ID_FINISHED). */
    static final int ID_ALERT = RestTimerNotifications.ID_FINISHED;

    /** DEFAULT importance, silent (§4.1): not filed as a silent notification, so the lock screen shows it. */
    static final String CH_SESSION = "forma_workout_session_v2";
    /** v2's LOW channel: deleted once no live card uses it (§4.1, LEGACY_CHANNELS). */
    static final String CH_SESSION_LEGACY = "forma_workout_session";
    static final String CH_REST_QUIET = "forma_workout_rest_quiet";

    static final String EXTRA_ROUTE = "app.forma.training.ROUTE";
    static final String ROUTE_FOCUS = "/focus";

    static final int REQ_OPEN = 7420;
    static final int REQ_DISMISSED = 7421;

    /** The alert's timeout (§4.10; was 5 min). */
    static final long ALERT_TIMEOUT_MS = 15_000L;
    /** SAVED stays this long. */
    static final long SAVED_TIMEOUT_MS = 12L * 60L * 60_000L;

    // ---- build-time switches (§4.2–4.10); flipped only when the named check passes ----------

    /** AC-N3: a promoted card seen end to end. Until then 'auto' means CLASSIC. */
    static final boolean AUTO_LIVE_VERIFIED = false;
    /** D6: LIVE costs no more on One UI than CLASSIC. */
    static final boolean AUTO_LIVE_SAMSUNG = false;
    /** s13 / D2: the pill needs an unlock on the keyguard: show the system's compact actions instead. */
    static final boolean CLASSIC_COMPACT_ACTIONS = false;
    /** D5 / AC-N9: the alert's cue is weakened (cooldown, auto-grouping): play it natively. */
    static final boolean NATIVE_REST_CUE = false;

    /** The rendering of a session (§4.2), stored per session id. */
    static final String STYLE_CLASSIC = "classic";
    static final String STYLE_LIVE = "live";

    /** The expanded title / text follow the font scale up to this factor, so the card stays ≤ 252 dp. */
    static final float MAX_TEXT_SCALE = 1.15f;
    /** Between the text line's chronometer and its words. */
    static final float LINE_CHRONO_GAP_DP = 5f;

    // =========================================================================================
    // Language and strings
    // =========================================================================================

    /**
     * The resource locale of a plan language: values-iw for 'he', values-fr for 'fr', values (English)
     * otherwise.
     */
    @SuppressWarnings("deprecation") // new Locale(...): "iw" is the code Android's resources use for Hebrew (values-iw)
    static Locale resourceLocale(String locale) {
        switch (WorkoutMirror.language(locale, WorkoutMirror.LANG_EN)) {
            case WorkoutMirror.LANG_HE:
                return new Locale("iw", "IL");
            case WorkoutMirror.LANG_FR:
                return Locale.FRENCH;
            default:
                return Locale.ENGLISH;
        }
    }

    /** A context whose resources (and layout direction: right to left for Hebrew only) follow the plan's language. */
    static Context localized(Context ctx, String locale) {
        Locale l = resourceLocale(locale);
        Configuration c = new Configuration(ctx.getResources().getConfiguration());
        c.setLocale(l);
        c.setLayoutDirection(l);
        try {
            return ctx.createConfigurationContext(c);
        } catch (RuntimeException e) {
            return ctx;
        }
    }

    /** {@link WorkoutCopy.Strings} over the app's resources in the given language. */
    static final class AndroidStrings implements WorkoutCopy.Strings {
        private final Resources res;
        private final String pkg;
        private final Map<String, Integer> ids = new HashMap<>();

        AndroidStrings(Context ctx, String locale) {
            Context lc = localized(ctx, locale);
            this.res = lc.getResources();
            this.pkg = ctx.getPackageName();
        }

        private int id(String key, String type) {
            Integer cached = ids.get(type + "/" + key);
            if (cached != null) return cached;
            @SuppressWarnings("DiscouragedApi") // keys are §4.20's names; WorkoutCopy is plain Java and JUnit-tested
            int id = res.getIdentifier(key, type, pkg);
            ids.put(type + "/" + key, id);
            return id;
        }

        @Override
        public String get(String key, Object... args) {
            int id = id(key, "string");
            if (id == 0) return key;
            try {
                return args.length == 0 ? res.getString(id) : res.getString(id, args);
            } catch (RuntimeException e) {
                return key;
            }
        }

        @Override
        public String plural(String key, int quantity, Object... args) {
            int id = id(key, "plurals");
            if (id == 0) return key;
            try {
                return res.getQuantityString(id, quantity, args);
            } catch (RuntimeException e) {
                return key;
            }
        }
    }

    static WorkoutCopy copy(Context ctx, String locale) {
        return new WorkoutCopy(new AndroidStrings(ctx, locale), locale);
    }

    // =========================================================================================
    // Channels
    // =========================================================================================

    private static volatile boolean legacyChecked;

    /** The next session start tries the legacy deletion again (it was refused or skipped). */
    static void retryLegacyDeletion() {
        legacyChecked = false;
    }

    static void ensureChannels(Context ctx, WorkoutCopy.Strings s) {
        if (Build.VERSION.SDK_INT < 26) return;
        NotificationManager nm = ctx.getSystemService(NotificationManager.class);
        if (nm == null) return;
        NotificationChannel session = new NotificationChannel(CH_SESSION, s.get("ws_ch_session"), NotificationManager.IMPORTANCE_DEFAULT);
        session.setDescription(s.get("ws_ch_session_desc"));
        session.setShowBadge(false);
        session.setSound(null, null);
        session.enableVibration(false);
        session.enableLights(false);
        session.setLockscreenVisibility(Notification.VISIBILITY_PUBLIC);
        NotificationChannel quiet = new NotificationChannel(CH_REST_QUIET, s.get("ws_channel_quiet"), NotificationManager.IMPORTANCE_DEFAULT);
        quiet.setDescription(s.get("ws_channel_quiet_desc"));
        quiet.setShowBadge(false);
        quiet.setSound(null, null);
        quiet.enableVibration(false);
        quiet.setLockscreenVisibility(Notification.VISIBILITY_PUBLIC);
        // Re-creating an existing channel only updates its name / description (language switch).
        nm.createNotificationChannel(session);
        nm.createNotificationChannel(quiet);
        deleteLegacy(nm, CH_SESSION_LEGACY);
    }

    /**
     * Deletes a legacy channel (§4.1) once, guarded: AOSP refuses to delete a channel that a running
     * foreground-service notification uses, so it is skipped while any posted notification is on
     * it, and a refusal is retried at the next session start.
     */
    static void deleteLegacy(NotificationManager nm, String channel) {
        if (Build.VERSION.SDK_INT < 26 || legacyChecked) return;
        try {
            if (nm.getNotificationChannel(channel) == null) {
                legacyChecked = true;
                return;
            }
            for (StatusBarNotification sbn : nm.getActiveNotifications()) {
                if (channel.equals(sbn.getNotification().getChannelId())) return; // in use: next session start
            }
            nm.deleteNotificationChannel(channel);
            legacyChecked = true;
        } catch (RuntimeException e) {
            Log.w(TAG, "legacy channel " + channel + " kept for now: " + e);
        }
    }

    // =========================================================================================
    // The rendering choice (§4.2)
    // =========================================================================================

    static boolean isSamsung() {
        return "samsung".equalsIgnoreCase(Build.MANUFACTURER);
    }

    /** canPostPromotedNotifications(), guarded (36.0 builds may lack it). */
    static boolean canPostPromoted(Context ctx) {
        if (Build.VERSION.SDK_INT < 36) return false;
        try {
            NotificationManager nm = ctx.getSystemService(NotificationManager.class);
            return nm != null && nm.canPostPromotedNotifications();
        } catch (RuntimeException | LinkageError e) {
            return false;
        }
    }

    static boolean promotable(Notification n) {
        if (Build.VERSION.SDK_INT < 36 || n == null) return false;
        try {
            return n.hasPromotableCharacteristics();
        } catch (RuntimeException | LinkageError e) {
            return false;
        }
    }

    /** The posted notification {@code id} carries FLAG_PROMOTED_ONGOING (null: not posted / unknown). */
    static Boolean promoted(Context ctx, int id) {
        if (Build.VERSION.SDK_INT < 36) return false;
        try {
            NotificationManager nm = ctx.getSystemService(NotificationManager.class);
            if (nm == null) return null;
            for (StatusBarNotification sbn : nm.getActiveNotifications()) {
                if (sbn.getId() == id) return (sbn.getNotification().flags & Notification.FLAG_PROMOTED_ONGOING) != 0;
            }
            return null;
        } catch (RuntimeException | LinkageError e) {
            return null;
        }
    }

    /**
     * The pre-checks of §4.2 before LIVE is even built: Android 16, the style, the two constants,
     * and canPostPromotedNotifications (unless debugForceLive).
     */
    static boolean liveEligible(Context ctx, String style, boolean forceLive) {
        if (Build.VERSION.SDK_INT < 36) return false;
        if ("card".equals(style)) return false;
        if (!"live".equals(style)) {
            if (!AUTO_LIVE_VERIFIED) return false;
            if (isSamsung() && !AUTO_LIVE_SAMSUNG) return false;
        }
        return canPostPromoted(ctx) || forceLive;
    }

    // =========================================================================================
    // Colours and icons
    // =========================================================================================

    /** WCAG contrast ratio of two opaque ARGB colours (pure; the card's ink on its colours). */
    static double contrast(int a, int b) {
        double la = luminance(a);
        double lb = luminance(b);
        return (Math.max(la, lb) + 0.05) / (Math.min(la, lb) + 0.05);
    }

    private static double luminance(int argb) {
        return 0.2126 * channel((argb >> 16) & 0xFF) + 0.7152 * channel((argb >> 8) & 0xFF) + 0.0722 * channel(argb & 0xFF);
    }

    private static double channel(int c) {
        double v = c / 255.0;
        return v <= 0.03928 ? v / 12.92 : Math.pow((v + 0.055) / 1.055, 2.4);
    }

    static int cardBackground(String tone) {
        switch (tone) {
            case WorkoutCopy.TONE_GO:
            case WorkoutCopy.TONE_DONE:
                return R.drawable.bg_card_go;
            case WorkoutCopy.TONE_HOLD:
            case WorkoutCopy.TONE_PAUSE:
                return R.drawable.bg_card_hold;
            default:
                return R.drawable.bg_card_rest;
        }
    }

    static int cardColor(Context ctx, String tone) {
        switch (tone) {
            case WorkoutCopy.TONE_GO:
            case WorkoutCopy.TONE_DONE:
                return ContextCompat.getColor(ctx, R.color.ws_card_go);
            case WorkoutCopy.TONE_HOLD:
            case WorkoutCopy.TONE_PAUSE:
                return ContextCompat.getColor(ctx, R.color.ws_card_hold);
            default:
                return ContextCompat.getColor(ctx, R.color.ws_card_rest);
        }
    }

    /** LIVE: the bar's and the chip's colour (§4.3). */
    static int liveColor(Context ctx, String tone) {
        switch (tone) {
            case WorkoutCopy.TONE_GO:
                return ContextCompat.getColor(ctx, R.color.ws_go_bar);
            case WorkoutCopy.TONE_HOLD:
            case WorkoutCopy.TONE_PAUSE:
                return ContextCompat.getColor(ctx, R.color.ws_hold_bar);
            default:
                return ContextCompat.getColor(ctx, R.color.ws_accent);
        }
    }

    static int smallIcon(String tone) {
        switch (tone) {
            case WorkoutCopy.TONE_REST:
                return R.drawable.ic_stat_rest;
            case WorkoutCopy.TONE_GO:
                return R.drawable.ic_stat_go;
            case WorkoutCopy.TONE_HOLD:
                return R.drawable.ic_stat_hold;
            case WorkoutCopy.TONE_PAUSE:
                return R.drawable.ic_stat_pause;
            default:
                return R.drawable.ic_stat_done;
        }
    }

    static int trackerIcon(String tone) {
        switch (tone) {
            case WorkoutCopy.TONE_GO:
                return R.drawable.ic_track_go;
            case WorkoutCopy.TONE_HOLD:
            case WorkoutCopy.TONE_PAUSE:
                return R.drawable.ic_track_hold;
            default:
                return R.drawable.ic_track_rest;
        }
    }

    static int actionIcon(String kind) {
        switch (kind) {
            case WorkoutCopy.K_MORE:
                return R.drawable.ic_action_more30;
            case WorkoutCopy.K_REPS:
                return R.drawable.ic_action_reps;
            case WorkoutCopy.K_W_DOWN:
                return R.drawable.ic_action_weight_down;
            case WorkoutCopy.K_W_UP:
                return R.drawable.ic_action_weight_up;
            case WorkoutCopy.K_UNDO_LAST:
                return R.drawable.ic_action_undo;
            case WorkoutCopy.K_PAUSE:
                return R.drawable.ic_action_pause;
            case WorkoutCopy.K_START:
            case WorkoutCopy.K_RESUME:
                return R.drawable.ic_action_resume;
            case WorkoutCopy.K_SKIP:
                return R.drawable.ic_action_skip;
            default:
                return R.drawable.ic_action_log;
        }
    }

    // =========================================================================================
    // CLASSIC (every Android version; the v3 default)
    // =========================================================================================

    /**
     * The colour card. {@code fgs}: posted as the foreground service's notification, then also
     * colourised (the system header and background take the state colour).
     */
    @SuppressWarnings("deprecation") // setPriority: API 24-25 have no channels
    static Notification classic(Context ctx, WorkoutLiveView v, boolean fgs, boolean noRecording) {
        WorkoutCopy copy = copy(ctx, v.plan.locale);
        copy.heartRate = liveBpm(ctx, v);
        WorkoutCopy.Strings s = new AndroidStrings(ctx, v.plan.locale);
        ensureChannels(ctx, s);
        WorkoutCopy.Card card = copy.card(v, false, noRecording);
        String sid = v.plan.sessionId;
        int color = cardColor(ctx, card.tone);
        Notification.Builder b = builder(ctx, CH_SESSION)
            .setSmallIcon(smallIcon(card.tone))
            .setContentTitle(card.title)
            .setContentText(card.text)
            .setSubText(card.sub)
            .setShowWhen(false) // the hero is the clock: no tiny duplicate in the header
            .setColor(color)
            .setOngoing(true)
            .setOnlyAlertOnce(true)
            .setLocalOnly(true)
            .setAutoCancel(false)
            .setVisibility(Notification.VISIBILITY_PUBLIC)
            .setContentIntent(openFocus(ctx, REQ_OPEN))
            .setDeleteIntent(dismissed(ctx, v.phaseKey(), REQ_DISMISSED));
        if (Build.VERSION.SDK_INT >= 26) b.setColorized(fgs);
        b.setCategory(Build.VERSION.SDK_INT >= 30 ? Notification.CATEGORY_WORKOUT : Notification.CATEGORY_PROGRESS);
        if (Build.VERSION.SDK_INT >= 31) b.setForegroundServiceBehavior(Notification.FOREGROUND_SERVICE_IMMEDIATE);
        if (Build.VERSION.SDK_INT < 26) b.setPriority(Notification.PRIORITY_DEFAULT);

        RemoteViews collapsed = collapsedView(ctx, card, copy.rtl(), v.now, sid);
        RemoteViews expanded = expandedView(ctx, card, copy.rtl(), v.now, sid);
        b.setCustomContentView(collapsed).setCustomBigContentView(expanded);
        if (CLASSIC_COMPACT_ACTIONS) {
            // Fallback (§4.4): the system's compact actions, no media session (never competes for the media slot).
            for (WorkoutCopy.Action a : card.actions) b.addAction(systemAction(ctx, a, sid));
            Notification.DecoratedMediaCustomViewStyle st = new Notification.DecoratedMediaCustomViewStyle();
            st.setShowActionsInCompactView(card.actions.size() > 1 ? new int[] { 0, 1 } : new int[] { 0 });
            b.setStyle(st);
        } else {
            b.setStyle(new Notification.DecoratedCustomViewStyle());
        }
        return b.build();
    }

    /**
     * The 48 dp row (§4.4, s21): the hero over one title line at the start, the pill at the end.
     * No text line: beside a 96 dp pill a second column left the title 30 dp at 360 dp. Text in dp.
     */
    static RemoteViews collapsedView(Context ctx, WorkoutCopy.Card card, boolean rtl, long now, String sid) {
        RemoteViews r = new RemoteViews(ctx.getPackageName(), R.layout.notif_workout_collapsed);
        r.setInt(R.id.ws_root, "setLayoutDirection", rtl ? View.LAYOUT_DIRECTION_RTL : View.LAYOUT_DIRECTION_LTR);
        r.setInt(R.id.ws_root, "setBackgroundResource", cardBackground(card.tone));
        bindHero(r, card, now, WorkoutCopy.collapsedHeroDp(card.heroText), 0);
        r.setTextViewText(R.id.ws_title, card.cTitle);
        bindPill(ctx, r, card, sid);
        return r;
    }

    /** The expanded card (owner directive): hero + title / text, primary button, up to two secondary ones. */
    static RemoteViews expandedView(Context ctx, WorkoutCopy.Card card, boolean rtl, long now, String sid) {
        RemoteViews r = new RemoteViews(ctx.getPackageName(), R.layout.notif_workout_expanded);
        r.setInt(R.id.ws_root, "setLayoutDirection", rtl ? View.LAYOUT_DIRECTION_RTL : View.LAYOUT_DIRECTION_LTR);
        r.setInt(R.id.ws_root, "setBackgroundResource", cardBackground(card.tone));
        float scale = textScale(ctx);
        int widthDp = ctx.getResources().getConfiguration().screenWidthDp;
        boolean timeHero = card.heroTicks();
        String shown = timeHero ? heroSample(card) : card.heroChronoAt != null && card.chip != null ? card.chip : card.heroText;
        int base = timeHero ? EXPANDED_TIME_DP : WorkoutCopy.expandedHeroDp(card.heroText);
        int heroDp = WorkoutCopy.expandedHeroDp(shown, base, widthDp, card.title, 18f * scale);
        bindHero(r, card, now, heroDp, timeHero ? heroDp : 0);
        bindTotal(r, timeHero ? card.heroTotal : "");
        r.setTextViewTextSize(R.id.ws_title, TypedValue.COMPLEX_UNIT_DIP, 18f * scale);
        r.setTextViewTextSize(R.id.ws_line, TypedValue.COMPLEX_UNIT_DIP, 15f * scale);
        r.setTextViewTextSize(R.id.ws_line_chrono, TypedValue.COMPLEX_UNIT_DIP, 15f * scale);
        r.setTextViewText(R.id.ws_title, WorkoutCopy.viewTitle(card.title));
        String line = WorkoutCopy.viewText(card.textChronoFrom != null ? card.textAfter : card.text, card.trailingName);
        bindLine(ctx, r, card.textChronoFrom, line, now, rtl);
        bindButtons(ctx, r, card.actions, card.tone, sid);
        return r;
    }

    /** The expanded countdown's size in notif_workout_expanded.xml (owner directive 1). */
    static final int EXPANDED_TIME_DP = 56;
    /** What a chronometer shows under an hour ("MM:SS"): the width rule's sample. */
    static final String CHRONO_SAMPLE = "00:00";
    /** The overtime's sample ("+00:26", {@link WorkoutCopy#OVER_FORMAT}). */
    static final String OVER_SAMPLE = "+00:00";

    /** The width rule's sample for a ticking hero: the overtime has its "+". */
    static String heroSample(WorkoutCopy.Card card) {
        return card.heroFormat != null ? OVER_SAMPLE : CHRONO_SAMPLE;
    }

    /** The rest's length under the count (CLASSIC expanded only; the collapsed row has no room). */
    static void bindTotal(RemoteViews r, String total) {
        boolean show = total != null && !total.isEmpty();
        r.setTextViewText(R.id.ws_hero_total, show ? total : "");
        r.setViewVisibility(R.id.ws_hero_total, show ? View.VISIBLE : View.GONE);
    }

    /** The text scale of the expanded views: the font scale, capped so the card stays within 252 dp. */
    static float textScale(Context ctx) {
        return Math.min(MAX_TEXT_SCALE, Math.max(0.85f, ctx.getResources().getConfiguration().fontScale));
    }

    /** @param chronoDp the chronometer's size in dp; 0 = the layout's own */
    private static void bindHero(RemoteViews r, WorkoutCopy.Card card, long now, int textDp, int chronoDp) {
        if (chronoDp > 0) r.setTextViewTextSize(R.id.ws_hero_chrono, TypedValue.COMPLEX_UNIT_DIP, chronoDp);
        r.setViewVisibility(R.id.ws_hero_icon, card.heroCheck ? View.VISIBLE : View.GONE);
        if (card.heroCheck) {
            r.setChronometer(R.id.ws_hero_chrono, SystemClock.elapsedRealtime(), null, false);
            r.setViewVisibility(R.id.ws_hero_chrono, View.GONE);
            r.setViewVisibility(R.id.ws_hero_text, View.GONE);
            r.setViewVisibility(R.id.ws_hero_box, View.VISIBLE);
            return;
        }
        if (card.heroTicks()) {
            long base = SystemClock.elapsedRealtime() + (card.heroChronoAt - now);
            // The overtime draws "+00:26" (§16, D63); every other time the system's own digits.
            r.setChronometer(R.id.ws_hero_chrono, base, card.heroFormat, true);
            r.setChronometerCountDown(R.id.ws_hero_chrono, card.heroCountDown);
            r.setViewVisibility(R.id.ws_hero_chrono, View.VISIBLE);
            r.setViewVisibility(R.id.ws_hero_text, View.GONE);
        } else {
            String hero = card.heroChronoAt != null && card.chip != null ? card.chip : card.heroText;
            r.setChronometer(R.id.ws_hero_chrono, SystemClock.elapsedRealtime(), null, false);
            r.setViewVisibility(R.id.ws_hero_chrono, View.GONE);
            r.setTextViewText(R.id.ws_hero_text, hero);
            r.setTextViewTextSize(R.id.ws_hero_text, TypedValue.COMPLEX_UNIT_DIP, card.heroChronoAt != null ? textDpForTime(textDp) : textDp);
            r.setViewVisibility(R.id.ws_hero_text, hero.isEmpty() ? View.GONE : View.VISIBLE);
            r.setViewVisibility(R.id.ws_hero_box, hero.isEmpty() ? View.GONE : View.VISIBLE);
        }
    }

    /** A frozen time ("0:23", paused) keeps the chronometer's size. */
    private static int textDpForTime(int dp) {
        return dp;
    }

    /**
     * The text line: an optional count-up chronometer (from {@code chronoFrom}) then the text. The
     * gap is the chronometer's padding on the side that faces the text: the chronometer is laid out
     * LTR (B7), so a margin "end" in the layout fell on its outer side in Hebrew and glued the time
     * to the words ("00:22מאז", run 48377454917).
     */
    static void bindLine(Context ctx, RemoteViews r, Long chronoFrom, String text, long now, boolean rtl) {
        if (chronoFrom != null) {
            long base = SystemClock.elapsedRealtime() + (chronoFrom - now);
            r.setChronometer(R.id.ws_line_chrono, base, null, true);
            r.setChronometerCountDown(R.id.ws_line_chrono, false);
            int gap = Math.round(LINE_CHRONO_GAP_DP * ctx.getResources().getDisplayMetrics().density);
            r.setViewPadding(R.id.ws_line_chrono, rtl ? gap : 0, 0, rtl ? 0 : gap, 0);
            r.setViewVisibility(R.id.ws_line_chrono, View.VISIBLE);
        } else {
            r.setChronometer(R.id.ws_line_chrono, SystemClock.elapsedRealtime(), null, false);
            r.setViewVisibility(R.id.ws_line_chrono, View.GONE);
        }
        r.setTextViewText(R.id.ws_line, text);
        r.setViewVisibility(R.id.ws_line, text == null || text.isEmpty() ? View.INVISIBLE : View.VISIBLE);
    }

    private static void bindPill(Context ctx, RemoteViews r, WorkoutCopy.Card card, String sid) {
        WorkoutCopy.Action a = card.pill;
        if (a == null) {
            r.setViewVisibility(R.id.ws_pill_box, View.GONE);
            return;
        }
        // 3.0.1: the pill is always filled (start, done, the hold's start and end, save); the outline undo is gone (§4.7)
        r.setViewVisibility(R.id.ws_pill_box, View.VISIBLE);
        r.setInt(R.id.ws_pill_box, "setBackgroundResource", R.drawable.bg_pill_fill);
        r.setTextViewText(R.id.ws_pill, a.label);
        r.setTextColor(R.id.ws_pill, cardColor(ctx, card.tone));
        r.setOnClickPendingIntent(R.id.ws_pill_box, command(ctx, a, sid));
        r.setContentDescription(R.id.ws_pill_box, a.spoken());
    }

    /** The big buttons: actions[0] is the primary (full width, 64 dp); the rest share the 56 dp row. */
    static void bindButtons(Context ctx, RemoteViews r, List<WorkoutCopy.Action> actions, String tone, String sid) {
        int[] boxes = { R.id.ws_btn1, R.id.ws_btn2, R.id.ws_btn3 };
        int[] labels = { R.id.ws_btn1_label, R.id.ws_btn2_label, R.id.ws_btn3_label };
        int n = Math.min(actions.size(), boxes.length);
        for (int k = 0; k < boxes.length; k++) {
            if (k >= n) {
                r.setViewVisibility(boxes[k], View.GONE);
                continue;
            }
            WorkoutCopy.Action a = actions.get(k);
            r.setViewVisibility(boxes[k], View.VISIBLE);
            r.setTextViewText(labels[k], a.label);
            r.setOnClickPendingIntent(boxes[k], command(ctx, a, sid));
            r.setContentDescription(boxes[k], a.spoken());
            if (k == 0) {
                r.setInt(boxes[k], "setBackgroundResource", R.drawable.bg_btn_primary);
                r.setTextColor(labels[k], cardColor(ctx, tone));
            }
        }
        r.setViewVisibility(R.id.ws_row2, n >= 2 ? View.VISIBLE : View.GONE);
        // One secondary button spans the row; two share it.
        r.setViewVisibility(R.id.ws_gap2, n >= 3 ? View.VISIBLE : View.GONE);
    }

    // =========================================================================================
    // LIVE (Android 16+, promoted; opt-in until verified)
    // =========================================================================================

    /** Garmin 2b: the watch's bpm when its sample is at most 15 s old (V3-WORKOUT-UX §4.11: CLASSIC shows it at post time only). */
    private static Integer liveBpm(Context ctx, WorkoutLiveView v) {
        if (v.plan == null || !v.plan.garmin || !v.plan.watchHeartRate) return null;
        try {
            return WatchMetrics.get(ctx).liveBpm(v.plan.sessionId, System.currentTimeMillis());
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** NotificationCompat + ProgressStyle (§4.3). {@code requestPromotion}: false after a dismissal (§4.13). */
    static Notification live(Context ctx, WorkoutLiveView v, boolean requestPromotion, boolean noRecording) {
        WorkoutCopy copy = copy(ctx, v.plan.locale);
        copy.heartRate = liveBpm(ctx, v);
        ensureChannels(ctx, new AndroidStrings(ctx, v.plan.locale));
        WorkoutCopy.Card card = copy.card(v, true, noRecording);
        String sid = v.plan.sessionId;
        NotificationCompat.Builder b = new NotificationCompat.Builder(ctx, CH_SESSION)
            .setSmallIcon(smallIcon(card.tone))
            .setContentTitle(card.title)
            .setContentText(card.text)
            .setSubText(card.sub)
            .setOngoing(true)
            .setOnlyAlertOnce(true)
            .setLocalOnly(true)
            .setVisibility(NotificationCompat.VISIBILITY_PUBLIC)
            .setCategory(Notification.CATEGORY_WORKOUT)
            .setColor(liveColor(ctx, card.tone))
            .setColorized(false)
            .setContentIntent(openFocus(ctx, REQ_OPEN))
            .setDeleteIntent(dismissed(ctx, v.phaseKey(), REQ_DISMISSED))
            .setRequestPromotedOngoing(requestPromotion);
        if (card.whenAt != null) {
            b.setWhen(card.whenAt).setShowWhen(true).setUsesChronometer(true).setChronometerCountDown(card.whenCountDown);
        } else {
            b.setShowWhen(false);
        }
        if (card.chip != null) b.setShortCriticalText(card.chip);
        NotificationCompat.ProgressStyle ps = new NotificationCompat.ProgressStyle();
        int max = Math.max(1, card.progressMax);
        ps.addProgressSegment(new NotificationCompat.ProgressStyle.Segment(max).setColor(liveColor(ctx, card.tone)));
        ps.setProgress(card.progressMax <= 0 ? max : Math.max(0, Math.min(max, card.progress)));
        ps.setProgressTrackerIcon(IconCompat.createWithResource(ctx, trackerIcon(card.tone)));
        b.setStyle(ps);
        for (WorkoutCopy.Action a : card.actions) {
            b.addAction(new NotificationCompat.Action.Builder(IconCompat.createWithResource(ctx, actionIcon(a.kind)), a.label, command(ctx, a, sid)).build());
        }
        return b.build();
    }

    // =========================================================================================
    // DONE and SAVED (§4.6, §4.12)
    // =========================================================================================

    /**
     * The DONE card: the foreground-service card until the save; no timeout; dismissal = the native
     * save. CLASSIC's big-button views (owner directive 1): the check, the summary, [שמירה] full
     * width and "undo last set" beside it while a native undo exists; the pill is [שמירה].
     */
    @SuppressWarnings("deprecation") // setPriority: API 24-25 have no channels
    static Notification done(Context ctx, WorkoutLiveView v, boolean fgs) {
        WorkoutCopy copy = copy(ctx, v.plan.locale);
        ensureChannels(ctx, new AndroidStrings(ctx, v.plan.locale));
        WorkoutCopy.Card card = copy.doneCard(v);
        String sid = v.plan.sessionId;
        Notification.Builder b = builder(ctx, CH_SESSION)
            .setSmallIcon(R.drawable.ic_stat_done)
            .setContentTitle(card.title)
            .setContentText(card.text)
            .setColor(cardColor(ctx, card.tone))
            .setOngoing(true)
            .setOnlyAlertOnce(true)
            .setLocalOnly(true)
            .setShowWhen(false)
            .setVisibility(Notification.VISIBILITY_PUBLIC)
            .setContentIntent(openFocus(ctx, REQ_OPEN))
            .setDeleteIntent(command(ctx, new WorkoutCopy.Action(WorkoutCopy.K_SAVE, "", WorkoutCopy.REQ_DONE_DISMISSED, WorkoutCopy.C_SAVE, "dismissed", null, null, null, false), v.plan.sessionId));
        if (Build.VERSION.SDK_INT >= 26) b.setColorized(fgs);
        b.setCategory(Build.VERSION.SDK_INT >= 30 ? Notification.CATEGORY_WORKOUT : Notification.CATEGORY_PROGRESS);
        if (Build.VERSION.SDK_INT >= 31) b.setForegroundServiceBehavior(Notification.FOREGROUND_SERVICE_IMMEDIATE);
        if (Build.VERSION.SDK_INT < 26) b.setPriority(Notification.PRIORITY_DEFAULT);
        b.setCustomContentView(collapsedView(ctx, card, copy.rtl(), v.now, sid))
            .setCustomBigContentView(expandedView(ctx, card, copy.rtl(), v.now, sid))
            .setStyle(new Notification.DecoratedCustomViewStyle());
        return b.build();
    }

    /** After a native save: not ongoing, auto-cancelling, 12 h. */
    static Notification saved(Context ctx, WorkoutMirror.Plan plan, WorkoutMirror.Snapshot snap) {
        WorkoutCopy copy = copy(ctx, plan.locale);
        ensureChannels(ctx, new AndroidStrings(ctx, plan.locale));
        Notification.Builder b = builder(ctx, CH_SESSION)
            .setSmallIcon(R.drawable.ic_stat_done)
            .setContentTitle(copy.savedTitle(snap))
            .setContentText(copy.savedText())
            .setColor(ContextCompat.getColor(ctx, R.color.ws_go_bar))
            .setOngoing(false)
            .setAutoCancel(true)
            .setOnlyAlertOnce(true)
            .setLocalOnly(true)
            .setVisibility(Notification.VISIBILITY_PUBLIC)
            .setContentIntent(openFocus(ctx, REQ_OPEN));
        if (Build.VERSION.SDK_INT >= 26) b.setTimeoutAfter(SAVED_TIMEOUT_MS);
        return b.build();
    }

    /** What the service shows for the moment a start races the end of the workout (removed at once). */
    static Notification placeholder(Context ctx) {
        ensureChannels(ctx, new AndroidStrings(ctx, "en"));
        return builder(ctx, CH_SESSION)
            .setSmallIcon(R.drawable.ic_stat_done)
            .setContentTitle("Spotter")
            .setOnlyAlertOnce(true)
            .setLocalOnly(true)
            .build();
    }

    // =========================================================================================
    // The rest-end alert (ID_ALERT, §4.10)
    // =========================================================================================

    /**
     * The GO alert: heads-up on HIGH (LOUD) or silent on {@link #CH_REST_QUIET} (QUIET); 15 s; the
     * body tap only dismisses it. The phone shows one big +30 s button in the custom heads-up view;
     * the same action is a wearable action, so the watch mirror still offers it (B6: plain text).
     */
    @SuppressWarnings("deprecation") // setPriority / WearableExtender: API 24-25 and the watch mirror
    static Notification alert(Context ctx, WorkoutLiveView v, String channel, boolean loud) {
        WorkoutCopy copy = copy(ctx, v.plan.locale);
        ensureChannels(ctx, new AndroidStrings(ctx, v.plan.locale));
        String title = copy.alertTitle(v);
        String text = copy.alertText(v);
        String sid = v.plan.sessionId;
        String setId = v.step != null ? v.step.setId : "";
        WorkoutCopy.Action more = new WorkoutCopy.Action(WorkoutCopy.K_MORE, copy.alertAction(), WorkoutCopy.REQ_ALERT_PLUS, WorkoutMirror.C_ADJUST_REST, setId, (double) WorkoutCopy.MORE_SEC, null, null, false);
        PendingIntent morePi = command(ctx, more, sid);
        RemoteViews heads = alertView(ctx, title, text, more.label, more.spoken(), morePi, copy.rtl(), cardColor(ctx, WorkoutCopy.TONE_GO), R.drawable.bg_card_go);
        Notification.Builder b = builder(ctx, channel)
            .setSmallIcon(R.drawable.ic_stat_go)
            .setColor(ContextCompat.getColor(ctx, R.color.ws_go))
            .setContentTitle(title)
            .setContentText(text)
            .setCategory(Notification.CATEGORY_ALARM)
            .setVisibility(Notification.VISIBILITY_PUBLIC)
            .setAutoCancel(true)
            .setWhen(v.snap.restEndsAt != null ? v.snap.restEndsAt : v.now)
            .setShowWhen(true)
            .setContentIntent(alertDismiss(ctx))
            .setStyle(new Notification.DecoratedCustomViewStyle())
            .setCustomHeadsUpContentView(heads)
            .setCustomBigContentView(alertView(ctx, title, text, more.label, more.spoken(), morePi, copy.rtl(), cardColor(ctx, WorkoutCopy.TONE_GO), R.drawable.bg_card_go))
            .extend(new Notification.WearableExtender().addAction(new Notification.Action.Builder(Icon.createWithResource(ctx, R.drawable.ic_action_more30), more.label, morePi).build()));
        if (Build.VERSION.SDK_INT >= 26) b.setTimeoutAfter(ALERT_TIMEOUT_MS);
        if (Build.VERSION.SDK_INT < 26) {
            b.setPriority(Notification.PRIORITY_HIGH);
            if (loud) RestTimerNotifications.applyLegacyAlert(ctx, b);
        }
        return b.build();
    }

    /** The ≤ 88 dp heads-up view: title / text beside one big button. Shared with the rest timer's OVER alert. */
    static RemoteViews alertView(Context ctx, String title, String text, String button, String spoken, PendingIntent pi, boolean rtl, int labelColor, int background) {
        RemoteViews r = new RemoteViews(ctx.getPackageName(), R.layout.notif_alert);
        r.setInt(R.id.ws_root, "setLayoutDirection", rtl ? View.LAYOUT_DIRECTION_RTL : View.LAYOUT_DIRECTION_LTR);
        r.setInt(R.id.ws_root, "setBackgroundResource", background);
        r.setTextViewText(R.id.ws_title, title);
        r.setTextViewText(R.id.ws_line, text);
        r.setViewVisibility(R.id.ws_line, text == null || text.isEmpty() ? View.GONE : View.VISIBLE);
        r.setTextViewText(R.id.ws_btn1_label, button);
        r.setTextColor(R.id.ws_btn1_label, labelColor);
        r.setOnClickPendingIntent(R.id.ws_btn1, pi);
        r.setContentDescription(R.id.ws_btn1, spoken);
        return r;
    }

    // =========================================================================================
    // Intents
    // =========================================================================================

    @SuppressWarnings("deprecation")
    static Notification.Builder builder(Context ctx, String channel) {
        return Build.VERSION.SDK_INT >= 26 ? new Notification.Builder(ctx, channel) : new Notification.Builder(ctx);
    }

    /** Opens Spotter in focus mode (MainActivity is singleTask: a running app gets onNewIntent). */
    static PendingIntent openFocus(Context ctx, int requestCode) {
        return openRoute(ctx, requestCode, ROUTE_FOCUS);
    }

    static PendingIntent openRoute(Context ctx, int requestCode, String route) {
        Intent i = new Intent(ctx, MainActivity.class)
            .setAction(Intent.ACTION_MAIN)
            .addCategory(Intent.CATEGORY_LAUNCHER)
            .putExtra(EXTRA_ROUTE, route)
            .addFlags(Intent.FLAG_ACTIVITY_NEW_TASK | Intent.FLAG_ACTIVITY_SINGLE_TOP);
        return PendingIntent.getActivity(ctx, requestCode, i, PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_UPDATE_CURRENT);
    }

    static PendingIntent dismissed(Context ctx, String phaseKey, int requestCode) {
        Intent i = new Intent(ctx, WorkoutSessionReceiver.class)
            .setAction(WorkoutSessionReceiver.ACTION_DISMISSED)
            .putExtra(WorkoutSessionReceiver.EXTRA_KEY, phaseKey);
        return PendingIntent.getBroadcast(ctx, requestCode, i, PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_UPDATE_CURRENT);
    }

    static PendingIntent alertDismiss(Context ctx) {
        Intent i = new Intent(ctx, WorkoutSessionReceiver.class).setAction(WorkoutSessionReceiver.ACTION_ALERT_DISMISS);
        return PendingIntent.getBroadcast(ctx, WorkoutCopy.REQ_ALERT_DISMISS, i, PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_UPDATE_CURRENT);
    }

    /** The set-bound data URI (§4.1): each set gets its own PendingIntent under the same request code. */
    static Uri commandUri(String c, String setId) {
        return Uri.parse(commandKey(c, setId, null, null, false, null));
    }

    /**
     * The data URI of one button: the command, the set and the values it sends. A PendingIntent's
     * identity leaves out the extras and FLAG_UPDATE_CURRENT replaces them in place, so without the
     * values here a re-render (reps 7 -> 6) would rewrite the extras of the button the shade still
     * shows, and the second tap of a double tap would send 5: the absolute values of §4.7 ("two taps
     * on the same rendering send 7 twice") need one PendingIntent per value. The receiver reads the
     * set from the path (WorkoutSessionReceiver#setIdOf) and the values from the extras.
     */
    static String commandKey(String c, String setId, Double v, Double r, boolean hasW, Double w) {
        StringBuilder b = new StringBuilder("spotter-session://")
            .append(encode(c)).append('/')
            .append(encode(setId != null && !setId.isEmpty() ? setId : "-"));
        char sep = '?';
        if (v != null) {
            b.append(sep).append("v=").append(v.doubleValue());
            sep = '&';
        }
        if (r != null) {
            b.append(sep).append("r=").append(r.doubleValue());
            sep = '&';
        }
        if (hasW) b.append(sep).append("w=").append(w != null ? String.valueOf(w.doubleValue()) : "-");
        return b.toString();
    }

    /** Uri.encode(s) without android.net (so a JVM test can run it): UTF-8, %XX for all but A-Z a-z 0-9 _-!.~'()*. */
    static String encode(String s) {
        StringBuilder b = new StringBuilder();
        for (byte x : (s != null ? s : "").getBytes(java.nio.charset.StandardCharsets.UTF_8)) {
            char ch = (char) (x & 0xff);
            if ((ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || "_-!.~'()*".indexOf(ch) >= 0) b.append(ch);
            else b.append('%').append(Character.toUpperCase(Character.forDigit((x >> 4) & 0xf, 16))).append(Character.toUpperCase(Character.forDigit(x & 0xf, 16)));
        }
        return b.toString();
    }

    /** A broadcast to WorkoutSessionReceiver for one button (FLAG_IMMUTABLE; no authentication needed). */
    static PendingIntent command(Context ctx, WorkoutCopy.Action a, String sessionId) {
        Intent i = new Intent(ctx, WorkoutSessionReceiver.class)
            .setAction(WorkoutSessionReceiver.ACTION_COMMAND)
            .setData(Uri.parse(commandKey(a.c, a.id, a.v, a.r, a.hasW, a.w)))
            .putExtra(WorkoutSessionReceiver.EXTRA_COMMAND, a.c)
            .putExtra(WorkoutSessionReceiver.EXTRA_SESSION, sessionId)
            .putExtra(WorkoutSessionReceiver.EXTRA_SET, a.id);
        if (a.v != null) i.putExtra(WorkoutSessionReceiver.EXTRA_VALUE, a.v.doubleValue());
        if (a.r != null) i.putExtra(WorkoutSessionReceiver.EXTRA_R, a.r.doubleValue());
        if (a.hasW) {
            i.putExtra(WorkoutSessionReceiver.EXTRA_HAS_W, true);
            if (a.w != null) i.putExtra(WorkoutSessionReceiver.EXTRA_W, a.w.doubleValue());
        }
        return PendingIntent.getBroadcast(ctx, a.req, i, PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_UPDATE_CURRENT);
    }

    static Notification.Action systemAction(Context ctx, WorkoutCopy.Action a, String sessionId) {
        return new Notification.Action.Builder(Icon.createWithResource(ctx, actionIcon(a.kind)), WorkoutBidi.strip(a.label), command(ctx, a, sessionId)).build();
    }
}
