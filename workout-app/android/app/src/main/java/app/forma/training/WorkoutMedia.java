package app.forma.training;

import android.content.Context;
import android.media.MediaMetadata;
import android.media.session.MediaSession;
import android.media.session.PlaybackState;
import android.os.Handler;
import android.os.Looper;

/**
 * Optional music-button control (Settings.watchMediaControl, off by default): a platform
 * MediaSession whose "track" is the current set, so play / pause / next on a headset, a car or a
 * watch's music controls drive the workout. Play / pause = start the set (ready, rest) or finish
 * it (working); next = end the rest. Each press is queued like a notification button
 * (source 'media'). Limits (which session gets the buttons, Garmin music controls): see
 * docs/NATIVE-V2.md.
 *
 * <p>All MediaSession calls run on the main thread.
 */
final class WorkoutMedia {

    private WorkoutMedia() {}

    private static final Handler MAIN = new Handler(Looper.getMainLooper());
    /** Main thread only. */
    private static MediaSession session;
    /** Main thread only: the phase the buttons act on. */
    private static String phase = WorkoutMirror.READY;
    private static String sessionId;
    /** Main thread only: the cursor set (play / pause logs it, §4.14). */
    private static String cursorSetId;
    /** Main thread only: stretch auto pace (V3-CONTRACTS §14.4): play / pause pauses or resumes, next skips. */
    private static boolean auto;
    private static boolean paused;

    private static final long ACTIONS =
        PlaybackState.ACTION_PLAY | PlaybackState.ACTION_PAUSE | PlaybackState.ACTION_PLAY_PAUSE | PlaybackState.ACTION_SKIP_TO_NEXT;

    static void update(Context ctx, WorkoutLiveView f) {
        final Context app = ctx.getApplicationContext();
        final String l = f.plan.watchLanguage;
        final String title;
        final String artist;
        if (f.step != null) {
            title = f.step.exercise.get(l);
            artist = setLabel(f.step, l);
        } else {
            title = "he".equals(l) ? "כל הסטים נרשמו" : "All sets logged";
            artist = f.snap.setsDone + "/" + f.snap.setsTotal;
        }
        final String album = f.plan.title;
        final String ph = f.snap.phase;
        final String sid = f.plan.sessionId;
        final String setId = f.step != null ? f.step.setId : null;
        final long position = Math.max(0L, f.now - f.snap.phaseStartedAt);
        final long duration = WorkoutMirror.REST.equals(ph) && f.snap.restSec != null ? f.snap.restSec * 1000L : -1L;
        final boolean au = f.auto && (f.working() || f.rest());
        final boolean pz = au && f.paused;
        MAIN.post(() -> {
            auto = au;
            paused = pz;
            apply(app, title, artist, album, ph, sid, setId, position, duration);
        });
    }

    static void release() {
        MAIN.post(() -> {
            if (session == null) return;
            try {
                session.setActive(false);
                session.release();
            } catch (RuntimeException ignored) {
                // already released
            }
            session = null;
        });
    }

    /** "Set 2/4" / "סט 2/4" (no bidi controls: watch fonts may not have them). */
    private static String setLabel(WorkoutMirror.Step st, String l) {
        String n = st.setNo + "/" + st.setCount;
        if ("he".equals(l)) return (st.isWarmup() ? "חימום " : "סט ") + n;
        return (st.isWarmup() ? "Warm-up " : "Set ") + n;
    }

    @SuppressWarnings("deprecation")
    private static void apply(Context app, String title, String artist, String album, String ph, String sid, String setId, long position, long duration) {
        try {
            if (session == null) {
                session = new MediaSession(app, "FormaWorkout");
                session.setFlags(MediaSession.FLAG_HANDLES_MEDIA_BUTTONS | MediaSession.FLAG_HANDLES_TRANSPORT_CONTROLS);
                session.setSessionActivity(WorkoutNotifications.openFocus(app, 7429));
                session.setCallback(new Callback(app), MAIN);
            }
            phase = ph;
            sessionId = sid;
            cursorSetId = setId;
            MediaMetadata.Builder m = new MediaMetadata.Builder()
                .putString(MediaMetadata.METADATA_KEY_TITLE, title)
                .putString(MediaMetadata.METADATA_KEY_ARTIST, artist)
                .putString(MediaMetadata.METADATA_KEY_ALBUM, album)
                .putString(MediaMetadata.METADATA_KEY_DISPLAY_TITLE, title)
                .putString(MediaMetadata.METADATA_KEY_DISPLAY_SUBTITLE, artist);
            if (duration > 0) m.putLong(MediaMetadata.METADATA_KEY_DURATION, duration);
            session.setMetadata(m.build());
            int state;
            float speed;
            if (WorkoutMirror.WORKING.equals(ph)) {
                state = PlaybackState.STATE_PLAYING;
                speed = 1f;
            } else if (WorkoutMirror.DONE.equals(ph)) {
                state = PlaybackState.STATE_STOPPED;
                speed = 0f;
            } else {
                // ready / rest: "paused" — play starts the set (rest time still runs, shown as position)
                state = PlaybackState.STATE_PAUSED;
                speed = 0f;
            }
            long actions = WorkoutMirror.DONE.equals(ph) ? 0L : ACTIONS;
            session.setPlaybackState(new PlaybackState.Builder().setActions(actions).setState(state, position, speed, android.os.SystemClock.elapsedRealtime()).build());
            if (!session.isActive()) session.setActive(true);
        } catch (RuntimeException ignored) {
            // A vendor MediaSession bug must not break the workout: the buttons just do nothing.
        }
    }

    private static final class Callback extends MediaSession.Callback {
        private final Context app;

        Callback(Context app) {
            this.app = app;
        }

        /**
         * §4.14: in ready or rest, play / pause logs the cursor set in one step (one press per set);
         * in working it ends the set or the hold.
         */
        private void toggle() {
            if (auto) press(paused ? WorkoutMirror.C_RESUME : WorkoutMirror.C_PAUSE, null);
            else if (WorkoutMirror.WORKING.equals(phase)) press(WorkoutMirror.C_FINISH, null);
            else if (WorkoutMirror.READY.equals(phase) || WorkoutMirror.REST.equals(phase)) press(WorkoutMirror.C_LOG, cursorSetId);
        }

        private void press(String c, String id) {
            WorkoutSession.press(app, c, null, id, null, null, false, WorkoutMirror.SRC_MEDIA, sessionId);
        }

        @Override
        public void onPlay() {
            toggle();
        }

        @Override
        public void onPause() {
            toggle();
        }

        @Override
        public void onSkipToNext() {
            if (auto) press(WorkoutMirror.C_LOG, cursorSetId); // Skip: the hold ends now, or the next hold starts now
            else if (WorkoutMirror.REST.equals(phase)) press(WorkoutMirror.C_END_REST, null);
        }
    }
}
