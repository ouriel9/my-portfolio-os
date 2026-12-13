package app.forma.training;

import android.content.Context;
import android.content.res.AssetFileDescriptor;
import android.media.AudioAttributes;
import android.media.AudioFocusRequest;
import android.media.AudioManager;
import android.media.MediaPlayer;
import android.os.Build;
import android.util.Log;

/**
 * The earbud chime at a rest end on route NONE (docs/V3-WORKOUT-UX.md §4.10): res/raw/rest_done_chime
 * (A5, A5, E6; about 0.6 s) as {@code USAGE_ASSISTANCE_SONIFICATION} with a transient, ducking audio
 * focus, so the music dips for a moment and comes back. No notification. The caller checks the
 * route, the setting and that a headset is an output.
 */
final class WorkoutChime {

    private WorkoutChime() {}

    private static final String TAG = "SpotterChime";

    static void play(Context ctx) {
        Context app = ctx.getApplicationContext();
        AudioManager am = (AudioManager) app.getSystemService(Context.AUDIO_SERVICE);
        if (am == null) return;
        AudioAttributes attrs = new AudioAttributes.Builder()
            .setUsage(AudioAttributes.USAGE_ASSISTANCE_SONIFICATION)
            .setContentType(AudioAttributes.CONTENT_TYPE_SONIFICATION)
            .build();
        final Object focus = requestFocus(am, attrs);
        MediaPlayer mp = new MediaPlayer();
        try (AssetFileDescriptor fd = app.getResources().openRawResourceFd(R.raw.rest_done_chime)) {
            mp.setAudioAttributes(attrs);
            mp.setDataSource(fd.getFileDescriptor(), fd.getStartOffset(), fd.getLength());
            mp.setOnCompletionListener(p -> {
                p.release();
                abandonFocus(am, focus);
            });
            mp.setOnErrorListener((p, what, extra) -> {
                p.release();
                abandonFocus(am, focus);
                return true;
            });
            mp.prepare();
            mp.start();
        } catch (Exception e) {
            Log.w(TAG, "chime failed: " + e);
            mp.release();
            abandonFocus(am, focus);
        }
    }

    @SuppressWarnings("deprecation") // API 24-25: the listener-based focus calls
    private static Object requestFocus(AudioManager am, AudioAttributes attrs) {
        try {
            if (Build.VERSION.SDK_INT >= 26) {
                AudioFocusRequest r = new AudioFocusRequest.Builder(AudioManager.AUDIOFOCUS_GAIN_TRANSIENT_MAY_DUCK).setAudioAttributes(attrs).build();
                am.requestAudioFocus(r);
                return r;
            }
            AudioManager.OnAudioFocusChangeListener l = change -> {};
            am.requestAudioFocus(l, AudioManager.STREAM_NOTIFICATION, AudioManager.AUDIOFOCUS_GAIN_TRANSIENT_MAY_DUCK);
            return l;
        } catch (RuntimeException e) {
            return null;
        }
    }

    @SuppressWarnings("deprecation")
    private static void abandonFocus(AudioManager am, Object focus) {
        try {
            if (Build.VERSION.SDK_INT >= 26 && focus instanceof AudioFocusRequest) am.abandonAudioFocusRequest((AudioFocusRequest) focus);
            else if (focus instanceof AudioManager.OnAudioFocusChangeListener) am.abandonAudioFocus((AudioManager.OnAudioFocusChangeListener) focus);
        } catch (RuntimeException ignored) {
            // nothing to give back
        }
    }
}
