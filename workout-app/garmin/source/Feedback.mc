import Toybox.Attention;
import Toybox.Lang;
import Toybox.System;

// Vibration, tone and screen wake-up. Every call checks that the watch has the
// feature and respects the watch's own vibration and tone settings.
module Feedback {
    // The rest countdown reached zero: one long buzz, a tone when watch tones
    // are on, and the screen on.
    function restEnd() as Void {
        var ds = System.getDeviceSettings();
        if (Attention has :vibrate && ds.vibrateOn) {
            Attention.vibrate([new Attention.VibeProfile(100, 800)]);
        }
        if (Attention has :playTone && ds.tonesOn) {
            Attention.playTone(Attention.TONE_INTERVAL_ALERT);
        }
        if (Attention has :backlight) {
            try {
                // Throws on some AMOLED watches when the screen has been kept on
                // too long (burn-in protection). The buzz is what matters.
                Attention.backlight(true);
            } catch (e) {
            }
        }
    }

    // A short tick: a touch press was taken, or a long press is ready to release.
    function tap() as Void {
        var ds = System.getDeviceSettings();
        if (Attention has :vibrate && ds.vibrateOn) {
            Attention.vibrate([new Attention.VibeProfile(40, 40)]);
        }
    }
}
