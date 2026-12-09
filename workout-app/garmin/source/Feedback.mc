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

    const SHORT_MS = 250;
    const LONG_MS = 800;

    // Auto pace (V3-SPEC §9.5): `count` buzzes of `ms` each, 150 ms apart. A hold ends → 2
    // short; the next hold starts → 1 short; a new item → 1 long; the session ends → 3 long.
    // Vibration only: a quiet session (no tone, no screen wake-up).
    function buzz(count as Number, ms as Number) as Void {
        var ds = System.getDeviceSettings();
        if (!(Attention has :vibrate) || !ds.vibrateOn || count <= 0) {
            return;
        }
        var seq = [] as Array<Attention.VibeProfile>;
        for (var i = 0; i < count; i += 1) {
            if (i > 0) {
                seq.add(new Attention.VibeProfile(0, 150));
            }
            seq.add(new Attention.VibeProfile(100, ms));
        }
        Attention.vibrate(seq);
    }

    // A short tick: a touch press was taken, or a long press is ready to release.
    function tap() as Void {
        var ds = System.getDeviceSettings();
        if (Attention has :vibrate && ds.vibrateOn) {
            Attention.vibrate([new Attention.VibeProfile(40, 40)]);
        }
    }
}
