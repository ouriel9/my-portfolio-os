import Toybox.Attention;
import Toybox.Lang;
import Toybox.System;

// Vibration, tone and screen wake-up. Every call checks that the watch has the
// feature and respects the watch's own vibration and tone settings.
module Feedback {
    // The rest countdown reached zero: one long buzz, a tone when watch tones
    // are on, and the screen on.
    function restEnd() as Void {
        if (TennisRun.onTop()) {
            return; // tennis has the screen: the phone alerts its workout itself (tn:1)
        }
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

    // The two set patterns (requests §8, D54): a set starts → one short buzz, a set is done → two
    // short buzzes, a clear gap between them, both at full strength (stronger than the 60 % ticks
    // of D38, no longer than needed to be felt). The same two patterns for the watch's own press,
    // a set the phone starts or marks done, a timed set and a stretch hold (Session.edgeBuzz).
    // Every other buzz differs from both: the rest end is one long buzz with a tone, a refused
    // press three weak ticks, the phone overriding a press one long softer buzz, a reps
    // edit a faint tick, a new stretch item one long buzz, the end of a stretch session three.
    const SHORT_MS = 150;
    const GAP_MS = 250;   // between two buzzes: long enough that two never feel like one
    const LONG_MS = 800;

    // `count` buzzes of `ms` each at full strength, GAP_MS apart. Vibration only (no tone, no
    // screen wake-up): stretch edges and PNF cues (V3-SPEC §9.5).
    function buzz(count as Number, ms as Number) as Void {
        if (TennisRun.onTop()) {
            return;
        }
        var ds = System.getDeviceSettings();
        if (!(Attention has :vibrate) || !ds.vibrateOn || count <= 0) {
            return;
        }
        var seq = [] as Array<Attention.VibeProfile>;
        for (var i = 0; i < count; i += 1) {
            if (i > 0) {
                seq.add(new Attention.VibeProfile(0, GAP_MS));
            }
            seq.add(new Attention.VibeProfile(100, ms));
        }
        Attention.vibrate(seq);
    }

    // A faint tick: a reps edit, an undo the phone showed back, the menu opening.
    function tap() as Void {
        vibe([new Attention.VibeProfile(40, 40)] as Array<Attention.VibeProfile>);
    }

    // A set starts: one short buzz. Played in the key handler before anything is sent.
    function start() as Void {
        buzz(1, SHORT_MS);
    }

    // A set is done (or "Set N already done"): two short buzzes.
    function done() as Void {
        buzz(2, SHORT_MS);
    }

    // The press was refused (too soon after the last one, an undo still on its way, the phone
    // out of reach): three weak quick ticks, and the screen does not change.
    function nope() as Void {
        vibe([new Attention.VibeProfile(25, 30), new Attention.VibeProfile(0, 60),
            new Attention.VibeProfile(25, 30), new Attention.VibeProfile(0, 60),
            new Attention.VibeProfile(25, 30)] as Array<Attention.VibeProfile>);
    }

    // The phone's state overrode what a press showed: one softer buzz of half a second (far
    // longer than a set buzz, shorter and weaker than the rest end).
    function override() as Void {
        vibe([new Attention.VibeProfile(70, 500)] as Array<Attention.VibeProfile>);
    }

    // A vibration pattern, when the watch vibrates and its vibration setting is on.
    function vibe(seq as Array<Attention.VibeProfile>) as Void {
        if (TennisRun.onTop()) {
            return;
        }
        var ds = System.getDeviceSettings();
        if (Attention has :vibrate && ds.vibrateOn) {
            Attention.vibrate(seq);
        }
    }
}
