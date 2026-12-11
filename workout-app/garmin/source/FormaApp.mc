import Toybox.Application;
import Toybox.Lang;
import Toybox.WatchUi;

// Spotter on the watch: shows the workout running on the phone and sends the
// button presses back to it (protocol v1, docs/V2-CONTRACTS.md section 7).
class FormaApp extends Application.AppBase {
    private var _session as Session or Null = null;

    function initialize() {
        AppBase.initialize();
    }

    function onStart(state as Dictionary?) as Void {
        session().start();
    }

    function onStop(state as Dictionary?) as Void {
        var s = _session;
        if (s != null) {
            s.stop();    // saves the watch's recording so far first (V3-SPEC §7.1)
            s.sendBye(); // best effort (BACK out, an edge swipe); Exit app sent it already
        }
    }

    function getInitialView() as [WatchUi.Views] or [WatchUi.Views, WatchUi.InputDelegates] {
        var s = session();
        return [new MainView(s), new MainDelegate(s)];
    }

    private function session() as Session {
        var s = _session;
        if (s != null) {
            return s;
        }
        var made = new Session();
        _session = made;
        return made;
    }
}
