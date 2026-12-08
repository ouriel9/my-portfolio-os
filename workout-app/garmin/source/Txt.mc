import Toybox.Lang;
import Toybox.WatchUi;

// Every UI string, loaded once. English in resources/, Hebrew in resources-heb/
// (picked by the watch language).
class Txt {
    var appName as String;
    var idle as String;
    var connecting as String;
    var noPhone as String;
    var noPhoneHint as String;
    var updateTitle as String;
    var updateWatch as String;
    var updatePhone as String;
    var exerciseLabel as String;
    var setLabel as String;
    var restLabel as String;
    var overtime as String;
    var repsUnit as String;
    var secsUnit as String;
    var nextLabel as String;
    var doneTitle as String;
    var setsLabel as String;
    var timeLabel as String;
    var finishSave as String;
    var menuTitle as String;
    var endRest as String;
    var endWorkout as String;
    var exitApp as String;
    var confirmEnd as String;
    var undoLabel as String;
    var rtl as Boolean; // the strings read right to left (Hebrew)

    function initialize() {
        appName = WatchUi.loadResource(Rez.Strings.AppName) as String;
        idle = WatchUi.loadResource(Rez.Strings.Idle) as String;
        connecting = WatchUi.loadResource(Rez.Strings.Connecting) as String;
        noPhone = WatchUi.loadResource(Rez.Strings.NoPhone) as String;
        noPhoneHint = WatchUi.loadResource(Rez.Strings.NoPhoneHint) as String;
        updateTitle = WatchUi.loadResource(Rez.Strings.UpdateTitle) as String;
        updateWatch = WatchUi.loadResource(Rez.Strings.UpdateWatch) as String;
        updatePhone = WatchUi.loadResource(Rez.Strings.UpdatePhone) as String;
        exerciseLabel = WatchUi.loadResource(Rez.Strings.Exercise) as String;
        setLabel = WatchUi.loadResource(Rez.Strings.Set) as String;
        restLabel = WatchUi.loadResource(Rez.Strings.Rest) as String;
        overtime = WatchUi.loadResource(Rez.Strings.Overtime) as String;
        repsUnit = WatchUi.loadResource(Rez.Strings.RepsUnit) as String;
        secsUnit = WatchUi.loadResource(Rez.Strings.SecsUnit) as String;
        nextLabel = WatchUi.loadResource(Rez.Strings.Next) as String;
        doneTitle = WatchUi.loadResource(Rez.Strings.Done) as String;
        setsLabel = WatchUi.loadResource(Rez.Strings.Sets) as String;
        timeLabel = WatchUi.loadResource(Rez.Strings.Time) as String;
        finishSave = WatchUi.loadResource(Rez.Strings.FinishSave) as String;
        menuTitle = WatchUi.loadResource(Rez.Strings.MenuTitle) as String;
        endRest = WatchUi.loadResource(Rez.Strings.EndRest) as String;
        endWorkout = WatchUi.loadResource(Rez.Strings.EndWorkout) as String;
        exitApp = WatchUi.loadResource(Rez.Strings.ExitApp) as String;
        confirmEnd = WatchUi.loadResource(Rez.Strings.ConfirmEnd) as String;
        undoLabel = WatchUi.loadResource(Rez.Strings.Undo) as String;
        rtl = (WatchUi.loadResource(Rez.Strings.Rtl) as String).equals("1");
    }
}
