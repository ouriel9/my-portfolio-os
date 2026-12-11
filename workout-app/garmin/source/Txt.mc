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
    // v3: the one-tap map (V3-WORKOUT-UX §2.8) and the recording (V3-SPEC §5.6).
    var nowLabel as String;
    var loggedLabel as String;
    var loggedFmt as String; // "#" stands for the reps
    var lateFmt as String;   // "#" stands for the time past the rest end
    var prLabel as String;
    var undoLast as String;
    var undoHint as String;
    var hintStart as String;
    var hintLap as String;
    var hintBack as String;
    var confirmExit as String;
    // What START does now, and the menu (owner directive 2).
    var startStart as String;
    var startDone as String;
    var startEndSet as String;
    var startFinish as String;
    var pause as String;
    var resume as String;
    var goesOn as String;
    var hintUp as String;
    var left as String;       // stretch auto pace: the side of the hold
    var right as String;
    var switchSide as String;
    var lastHold as String;
    var paused as String;
    // Decision D38: the menu's set items and the press feedback.
    var alreadyDoneFmt as String; // "#" stands for the set number
    var cancelSetFmt as String;
    var notNow as String;
    var undoing as String;    // an undo waits for the phone
    var undone as String;
    var notUndone as String;
    var undoWaits as String;  // the undo still waits for the phone after 10 s: presses go on
    var phoneFmt as String;   // "#" stands for what the phone shows: the phone's state won
    var setDoneFmt as String; // "#" stands for the set number
    var nextSet as String;    // the rest after a done, before the phone's state names the set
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
        nowLabel = WatchUi.loadResource(Rez.Strings.Now) as String;
        loggedLabel = WatchUi.loadResource(Rez.Strings.Logged) as String;
        loggedFmt = WatchUi.loadResource(Rez.Strings.LoggedFmt) as String;
        lateFmt = WatchUi.loadResource(Rez.Strings.LateFmt) as String;
        prLabel = WatchUi.loadResource(Rez.Strings.Pr) as String;
        undoLast = WatchUi.loadResource(Rez.Strings.UndoLast) as String;
        undoHint = WatchUi.loadResource(Rez.Strings.UndoHint) as String;
        hintStart = WatchUi.loadResource(Rez.Strings.HintStart) as String;
        hintLap = WatchUi.loadResource(Rez.Strings.HintLap) as String;
        hintBack = WatchUi.loadResource(Rez.Strings.HintBack) as String;
        confirmExit = WatchUi.loadResource(Rez.Strings.ConfirmExit) as String;
        startStart = WatchUi.loadResource(Rez.Strings.StartStart) as String;
        startDone = WatchUi.loadResource(Rez.Strings.StartDone) as String;
        startEndSet = WatchUi.loadResource(Rez.Strings.StartEndSet) as String;
        startFinish = WatchUi.loadResource(Rez.Strings.StartFinish) as String;
        pause = WatchUi.loadResource(Rez.Strings.Pause) as String;
        resume = WatchUi.loadResource(Rez.Strings.Resume) as String;
        goesOn = WatchUi.loadResource(Rez.Strings.GoesOn) as String;
        hintUp = WatchUi.loadResource(Rez.Strings.HintUp) as String;
        left = WatchUi.loadResource(Rez.Strings.Left) as String;
        right = WatchUi.loadResource(Rez.Strings.Right) as String;
        switchSide = WatchUi.loadResource(Rez.Strings.SwitchSide) as String;
        lastHold = WatchUi.loadResource(Rez.Strings.LastHold) as String;
        paused = WatchUi.loadResource(Rez.Strings.Paused) as String;
        alreadyDoneFmt = WatchUi.loadResource(Rez.Strings.AlreadyDoneFmt) as String;
        cancelSetFmt = WatchUi.loadResource(Rez.Strings.CancelSetFmt) as String;
        notNow = WatchUi.loadResource(Rez.Strings.NotNow) as String;
        undoing = WatchUi.loadResource(Rez.Strings.Undoing) as String;
        undone = WatchUi.loadResource(Rez.Strings.Undone) as String;
        notUndone = WatchUi.loadResource(Rez.Strings.NotUndone) as String;
        undoWaits = WatchUi.loadResource(Rez.Strings.UndoWaits) as String;
        phoneFmt = WatchUi.loadResource(Rez.Strings.PhoneFmt) as String;
        setDoneFmt = WatchUi.loadResource(Rez.Strings.SetDoneFmt) as String;
        nextSet = WatchUi.loadResource(Rez.Strings.NextSet) as String;
        rtl = (WatchUi.loadResource(Rez.Strings.Rtl) as String).equals("1");
    }
}
