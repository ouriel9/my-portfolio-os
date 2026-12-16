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
    // Tennis outside a workout (the strings live in tennis.xml).
    var tennis as String;
    var dropSaved as String;
    var cfDropSaved as String;
    var deleteAct as String;
    var confirmEnd as String;
    var undoLabel as String;
    // v3: the one-tap map (V3-WORKOUT-UX §2.8) and the recording (V3-SPEC §5.6).
    var nowLabel as String;
    var loggedFmt as String; // "#" stands for the reps
    var lateFmt as String;   // "#" stands for the time past the rest end
    var prLabel as String;
    var undoLast as String;
    var undoHint as String;
    var confirmExit as String;
    // What START does now, and the menu (owner directive 2).
    var startStart as String;
    var startDone as String;
    var startEndSet as String;
    var startFinish as String;
    var pause as String;
    var resume as String;
    var goesOn as String;
    var exitNote as String; // the drawn menu's line above Exit app: short enough for one line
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
    var noLink as String;  // the short top line while the link is lost
    var tryAgain as String;
    var holdsLabel as String;
    var avgHr as String;
    var kcal as String;
    var backToWorkout as String;
    var back as String;
    var keys as String;
    var keysIdle as String;
    var confirmEndRec as String;
    var confirmExitSub as String;
    var exitAct as String;
    var cancel as String;
    var startSetFmt as String;  // "#" stands for the set number
    var targetSecsFmt as String;  // "#" stands for the seconds
    var kept as String;
    var prepare as String;
    var keyStartDone as String;
    var keyHoldMenu as String;
    var keyReps as String;
    var keyPauseResume as String;
    var keyMore10 as String;
    var keySkip as String;
    var keyStartEnd as String;
    var keyInRest as String;
    var keysNote as String;
    var undoLastHold as String;
    var repsLabel as String;
    var undoingWord as String;  // the undo toast, drawn with the waiting dots
    var prevLabel as String;    // the previous set field (D56): "Prev 80 kg × 8"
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
        tennis = WatchUi.loadResource(Rez.Strings.TnTitle) as String;
        dropSaved = WatchUi.loadResource(Rez.Strings.TnDropSaved) as String;
        cfDropSaved = WatchUi.loadResource(Rez.Strings.TnCfDropSaved) as String;
        deleteAct = WatchUi.loadResource(Rez.Strings.TnCfDeleteAct) as String;
        confirmEnd = WatchUi.loadResource(Rez.Strings.ConfirmEnd) as String;
        undoLabel = WatchUi.loadResource(Rez.Strings.Undo) as String;
        nowLabel = WatchUi.loadResource(Rez.Strings.Now) as String;
        loggedFmt = WatchUi.loadResource(Rez.Strings.LoggedFmt) as String;
        lateFmt = WatchUi.loadResource(Rez.Strings.LateFmt) as String;
        prLabel = WatchUi.loadResource(Rez.Strings.Pr) as String;
        undoLast = WatchUi.loadResource(Rez.Strings.UndoLast) as String;
        undoHint = WatchUi.loadResource(Rez.Strings.UndoHint) as String;
        confirmExit = WatchUi.loadResource(Rez.Strings.ConfirmExit) as String;
        startStart = WatchUi.loadResource(Rez.Strings.StartStart) as String;
        startDone = WatchUi.loadResource(Rez.Strings.StartDone) as String;
        startEndSet = WatchUi.loadResource(Rez.Strings.StartEndSet) as String;
        startFinish = WatchUi.loadResource(Rez.Strings.StartFinish) as String;
        pause = WatchUi.loadResource(Rez.Strings.Pause) as String;
        resume = WatchUi.loadResource(Rez.Strings.Resume) as String;
        goesOn = WatchUi.loadResource(Rez.Strings.GoesOn) as String;
        exitNote = WatchUi.loadResource(Rez.Strings.ExitNote) as String;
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
        noLink = WatchUi.loadResource(Rez.Strings.NoLink) as String;
        tryAgain = WatchUi.loadResource(Rez.Strings.TryAgain) as String;
        holdsLabel = WatchUi.loadResource(Rez.Strings.Holds) as String;
        avgHr = WatchUi.loadResource(Rez.Strings.AvgHr) as String;
        kcal = WatchUi.loadResource(Rez.Strings.Kcal) as String;
        backToWorkout = WatchUi.loadResource(Rez.Strings.BackToWorkout) as String;
        back = WatchUi.loadResource(Rez.Strings.Back) as String;
        keys = WatchUi.loadResource(Rez.Strings.Keys) as String;
        keysIdle = WatchUi.loadResource(Rez.Strings.KeysIdle) as String;
        confirmEndRec = WatchUi.loadResource(Rez.Strings.ConfirmEndRec) as String;
        confirmExitSub = WatchUi.loadResource(Rez.Strings.ConfirmExitSub) as String;
        exitAct = WatchUi.loadResource(Rez.Strings.ExitAct) as String;
        cancel = WatchUi.loadResource(Rez.Strings.Cancel) as String;
        startSetFmt = WatchUi.loadResource(Rez.Strings.StartSetFmt) as String;
        targetSecsFmt = WatchUi.loadResource(Rez.Strings.TargetSecsFmt) as String;
        kept = WatchUi.loadResource(Rez.Strings.Kept) as String;
        prepare = WatchUi.loadResource(Rez.Strings.Prepare) as String;
        keyStartDone = WatchUi.loadResource(Rez.Strings.KeyStartDone) as String;
        keyHoldMenu = WatchUi.loadResource(Rez.Strings.KeyHoldMenu) as String;
        keyReps = WatchUi.loadResource(Rez.Strings.KeyReps) as String;
        keyPauseResume = WatchUi.loadResource(Rez.Strings.KeyPauseResume) as String;
        keyMore10 = WatchUi.loadResource(Rez.Strings.KeyMore10) as String;
        keySkip = WatchUi.loadResource(Rez.Strings.KeySkip) as String;
        keyStartEnd = WatchUi.loadResource(Rez.Strings.KeyStartEnd) as String;
        keyInRest = WatchUi.loadResource(Rez.Strings.KeyInRest) as String;
        keysNote = WatchUi.loadResource(Rez.Strings.KeysNote) as String;
        undoLastHold = WatchUi.loadResource(Rez.Strings.UndoLastHold) as String;
        repsLabel = WatchUi.loadResource(Rez.Strings.RepsLabel) as String;
        undoingWord = WatchUi.loadResource(Rez.Strings.UndoingWord) as String;
        prevLabel = WatchUi.loadResource(Rez.Strings.PrevLabel) as String;
        rtl = (WatchUi.loadResource(Rez.Strings.Rtl) as String).equals("1");
    }
}
