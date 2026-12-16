import Toybox.Application;
import Toybox.Lang;
import Toybox.System;
import Toybox.WatchUi;

// The language of the watch's own words (menus, labels, toasts; the exercise names come from the
// phone): "en", "he" or "fr". Each non-idle `state` names the phone app's language (`lg`; "en" when
// the lifter asked for the watch in English). The last one is kept, so the next start and tennis on
// its own use it; before any, the language of the strings the watch's own language picked (LangCode:
// resources-heb, resources-fre or the English base). Connect IQ picks those by the system language
// only, so the words are read from a table per language instead (resources/txt, tools/gen-txt.mjs).
module Words {
    var code as String = "en";        // the language Txt and TennisTxt are built in now
    var _kept as String or Null = null; // the `lg` in Storage

    // At app start: the last `lg` the phone sent, else the watch's own language.
    function atStart() as String {
        var v = null;
        try {
            v = Application.Storage.getValue("lg");
        } catch (e) {
        }
        if (v instanceof Lang.String) {
            _kept = v;
            code = fit(v);
        } else {
            code = fit(WatchUi.loadResource(Rez.Strings.LangCode) as String);
        }
        return code;
    }

    // A state's `lg`: kept when it is new; the language to show from now on.
    function use(lg as String) as String {
        var k = _kept;
        if (k == null || !k.equals(lg)) {
            _kept = lg;
            try {
                Application.Storage.setValue("lg", lg);
            } catch (e) {
            }
        }
        code = fit(lg);
        return code;
    }

    // "he" and "fr" need the fonts the firmware ships for them. Every part number of the three
    // devices draws them with one font set, shared by every system language except Chinese,
    // Japanese, Korean and Thai (each its own font) and Vietnamese (its own font on the 47 mm);
    // under those the watch's own words stay English (SDK Device_Reference, the fonts per language).
    function fit(lg as String) as String {
        if (!lg.equals("he") && !lg.equals("fr")) {
            return "en";
        }
        var sl = System.getDeviceSettings().systemLanguage;
        if (sl == System.LANGUAGE_CHS || sl == System.LANGUAGE_CHT || sl == System.LANGUAGE_JPN
                || sl == System.LANGUAGE_KOR || sl == System.LANGUAGE_THA || sl == System.LANGUAGE_VIE) {
            return "en";
        }
        return lg;
    }

    // The words of language `c`, by string id (the ids of resources/strings).
    function table(c as String) as Dictionary {
        var id = Rez.JsonData.TxtEn;
        if (c.equals("he")) {
            id = Rez.JsonData.TxtHe;
        } else if (c.equals("fr")) {
            id = Rez.JsonData.TxtFr;
        }
        return Application.loadResource(id) as Dictionary;
    }
}

// Every UI string of the workout, loaded once per language from its table (Words).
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
    var lang as String; // "en" | "he" | "fr": the table they came from (Words)

    function initialize(code as String) {
        lang = code;
        var d = Words.table(code);
        appName = d["AppName"] as String;
        idle = d["Idle"] as String;
        connecting = d["Connecting"] as String;
        noPhone = d["NoPhone"] as String;
        noPhoneHint = d["NoPhoneHint"] as String;
        updateTitle = d["UpdateTitle"] as String;
        updateWatch = d["UpdateWatch"] as String;
        updatePhone = d["UpdatePhone"] as String;
        exerciseLabel = d["Exercise"] as String;
        setLabel = d["Set"] as String;
        restLabel = d["Rest"] as String;
        overtime = d["Overtime"] as String;
        repsUnit = d["RepsUnit"] as String;
        secsUnit = d["SecsUnit"] as String;
        nextLabel = d["Next"] as String;
        doneTitle = d["Done"] as String;
        setsLabel = d["Sets"] as String;
        timeLabel = d["Time"] as String;
        finishSave = d["FinishSave"] as String;
        menuTitle = d["MenuTitle"] as String;
        endRest = d["EndRest"] as String;
        endWorkout = d["EndWorkout"] as String;
        exitApp = d["ExitApp"] as String;
        tennis = d["TnTitle"] as String;
        dropSaved = d["TnDropSaved"] as String;
        cfDropSaved = d["TnCfDropSaved"] as String;
        deleteAct = d["TnCfDeleteAct"] as String;
        confirmEnd = d["ConfirmEnd"] as String;
        undoLabel = d["Undo"] as String;
        nowLabel = d["Now"] as String;
        loggedFmt = d["LoggedFmt"] as String;
        lateFmt = d["LateFmt"] as String;
        prLabel = d["Pr"] as String;
        undoLast = d["UndoLast"] as String;
        undoHint = d["UndoHint"] as String;
        confirmExit = d["ConfirmExit"] as String;
        startStart = d["StartStart"] as String;
        startDone = d["StartDone"] as String;
        startEndSet = d["StartEndSet"] as String;
        startFinish = d["StartFinish"] as String;
        pause = d["Pause"] as String;
        resume = d["Resume"] as String;
        goesOn = d["GoesOn"] as String;
        exitNote = d["ExitNote"] as String;
        left = d["Left"] as String;
        right = d["Right"] as String;
        switchSide = d["SwitchSide"] as String;
        lastHold = d["LastHold"] as String;
        paused = d["Paused"] as String;
        alreadyDoneFmt = d["AlreadyDoneFmt"] as String;
        cancelSetFmt = d["CancelSetFmt"] as String;
        notNow = d["NotNow"] as String;
        undoing = d["Undoing"] as String;
        undone = d["Undone"] as String;
        notUndone = d["NotUndone"] as String;
        undoWaits = d["UndoWaits"] as String;
        phoneFmt = d["PhoneFmt"] as String;
        setDoneFmt = d["SetDoneFmt"] as String;
        nextSet = d["NextSet"] as String;
        noLink = d["NoLink"] as String;
        tryAgain = d["TryAgain"] as String;
        holdsLabel = d["Holds"] as String;
        avgHr = d["AvgHr"] as String;
        kcal = d["Kcal"] as String;
        backToWorkout = d["BackToWorkout"] as String;
        back = d["Back"] as String;
        keys = d["Keys"] as String;
        keysIdle = d["KeysIdle"] as String;
        confirmEndRec = d["ConfirmEndRec"] as String;
        confirmExitSub = d["ConfirmExitSub"] as String;
        exitAct = d["ExitAct"] as String;
        cancel = d["Cancel"] as String;
        startSetFmt = d["StartSetFmt"] as String;
        targetSecsFmt = d["TargetSecsFmt"] as String;
        kept = d["Kept"] as String;
        prepare = d["Prepare"] as String;
        keyStartDone = d["KeyStartDone"] as String;
        keyHoldMenu = d["KeyHoldMenu"] as String;
        keyReps = d["KeyReps"] as String;
        keyPauseResume = d["KeyPauseResume"] as String;
        keyMore10 = d["KeyMore10"] as String;
        keySkip = d["KeySkip"] as String;
        keyStartEnd = d["KeyStartEnd"] as String;
        keyInRest = d["KeyInRest"] as String;
        keysNote = d["KeysNote"] as String;
        undoLastHold = d["UndoLastHold"] as String;
        repsLabel = d["RepsLabel"] as String;
        undoingWord = d["UndoingWord"] as String;
        prevLabel = d["PrevLabel"] as String;
        rtl = code.equals("he");
    }
}
