#!/usr/bin/env node
// Regression test for tools/check.mjs: each mutation below is a mistake the
// Monkey C compiler would reject, and the self-check must catch it too (it is the
// only gate when CI has no Garmin login). Copies the app into a temp directory,
// applies one mutation at a time and expects check.mjs to fail; the unmutated
// copy must pass.
//
// Usage: node workout-app/garmin/tools/check-mutations.mjs   (exit code 1 on a miss)

import { cpSync, mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { spawnSync } from 'node:child_process'
import { fileURLToPath } from 'node:url'

const GARMIN = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const APP = resolve(GARMIN, '..')

// [file under garmin/, text to find (first occurrence), replacement]
const MUTATIONS = [
  // Toybox members and symbols
  ['source/Ui.mc', 'dc.drawArc(', 'dc.drawArcc('],
  ['source/MainDelegate.mc', 'evt.getKey()', 'evt.getKeys()'],
  ['source/Menus.mc', 'item.getId()', 'item.getIdd()'],
  // monkeyc: "Invalid explicit typing of a local variable" (CI on e58fe8f).
  ['source/Session.mc', '        var sub = null;', '        var sub as String or Null = null;'],
  ['source/Feedback.mc', 'ds.vibrateOn', 'ds.vibrateOnn'],
  ['source/Session.mc', 'msg.data', 'msg.dat'],
  ['source/Session.mc', 'System.getDeviceSettings().phoneConnected;', 'System.getDeviceSettings().phoneConected;'],
  ['source/Session.mc', 'Time.now().value()', 'Time.now().valu()'],
  ['source/Session.mc', '_timer.start(', '_timer.begin('],
  ['source/Session.mc', 'menu.addItem(', 'menu.additem('],
  ['source/Recorder.mc', 's.addLap()', 's.addLapp()'],
  ['source/Recorder.mc', 'Sensor.SENSOR_HEARTRATE', 'Sensor.SENSOR_HEART_RATE'],
  ['source/Recorder.mc', 'ai.currentHeartRate', 'ai.currentHeartrate'],
  ['source/Recorder.mc', 'Application.Storage.getValue("hrSid")', 'Application.Storage.getValu("hrSid")'],
  ['source/MainDelegate.mc', 'WatchUi.KEY_UP', 'WatchUi.KEY_UPP'],
  ['source/Gallery.mc', 'st.usedMemory', 'st.usedMemry'],
  // Lang methods, including the last step of a chain
  ['source/Ui.mc', 'text.substring(0, cut)', 'text.substrng(0, cut)'],
  ['source/MainView.mc', 's.reps.toString()', 's.reps.toStrin()'],
  // This app's members, classes and resources
  ['source/MainDelegate.mc', '_s.escKey()', '_s.escKeyy()'],
  ['source/Txt.mc', 'Rez.Strings.LangCode', 'Rez.Strings.LANGCODE'],
  ['source/Link.mc', 'new LinkListener(self, seq)', 'new LinkListenr(self, seq)'],
  ['source/MainView.mc', 's.txt.rtl', 's.txt.rtll'],
  ['source/MainView.mc', 'Ui.lines(', 'Ui.linez('],
  ['source/MainView.mc', 's.goReps()', 's.goRep()'],
  ['source/MainDelegate.mc', 'ButtonMap.B_DOWN', 'ButtonMap.B_DOWNN'],
  // method(:name) symbols and the arguments their Toybox caller passes
  ['source/Session.mc', 'method(:onTick)', 'method(:onTik)'],
  ['source/Session.mc', 'method(:onPhone)', 'method(:onPhon)'],
  ['source/Session.mc', 'function onTick() as Void {', 'function onTick(now as Number) as Void {'],
  // Argument counts of this app's functions
  ['source/Session.mc', 'Ui.absN(key - oldKey)', 'Ui.absN(key - oldKey, 1)'],
  ['source/Session.mc', 'hold(now);', 'hold();'],
  ['source/Link.mc', 'new LinkListener(self, seq)', 'new LinkListener(self)'],
  ['source/MainDelegate.mc', '_s.press(ButtonMap.B_DOWN)', '_s.press()'],
  ['source/Session.mc', 'ButtonMap.cmd(button, phase, overtime(now), oneTap, autoPace)', 'ButtonMap.cmd(button, phase, overtime(now), oneTap)'],
  ['source/Link.mc', 'rec.onHrSent(ok)', 'rec.onHrSent()'],
  ['source/MainView.mc', 'Ui.action(dc, _aIcon, _aText, _aCol, _r, _rtl)', 'Ui.action(dc, _aIcon, _aText, _aCol, _r)'],
  // The recording (V3-SPEC §5.6, §7.1, §7.2)
  ['source/Recorder.mc', 's.start(); // heal', 's.stop(); // heal'],
  ['source/Recorder.mc', 'ok = save ? s.save() : s.discard();', 'ok = true;'],
  ['source/Recorder.mc', 'const NAME = "Spotter";', 'const NAME = "ספוטר";'],
  ['source/Recorder.mc', 'const F_VOLUME = 12;', 'const F_VOLUME = 13;'],
  ['source/Session.mc', 'private var _rec as Recorder;', 'private var _rec as Recorder;\n    private var _x as ActivityRecording.Session or Null = null;'],
  ['resources/fit_contributions/fit_contributions.xml', 'sortOrder="12"', 'sortOrder="11"'],
  ['resources/fit_contributions/fit_contributions.xml', '<string id="FitVolume">Volume</string>', '<string id="FitVolume">נפח</string>'],
  ['resources/fit_contributions/fit_contributions.xml', 'displayInActivityLaps="false" displayInActivitySummary="true"\n            sortOrder="12"', 'displayInActivityLaps="true" displayInActivitySummary="true"\n            sortOrder="12"'],
  ['resources-heb/strings/strings.xml', '<string id="Undo">ביטול</string>', '<string id="Undo">ביטול</string>\n    <string id="FitSets">סטים</string>'],
  ['manifest.xml', '<iq:uses-permission id="Sensor"/>', ''],
  // The button map (V3-WORKOUT-UX §2.8)
  // D38: the first tap starts the set, the second is done; the one-press log is never a button
  ['source/ButtonMap.mc', 'return A_START; // the first tap', 'return A_LOG; // the first tap'],
  ['source/ButtonMap.mc', 'return A_DONE; // the second tap', 'return A_FINISH; // the second tap'],
  ['source/ButtonMap.mc', 'if (au && phase != Proto.PH_DONE) {', 'if (au) {'],
  // Owner directive 2: the menu model, the START labels, UP by press and release
  ['source/MenuModel.mc', 'out.add(I_END);\n        out.add(recording ? I_EXIT_REC : I_EXIT_ON);', 'out.add(recording ? I_EXIT_REC : I_EXIT_ON);\n        out.add(I_END);'],
  ['source/MenuModel.mc', 'if (au && phase != Proto.PH_DONE) {', 'if (au) {'],
  ['source/MenuModel.mc', 'out.add(paused ? I_RESUME : I_PAUSE);', 'out.add(I_PAUSE);'],
  ['source/MenuModel.mc', 'return L_END_SET;', 'return L_FINISH;'],
  ['source/MenuModel.mc', 'if (logged && !(oneTap && phase == Proto.PH_WORKING)) {', 'if (logged) {'],
  ['source/MenuModel.mc', 'out.add(recording ? I_EXIT_REC : I_EXIT_ON);', 'out.add(I_EXIT);'],
  // The drawn menu's window: the highlight keeps two rows below it in view, and stays inside the list
  ['source/MenuModel.mc', 'var top = sel - 1;', 'var top = sel;'],
  ['source/MenuModel.mc', 'if (top > n - VISIBLE) {', 'if (top > n) {'],
  ['source/MainDelegate.mc', 'return _s.upReleased();', 'return _s.press(ButtonMap.B_UP);'],
  ['source/MainDelegate.mc', 'return _s.upPressed();', 'return false;'],
  // Requests §11 (D58): the state kept at exit is not shown again; a short exit asks again.
  ['source/Session.mc', 'showKept(System.getTimer());', 'System.getTimer();'],
  ['source/Session.mc', '                Application.Storage.setValue("lastSt", d);', '                Application.Storage.deleteValue("lastSt");'],
  ['source/TennisRun.mc', 'if (away < BACK_S && canContinue()) {', 'if (away < 0 && canContinue()) {'],
  // §9, §15 (D56, D57): the rest display and the fields are not read.
  ['source/Session.mc', 'restMode = Proto.num(d["rd"], 0);', 'restMode = 0;'],
  ['source/Session.mc', '            Ui.setFields(f != null ? f : [] as Array<Number>);', ''],
  // D53: a tap acts again; D54: START back on its release only.
  ['source/MainDelegate.mc', '    function onTap(click as WatchUi.ClickEvent) as Boolean {\n        return true;', '    function onTap(click as WatchUi.ClickEvent) as Boolean {\n        _s.press(ButtonMap.B_START);\n        return true;'],
  ['source/MainDelegate.mc', '    function onHold(click as WatchUi.ClickEvent) as Boolean {\n        return true;', '    function onHold(click as WatchUi.ClickEvent) as Boolean {\n        Modal.openMenu(_s, System.getTimer());\n        return true;'],
  ['source/MainDelegate.mc', '            startPress(now); // the set starts', '            _enterTaken = false; // the set starts'],
  ['source/Session.mc', 'var ids = MenuModel.items(', 'var ids = MenuModel.itemz('],
  ['source/Session.mc', 'MenuModel.items(isActive(), phase, setsDone > 0, autoPace, paused, recording(),\n            oneTap, stepKey != null && goReps() != null)', 'MenuModel.items(isActive(), phase, setsDone > 0, autoPace, paused, recording(),\n            oneTap)'],
  ['source/Session.mc', 'var ids = MenuModel.items(isActive(), phase, setsDone > 0, autoPace, paused, recording(),\n            oneTap, stepKey != null && goReps() != null);\n        for (var i = 0; i < ids.size(); i++) {\n            menu.addItem(menuItem(ids[i]));\n        }', 'menu.addItem(new WatchUi.MenuItem(txt.exitApp, null, :exitApp, null));'],
  ['source/Menus.mc', 'MenuModel.I_EXIT_REC', 'MenuModel.I_EXIT_RECC'],
  ['source/MainView.mc', 'Ui.menuSign(dc, sign, signColor);', 'Ui.menuSign(dc, signColor);'],
  ['source/MainView.mc', 'Ui.flow(dc, y(0.53), row, _hN, _hU, _hU, _r, _rtl)', 'Ui.flow(dc, y(0.53), row, _hN, _hU, _hU, _r)'],
  ['resources-heb/strings/strings.xml', '<string id="StartEndSet">סיום סט</string>', '<string id="StartEndSet">סיום הסט הנוכחי</string>'],
  ['resources/strings/strings.xml', '<string id="KeysNote">Presses act at once</string>', ''],
  // Sync v4: the pure modules (their tests and the pure-module rules)
  ['source/Clock.mc', 'return (a - a % b) / b;', 'return a / b;'],
  ['source/Clock.mc', 'gap > JUMP_MS || gap < -JUMP_MS', 'gap > JUMP_MS'],
  ['source/Sync.mc', 'const CAP = 16;', 'const CAP = 17;'],
  ['source/Sync.mc', 'Clock.pressTime(c, e[E_PL])', 'Clock.presTime(c, e[E_PL])'],
  ['source/Cycle.mc', 'pn - ps < DONE_GUARD_MS', 'pn - ps <= DONE_GUARD_MS'],
  ['source/Cycle.mc', 'Sync.C_LOG', 'Sync.C_LOGG'],
  ['source/Cycle.mc', 'gn != null && gn > 0', 'd.hasKey("gn") && gn > 0'],
  ['source/Cycle.mc', 'return s["k"] == 1 ? s : done(s, pt, v);', 'return done(s, pt, v);'],
  ['source/Cycle.mc', '(sa != sb && sa != -1 && sb != -1)', '(sa != sb)'],
  // Link and Session run as JavaScript (tools/link.test.mjs, session.test.mjs): a broken
  // press rule must fail check.mjs too (D38).
  ['source/Link.mc', 'const LOG_GAP_MS = 2200;', 'const LOG_GAP_MS = 200;'],
  ['source/Session.mc', 'const SET_GUARD_MS = 3000;', 'const SET_GUARD_MS = 2000;'],
  // Sync v4 on the watch (design §6, §8): the messages, the link's slot, the session's path
  // (session.test.mjs, link.test.mjs and the fixture's watch cases, watch-cases.test.mjs).
  ['source/Protocol.mc', 'const APP_LEVEL = 4;', 'const APP_LEVEL = 3;'],
  ['source/Protocol.mc', '"pause", "resume", "hold"', '"resume", "pause", "hold"'],
  ['source/Protocol.mc', 'X_NAMES = ["", "l", "s", "w", "r"]', 'X_NAMES = ["", "s", "l", "w", "r"]'],
  ['source/Clock.mc', 'return pt == -1 ? -2 : pt;', 'return pt < 0 ? 0 : pt;'],
  ['source/Cycle.mc', '        if (nr != null) {\n            o["r"] = nr;\n        }', '        o["r"] = nr;'],
  ['source/Link.mc', 'var cycle = isCycle(head) && !isV4(head);', 'var cycle = isCycle(head);'],
  ['source/Link.mc', '            stamp(head, now);\n', ''],
  ['source/Link.mc', 'stamp(msg, _sentAt);', ''],
  ['source/Link.mc', 'for (var i = _busy && _aux == null ? 1 : 0; i < n; i++) {', 'for (var i = n; i < n; i++) {'],
  ['source/Link.mc', '|| Proto.isCmd(m, "end") || isV4(m);', '|| Proto.isCmd(m, "end");'],
  ['source/Recorder.mc', '|| _flightTo >= 0 || _link.cmdWaits', '|| _flightTo >= 0'],
  ['source/Session.mc', 'const SYNC_LATE_MS = 5000;', 'const SYNC_LATE_MS = 6000;'],
  ['source/Session.mc', 'if (Proto.num(d["cy"], 0) >= 1) {', 'if (Proto.num(d["cy"], 0) > 1) {'],
  ['source/Session.mc', 'if (tp != null && !Sync.fresh(_sync, tp)) {', 'if (tp == null) {'],
  ['source/Session.mc', 'var echo = aw == _ws && d["tw"]', 'var echo = d["tw"]'],
  ['source/Session.mc', 'var g = Cycle.guard(_disp, c, pn, Sync.undoBusy(_sync, now));', 'var g = Cycle.G_OK;'],
  ['source/Session.mc', '_disp = Cycle.replay(base, _pend);', '_disp = base;'],
  ['source/Session.mc', '} else if (acked && hadState && Cycle.moved(before, _disp)) {', '} else if (hadState && Cycle.moved(before, _disp)) {'],
  ['source/Session.mc', 'if (!sid.equals(_sid)) {', 'if (false) {'],
  ['source/Session.mc', '_link.cmdWaits = _v4 && syncBusy(now);', '_link.cmdWaits = false;'],
  ['source/Session.mc', 'if ((_v4 || _restored) && _pend.size() > 0) {', 'if (false) {'],
  // Review of lane W2b: a restarted phone, a second restart, the gate, End workout, the degraded
  // REST, a malformed state.
  ['source/Session.mc', 'if ((_v4 || _restored) && _pend.size() > 0) {', 'if (_v4 && _pend.size() > 0) {'],
  ['source/Session.mc', 'if (_pend.size() > 0 && now - at < LEGACY_WAIT_MS) {', 'if (false) {'],
  ['source/Session.mc', 'if (_pend.size() > 0 && now - at < LEGACY_WAIT_MS) {', 'if (_pend.size() > 0) {'],
  ['source/Session.mc', '        _noCyAt = null;\n        var ts', '        var ts'],
  ['source/Session.mc', '            syncSave();\n            hello(now);', '            syncSave();'],
  ['source/Session.mc', 'if (_v4 && _pend.size() > 0) {', 'if (false) {'],
  ['source/Session.mc', 'if (_endQ > 0 && (_pend.size() == 0 || _pend[0][Sync.E_Q] > _endQ)) {', 'if (false) {'],
  // The radio simulation (src/features/focus/watchCycle.sim.test.ts): restarts, stale states,
  // the clock's bounds, the link's slot.
  ['source/Session.mc', '} else if (acked && hadState && Cycle.moved(before, _disp)) {', '} else if (acked && Cycle.moved(before, _disp)) {'],
  ['source/Session.mc', 'if (hasState && ts0 <= _lastTs && _lastTs - ts0 <= 3600) {', 'if (false) {'],
  ['source/Session.mc', '                syncSave(); // with a press made while `bye` went out\n', ''],
  ['source/Session.mc', '        syncSave();\n        syncSaveTp();\n        keepLast();', '        syncSave();\n        keepLast();'],
  ['source/Session.mc', '        _sync[Sync.S_LAST_TP] = tp;\n', ''],
  ['source/Session.mc', '                if (!_restored) {\n                    _sid = st[0] as String;\n                }\n', ''],
  ['source/Session.mc', '        Sync.restored(_sync, _pend, now);\n', ''],
  ['source/Session.mc', 'Proto.cmdV4(_ws, rev, _sid, _pend, Clock.tight(_clock))', 'Proto.cmdV4(_ws, rev, _sid, _pend, true)'],
  ['source/Protocol.mc', 'exact ? e[4] : -1', 'e[4]'],
  ['source/Sync.mc', 'if (all || e[E_PT] == -1 || e[E_Q] >= fromQ) {', 'if (e[E_PT] == -1 || e[E_Q] >= fromQ) {'],
  ['source/Sync.mc', 'if (all || e[E_PT] == -1 || e[E_Q] >= fromQ) {', 'if (all || e[E_PT] == -1) {'],
  ['source/Clock.mc', 'c[U] - c[L] <= SPREAD_MS', 'c[U] - c[L] < SPREAD_MS'],
  ['source/Link.mc', '        } else if (isV4(head) && newerV4()) {', '        } else if (false) {'],
  ['source/Session.mc', '            _endQ = 0; // End workout was for that plan', ''],
  ['source/Session.mc', '            if (_endQ > 0) {\n                _endQ = 0; // the phone lost', '            if (false) {\n                _endQ = 0; // the phone lost'],
  ['source/Session.mc', 'if (sk < 0 && c != Sync.C_START && c != Sync.C_LOG && (c != Sync.C_UNDO || phase != Proto.PH_DONE)) {', 'if (false) {'],
  ['source/Session.mc', 'if (sk < 0 && c != Sync.C_START && c != Sync.C_LOG && (c != Sync.C_UNDO || phase != Proto.PH_DONE)) {', 'if (sk < 0 && c != Sync.C_START && c != Sync.C_LOG) {'],
  ['source/Session.mc', 'if (sk < 0 && c != Sync.C_START && c != Sync.C_LOG && (c != Sync.C_UNDO || phase != Proto.PH_DONE)) {', 'if (sk < 0 && c != Sync.C_START && (c != Sync.C_UNDO || phase != Proto.PH_DONE)) {'],
  ['source/Session.mc', '} else if (k.equals("ex") || k.equals("w") || k.equals("nx") || k.equals("mm")) {', '} else {'],
  ['source/Session.mc', 'if (k.equals("nn")) {', 'if (true) {'],
  ['source/Session.mc', 'undoV4(Sync.X_STARTED, now);', 'undoV4(Sync.X_LOGGED, now);'],
  ['source/Session.mc', 'Proto.cmdSk("start", null, rev, sk != null ? sk : -1)', 'Proto.cmdSk("start", null, rev, sk)'],
  ['source/Session.mc', 'if (now - _edgeAt >= EDGE_WAIT_MS && _edgeSent != key) {', 'if (now - _edgeAt >= EDGE_WAIT_MS) {'],
  ['source/Session.mc', '        if (Sync.due(_sync, _pend, now)) {\n            sendV4(now, false);\n        }\n', ''],
  // Tennis: the scoring engine and the key map (tennis design §3, §2.2)
  ['source/Tennis.mc', 'return (k + 1) % 4 < 2 ? st[S_TBF] : 1 - st[S_TBF];', 'return k % 2 == 0 ? st[S_TBF] : 1 - st[S_TBF];'],
  ['source/Tennis.mc', 'if (pw >= target && pw - pl >= 2) {', 'if (pw >= target) {'],
  ['source/Tennis.mc', 'var target = st[S_TB] == TB_10 ? 10 : 7;', 'var target = 7;'],
  ['source/Tennis.mc', 'var won = fmt[F_AD] != 0 ? (pw >= 4 && pw - pl >= 2) : pw >= 4;', 'var won = pw >= 4 && pw - pl >= 2;'],
  ['source/Tennis.mc', 'if (gw >= 6 && gw - gl >= 2) {', 'if (gw >= 6 && gw - gl >= 1) {'],
  ['source/Tennis.mc', 'if (total > 1) {', 'if (total > 0) {'],
  ['source/Tennis.mc', 'st[S_SRV] = 1 - st[S_TBF];', 'st[S_SRV] = st[S_TBF];'],
  ['source/Tennis.mc', 'st[S_TBF] = st[S_SRV];\n            ev = ev | E_MTB;', 'st[S_TBF] = 1 - st[S_SRV];\n            ev = ev | E_MTB;'],
  ['source/Tennis.mc', 'return (pw + pl) % 6 == 0 ? (E_POINT | E_ENDS) : E_POINT;', 'return (pw + pl) % 4 == 0 ? (E_POINT | E_ENDS) : E_POINT;'],
  ['source/Tennis.mc', 'st[S_CK] = st[S_N];', 'st[S_CK] = st[S_N] - 1;'],
  ['source/Tennis.mc', 'p = (p - d) / 4;', 'p = (p - d) / 3;'],
  ['source/TennisMap.mc', 'return wrist == W_RIGHT ? (key + 2) % 4 : key;', 'return key;'],
  ['source/TennisMap.mc', 'return held ? A_MENU : A_KEYMAP;', 'return A_MENU;'],
  ['source/TennisMap.mc', 'if (ks[KS_DOWN + logical(K_BACK, wrist)] != 0 || now - ks[KS_BACK_AT] < BEND_MS) {', 'if (now - ks[KS_BACK_AT] < BEND_MS) {'],
  ['source/TennisMap.mc', 'return undone != 0 ? A_BEND : A_NOPE;', 'return A_BEND;'],
  ['source/TennisMap.mc', 'ks[KS_HOLD + b] = 0;', ''],
  ['source/TennisMap.mc', 'if (ks[KS_SEEN + key] != 0 || now - ks[KS_ENTER] < ENTRY_MS || ks[KS_LEAVE] != 0) {', 'if (ks[KS_SEEN + key] != 0 || ks[KS_LEAVE] != 0) {'],
  ['source/TennisMap.mc', '|| (since >= LEAVE_MS && !anyDown(ks))) {', '|| since >= LEAVE_MS) {'],
  // Tennis wired in (T-W2b): the delegate rule, the frozen FIT ids, the recorder's one stop
  ['source/TennisDelegate.mc', '            TennisRun.release(k);\n        }\n        return false;', '            TennisRun.press(k);\n        }\n        return false;'],
  ['source/Recorder.mc', 'const F_TN_FORMAT = 36;', 'const F_TN_FORMAT = 37;'],
  ['source/Recorder.mc', '        _session = null;\n            var res = close(s, save, partial);', '        _session = null;\n            s.stop();\n            var res = close(s, save, partial);'],
  ['source/Recorder.mc', 'ok = tryCreate(Activity.SPORT_TENNIS, Activity.SUB_SPORT_GENERIC, 8, 0, true);', 'ok = tryCreate(Activity.SPORT_TENIS, Activity.SUB_SPORT_GENERIC, 8, 0, true);'],
  ['source/Recorder.mc', 'const MATCH_NAME = "Spotter Tennis";', 'const MATCH_NAME = "Spotter טניס";'],
  ['source/Session.mc', '        TennisRun.onPhone(data); // tk', '        // tk'],
  ['source/Session.mc', '        TennisRun.appStopping();\n        _rec.appStopping();\n        _reps.end();\n        syncSave();', '        _rec.appStopping();\n        _reps.end();\n        syncSave();'],
  ['source/Session.mc', '        if (TennisRun.onTop()) {\n            m.put("tn", 1);\n        }', ''],
  ['source/TennisRun.mc', '        d.put("ws", link.ws);', ''],
  ['source/TennisRun.mc', '        return _parts.size() < PARTS_MAX && Time.now().value() - _a <= SPAN_MAX_S - PART_MAX_S;', '        return true;'],
  ['source/TennisRun.mc', '            rec().ack(m, Proto.num(tk[2], -1), Proto.num(tk[3], -1));', ''],
  // The watch's words in the phone's language (`lg`): the tables, the French typography and
  // fonts, the language kept and rebuilt, the fonts' fallback (tools/lang.test.mjs).
  ['resources/txt/txt-fr.json', '"Rest": "Repos"', '"Rest": "Repo"'],
  ['source/Txt.mc', 'd["Rest"]', 'd["Rests"]'],
  ['resources-fre/strings/strings.xml', "<string id=\"ExitApp\">Quitter l'app</string>", '<string id="ExitApp">Quitter l\u2019app</string>'],
  ['resources-fre/strings/tennis.xml', '<string id="TnTitle">Tennis</string>', '<string id="TnTitle">\u00abTennis\u00bb</string>'],
  ['resources-fre/strings/tennis.xml', '<string id="TnTitle">Tennis</string>', '<string id="TnTitle">Tennis \u2605</string>'],
  ['resources-fre/strings/tennis.xml', 'Qui sert\u00a0?', 'Qui sert\u202f?'],
  ['resources-fre/strings/strings.xml', 'Tenir\u00a0: menu', 'Tenir : menu'],
  ['resources-fre/strings/strings.xml', '<string id="NotNow">Pas maintenant</string>', '<string id="NotNow">Pas\u00a0maintenant</string>'],
  ['resources-fre/strings/strings.xml', '<string id="NotNow">Pas maintenant</string>', ''],
  ['resources-fre/strings/strings.xml', '<string id="SetDoneFmt">S\u00e9rie # termin\u00e9e</string>', '<string id="SetDoneFmt">S\u00e9rie termin\u00e9e</string>'],
  ['resources-fre/strings/strings.xml', '<string id="LangCode">fr</string>', '<string id="LangCode">en</string>'],
  ['resources-fre/strings/strings.xml', '<string id="Resume">Reprise</string>', '<string id="Resume">Reprendre</string>'],
  ['manifest.xml', '<iq:language>fre</iq:language>', ''],
  ['monkey.jungle', 'base.lang.fre = resources-fre', ''],
  ['source/Session.mc', '            useLang(lg);\n', ''],
  ['source/Txt.mc', 'Application.Storage.setValue("lg", lg);', ''],
  ['source/Txt.mc', ' || sl == System.LANGUAGE_VIE', ''],
  ['source/TennisRun.mc', 'if (t == null || !t.lang.equals(Words.code)) {', 'if (t == null) {'],
  // The rep counter (D71): the counting, the count logged, the sensor only while a set runs
  ['source/RepCount.mc', 'ok[i] = sw[i] >= lo && sw[i] <= HI * med;', 'ok[i] = sw[i] >= 2.0 * H_MIN;'],
  ['source/RepCount.mc', 'while (first >= 0 && first < last && sw[first] > endHi) {', 'while (false) {'],
  ['source/RepSensor.mc', 'if (max > 0 && max < hz) {', 'if (false) {'],
  ['source/Cycle.mc', '        if (v > 0 && w["k"] != 1) {\n            o["r"] = v;\n        }\n', ''],
  ['source/Cycle.mc', '"nd", "mv"] as Array<String>;', '"nd"] as Array<String>;'],
  ['source/Session.mc', 'var counted = phase == Proto.PH_WORKING ? repSuggest() : 0;', 'var counted = 0;'],
  ['source/Session.mc', '_repOk = sk >= 0 && elapsedMs(now) <= REP_LATE_MS && _reps.begin(mv);', '_repOk = sk >= 0 && _reps.begin(mv);'],
  ['source/Session.mc', '        _reps.end();\n        syncSave();', '        syncSave();'],
  // Resources, manifest, brackets
  ['resources-heb/strings/strings.xml', '<string id="SecsUnit">', '<string id="SecUnit">'],
  // The bidi lint (redesign spec §8.5): a sign at the end, a digit at the start, an unknown set
  // number that leaves a stray space, a Latin word.
  ['resources-heb/strings/strings.xml', '<string id="ConfirmEnd">לסיים ולשמור את האימון</string>', '<string id="ConfirmEnd">לסיים ולשמור את האימון?</string>'],
  ['resources-heb/strings/strings.xml', '<string id="KeyMore10">עוד 10 שניות</string>', '<string id="KeyMore10">10 שניות עוד</string>'],
  ['resources-heb/strings/strings.xml', '<string id="StartSetFmt">התחלת סט #</string>', '<string id="StartSetFmt">התחלת סט  #</string>'],
  ['resources-heb/strings/strings.xml', '<string id="UndoHint">ביטול סט: בתפריט</string>', '<string id="UndoHint">ביטול: החזקת BACK</string>'],
  ['manifest.xml', 'd486cfd7-3e24-43ad-9edf-33c6edf910d5', 'd486cfd7-3e24-43ad-9edf-33c6edf910d6'],
  ['source/Protocol.mc', 'return PH_IDLE;\n    }', 'return PH_IDLE;\n'],
]

function copyApp() {
  const root = mkdtempSync(join(tmpdir(), 'forma-garmin-check-'))
  cpSync(GARMIN, join(root, 'garmin'), { recursive: true })
  mkdirSync(join(root, 'src/native'), { recursive: true })
  mkdirSync(join(root, 'docs'), { recursive: true })
  cpSync(join(APP, 'src/native/workoutSession.ts'), join(root, 'src/native/workoutSession.ts'))
  cpSync(join(APP, 'docs/V2-CONTRACTS.md'), join(root, 'docs/V2-CONTRACTS.md'))
  // The shared fixture's watch cases (tools/watch-cases.test.mjs).
  mkdirSync(join(root, 'src/features/focus/__fixtures__'), { recursive: true })
  cpSync(join(APP, 'src/features/focus/__fixtures__/liveView.json'), join(root, 'src/features/focus/__fixtures__/liveView.json'))
  return root
}

function check(root) {
  // A smaller tennis fuzz per mutation (tools/tennis.test.mjs); the plain check runs all 2,000 matches.
  const r = spawnSync(process.execPath, [join(root, 'garmin/tools/check.mjs')], { encoding: 'utf8', env: { ...process.env, TENNIS_FUZZ_MATCHES: '300' } })
  const first = (r.stderr.split('\n').find((l) => l.includes('✗')) || '').trim()
  return { ok: r.status === 0, first }
}

let failed = false
const base = copyApp()
try {
  if (!check(base).ok) {
    console.error('the unmutated copy fails the check: fix that first')
    process.exit(1)
  }
} finally {
  rmSync(base, { recursive: true, force: true })
}

for (const [file, from, to] of MUTATIONS) {
  const root = copyApp()
  try {
    const path = join(root, 'garmin', file)
    const text = readFileSync(path, 'utf8')
    if (!text.includes(from)) {
      console.error(`SETUP: "${from}" not found in ${file} (update the mutation)`)
      failed = true
      continue
    }
    writeFileSync(path, text.replace(from, to))
    // A strings XML changed: the tables follow it (tools/gen-txt.mjs), so the rule the mutation
    // is about catches it, not the stale-table rule. A gen-txt that fails is left to the check.
    if (/^resources[^/]*\/strings\//.test(file)) spawnSync(process.execPath, [join(root, 'garmin/tools/gen-txt.mjs')], { encoding: 'utf8' })
    const { ok, first } = check(root)
    if (ok) {
      console.error(`MISSED  ${file}: ${JSON.stringify(from)} -> ${JSON.stringify(to)}`)
      failed = true
    } else {
      console.log(`caught  ${file}: ${JSON.stringify(to)}  ${first}`)
    }
  } finally {
    rmSync(root, { recursive: true, force: true })
  }
}
console.log(failed ? '\nsome mutations were missed' : `\nall ${MUTATIONS.length} mutations caught`)
process.exit(failed ? 1 : 0)
