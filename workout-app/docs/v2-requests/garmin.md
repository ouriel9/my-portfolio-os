# GARMIN → requests to other roles

From the Connect IQ watch app (`garmin/`, `docs/GARMIN.md`). Nothing here blocks the watch app.
Each item says what happens without it.

## 1. NATIVE: no mirrored rest-end alert while the watch app is in use (should do)

**What.** When the Forma watch app is running, the rest end reaches the wrist twice: the watch
app buzzes when its own count crosses zero, and Garmin Connect mirrors the phone's rest-end alert
(id 7302, `docs/NATIVE-V2.md` §4) as a smart notification. That second buzz comes with a popup
that covers the watch app until it is dismissed, at the moment the next set starts.

**Where.** `android/app/src/main/java/app/forma/training/WorkoutSession.java` (where the 7302
alert is posted) and `GarminLink.java` (which knows when the watch app last talked to the phone).

**Proposal.**
- `GarminLink` exposes `boolean watchAppActive()`: true when a `hello` or `cmd` from the watch app
  arrived in the last 90 s, or a `sendMessage` to a connected device succeeded in the last 90 s
  (the phone sends every 30 s, and the watch says hello on start and every 15 s while it hears
  nothing).
- When it is true, post the 7302 alert with `setLocalOnly(true)` (marks it "do not bridge to
  other devices") on the quiet channel (`forma_workout_rest_quiet`). The phone still shows it;
  the watch app is the alert on the wrist.

Whether Garmin Connect honours the local-only flag is not verified. If it does not, the fallback
is the one already in `docs/GARMIN.md`: turn Forma off in Garmin Connect's notification settings.

**Without it.** Two buzzes and a notification popup on the watch at each rest end, unless the
owner turns Forma notifications off in Garmin Connect.

## 2. FOCUS (Settings): the watch app is sideloaded, not in the Connect IQ store (nice to have)

**What.** In the `app-missing` state, Settings offers "Open the watch app in Connect IQ" /
"Install or update Forma on the watch" (`src/features/settings/watchStrings.ts`, `openWatchApp`,
`openWatchAppHelp`). The watch app is not published in the Connect IQ store; it is installed by
copying `forma.prg` to `GARMIN/APPS` (`docs/GARMIN.md`). `openStore(appId)` therefore opens a
store page that does not exist.

**Proposal.** Change the help text, keeping the button (Garmin Connect is still useful to check
the watch is paired):
- en `openWatchAppHelp`: "Not in the store: copy forma.prg from the build to GARMIN/APPS on the
  watch over USB (docs/GARMIN.md)."
- he `openWatchAppHelp`: "לא בחנות: העתקת forma.prg מהבנייה לתיקייה GARMIN/APPS בשעון דרך USB
  (docs/GARMIN.md)."

**Without it.** The button opens Garmin Connect on a missing store page; the guide still explains
the sideload.
