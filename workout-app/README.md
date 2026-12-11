# Spotter

אפליקציה לתיעוד אימוני כוח, עם מצב מיקוד לאימון עצמו והדגמה תלת־ממדית לכל תרגיל.
**Spotter** is a strength-training log with a focus mode for the live workout and a rotatable 3D technique demo for every exercise.

השם הקודם של האפליקציה היה Forma. המזהים הפנימיים לא השתנו, ולכן גיבויים של Forma משוחזרים ב־Spotter כרגיל. ההתקנה הראשונה מעל Forma דורשת גיבוי, הסרה, התקנה ושחזור (פירוט בהמשך).
Formerly called Forma. The ids an installed app and its data depend on keep the old name on purpose: the Android application id `app.forma.training`, the IndexedDB database `forma`, the `forma.*` storage keys, the notification channel ids, and the backup format id `forma-backup`; the watch app keeps its app id too. So old backups restore as they are, and an APK signed with the same key installs over the old app and keeps everything. An APK signed with a different key cannot install over it: that takes backup, uninstall, install, restore. Since D18 every build (debug and release) is signed with the permanent key in `android/signing/`, so each new build updates in place.

---

## בעברית: התקנה ושימוש

### התקנה על אנדרואיד (APK)
**הקובץ:** `Spotter.apk` מגיע בטלגרם. אפשר גם להוריד מ־GitHub: **Actions** ← **Spotter Android APK** ← הריצה האחרונה עם וי ירוק ← **Artifacts** ← `spotter-release-…` (חתומה) או `spotter-debug-…`. זה קובץ zip עם ה־APK בתוכו.

**התקנה ראשונה, מעל Forma.** האפליקציה הקודמת נחתמה במפתח אחר, ולכן אי אפשר להתקין את Spotter מעליה. הסרת אפליקציה מוחקת את הנתונים שלה בטלפון, ולכן הגיבוי קודם לכול:
1. ב־Forma: הגדרות ← נתונים ← ייצוא גיבוי ← שמירת הקובץ (למשל בהורדות או בענן).
2. הסרת Forma מהטלפון.
3. פתיחת `Spotter.apk` ואישור „התקנה ממקורות לא ידועים”.
4. ב־Spotter: הגדרות ← נתונים ← ייבוא גיבוי ← הקובץ משלב 1 (השם שלו `forma-backup-….json`, וזה בסדר).

**עדכונים בהמשך.** כל הגרסאות נחתמות עכשיו במפתח קבוע אחד. אחרי שמותקנת גרסה שנחתמה בו, כל גרסה חדשה מותקנת מעליה בלי הסרה, וכל הנתונים נשארים. גרסה שנחתמה במפתח זמני (בניות לפני המפתח הקבוע) צריכה את ארבעת השלבים פעם אחת אחרונה.

**אחרי ההתקנה:**
- בפעם הראשונה שטיימר המנוחה רץ, האפליקציה מבקשת הרשאת התראות. צריך לאשר: בלי ההרשאה אין התראה במסך הנעילה ואין התראה בסוף המנוחה.
- מומלץ: בהגדרות הטלפון, סוללה ← Spotter ← „ללא הגבלה”. זה מונע מטלפונים של Samsung ו־Xiaomi לעצור את הטיימר ברקע.

### מה יש באפליקציה
- **מצב מיקוד.** התחלת אימון פותחת מסך של סט אחד בכל פעם: התרגיל, „סט 2 מתוך 4”, היעד ומה בוצע בפעם הקודמת. הכפתור הגדול מתחיל סט, ולחיצה נוספת רושמת אותו ומפעילה את טיימר המנוחה. במנוחה אפשר לתקן חזרות ומשקל, והסט הבא כבר מוצג. „ביטול” מחזיר לחיצה בטעות, ו„פרטים” פותח את הדגשים, ההכנה והסטים שנרשמו. היומן המלא (כל התרגילים בדף אחד) זמין מהתפריט, ובהגדרות ← רישום ← מסך האימון בוחרים מה נפתח בהתחלה. כברירת מחדל המסך נשאר דולק במהלך האימון.
- **ימים קבועים ותזכורות.** בעריכת תוכנית, תחת „ימי אימון”, אפשר לעבור מ„סבב” ל„ימים קבועים”: אימון או מנוחה לכל יום בשבוע, עם מילוי מהיר. לשונית האימון מציגה את השבוע ואת האימון של היום, וביום מנוחה אפשר „להתאמן בכל זאת”. „תזכורת בימי אימון” שולחת התראה בשעה שנבחרה (באנדרואיד, לתוכנית הפעילה).
- **הכנת התרגיל.** בדף של כל תרגיל יש כרטיס הכנה: גובה הפולי ביחס לגוף, עמידה, מיקום והגדרות מכונה. ב„המספרים שלי” שומרים את המספרים של חדר הכושר (למשל „גובה פולי: 14”, „מושב: 3”), והם מוצגים גם במצב מיקוד לפני התרגיל.
- **דגשי טכניקה.** לכל תרגיל בספרייה רשימת דגשים קצרים. סימן „?” ליד דגש פותח הסבר מלא, ולפעמים גם תרשים או תמונה מההדגמה.
- **התראה במסך הנעילה.** בזמן אימון מוצגת התראה קבועה עם התרגיל, הסט, זמן הסט או הספירה לאחור של המנוחה, והסט הבא. הכפתורים בה משתנים לפי השלב: „סיום סט”, ובמנוחה „התחלת סט”, „‎+30” ו„דילוג”. בסוף המנוחה מגיעה התראה נפרדת עם צליל ורטט. בהגדרות ← טיימר מנוחה ← התראה בסוף המנוחה בוחרים: „לפי מצב הטלפון”, „צלצול גם במצב שקט” או „רטט בלבד”.
- **כפתורי המוזיקה.** אפשרות שכבויה כברירת מחדל: הגדרות ← שעון ושליטה ← שליטה מכפתורי המוזיקה. הפעלה והשהיה בשעון, באוזניות או במסך הנעילה מתחילות ומסיימות סט, ו„הבא” מסיים את המנוחה. בזמן אימון הכפתורים האלה לא שולטים במוזיקה.
- **שעון Garmin.** אפליקציית שעון ל־Epix Pro שמציגה את האימון ושולטת בו (התחלת סט, סיום סט, תיקון חזרות, רטט בסוף המנוחה). התקנה ושימוש: [docs/GARMIN.md](docs/GARMIN.md).
- **רישום מהיר ביומן המלא.** ליד כל סט מוצג מה בוצע בפעם הקודמת, והקשה על ✓ רושמת אותו שוב. טיימר המנוחה מתחיל לבד, עם כפתורי ‎−15, ‎+15 ודילוג.
- **תלת־ממד לכל תרגיל.** אפשר לסובב לכל זווית, להאט ולבחור זוויות קבועות. השרירים העובדים מודגשים, ולצד ההדגמה יש הוראות וטעויות נפוצות.
- **התקדמות.** גרף לכל תרגיל (1RM משוער, משקל מקסימלי, נפח, חזרות), שיאים אישיים, היסטוריה בלוח שנה, סטים שבועיים לפי שריר ומשקל גוף. הערכת קלוריות לכל אימון לפי שיטת MET, עם טווח דיוק.
- **כלים.** מחשבון פלטות עם תרשים של המוט, מחשבון 1RM וסטים של חימום.
- **עריכה מלאה.** אפשר לערוך תוכניות, אימונים מהעבר וסטים, וליצור תרגילים חדשים. התוכנית האישית (A ו־B) טעונה מראש.

### גיבוי
- כל הנתונים נשמרים רק בטלפון, בלי חשבון ובלי שרת. הסרת האפליקציה מוחקת אותם, ולכן כדאי לייצא גיבוי מדי פעם ולשמור אותו מחוץ לטלפון.
- **ייצוא:** הגדרות ← נתונים ← ייצוא גיבוי. אפשר לשמור קובץ (`spotter-backup-….json`), לשתף או להעתיק כטקסט.
- **שחזור:** הגדרות ← נתונים ← ייבוא גיבוי (או „ייבוא מטקסט”). השחזור מחליף את כל הנתונים שבטלפון, ואפשר לבטל אותו מההודעה שמופיעה מיד אחריו.
- הגיבוי כולל את האימונים, התוכניות והימים הקבועים, „המספרים שלי”, ההגדרות ומצב ההתראה בסוף המנוחה. גיבויים ישנים של Forma (`forma-backup-….json`) משוחזרים כרגיל.
- ייצוא סטים ל־CSV (לגיליון אלקטרוני) נמצא באותו מקום.

---

## English: development

### Stack
React 19 · TypeScript · Vite 8 · Tailwind 4 · Base UI · Motion · Dexie (IndexedDB) · three.js / react-three-fiber (procedural mannequin) · Capacitor 8 (Android) · Vitest · Playwright.

### Commands
```bash
npm ci
npm run dev          # http://localhost:5173
npm test             # unit tests (vitest)
npm run e2e          # end-to-end tests (playwright: builds + previews)
npm run build        # type-check + production build → dist/
npx cap sync android # copy the web build into the Android project
```
APKs are built in CI by `.github/workflows/forma-android.yml` (at the repo root). Every push touching `workout-app/` builds a debug APK artifact, signed with the permanent key in `android/signing/` (D18). Commits whose message contains `[skip ci]` are skipped. A signed release APK is built when the `ANDROID_KEYSTORE_BASE64` and `ANDROID_KEYSTORE_PASSWORD` secrets exist (optional `ANDROID_KEY_ALIAS`, default `spotter`; optional `ANDROID_KEY_PASSWORD`, default the keystore password). Create a PKCS12 keystore with `keytool -genkeypair -v -storetype PKCS12 -keystore spotter-release.p12 -alias spotter -keyalg RSA -keysize 2048 -validity 10000` and store `base64 -w0 spotter-release.p12` as `ANDROID_KEYSTORE_BASE64`. Keep the file: every later APK must be signed with it to install over the previous one.

### Project map
| Path | What |
|---|---|
| `src/core/` | Domain types, Dexie schema, `repo.ts` (all writes), pure logic: e1RM, progression, plates, warm-ups, PRs, volume, energy. Unit tested. |
| `src/data/` | Exercise library: bilingual coaching content (generated from `docs/research/exercises-*.json` by `scripts/build-exercises.mjs`) plus curated meta and program templates. |
| `src/ui/` | Design system. Read `src/ui/README.md` before writing UI. |
| `src/app/` | Shell, router, overlays and back button, settings, seeding, shared live-data hooks. |
| `src/features/*` | Feature modules: home, focus (focus mode: `machine.ts` reducer), workout (full log), timer, schedule (fixed days, reminders), programs, progress, history, exercises, settings, tools, onboarding. |
| `src/demo3d/` | 3D engine: rig with two-bone IK, muscle overlays, equipment kit, 44 exercise clips, `DemoCanvas`. Read `src/demo3d/CLIPS.md`. |
| `src/native/` | Capacitor bridges: rest-timer plugin, workout session (notification, music buttons, Garmin link), reminders, backup file saving, haptics, keep-awake. |
| `android/` | Capacitor Android project, with the `RestTimer`, `WorkoutSession` (foreground notification, MediaSession, Garmin companion) and `BackupFile` plugins in `app/src/main/java/app/forma/training/`. |
| `garmin/` | Connect IQ watch app (Monkey C). Owner guide: `docs/GARMIN.md`; static checks: `node garmin/tools/check.mjs`. |
| `docs/` | `PROMPT.md`, `RESEARCH.md` + `research/`, `PLAN.md`, `DECISIONS.md`; v2: `V2-SPEC.md`, `V2-CONTRACTS.md`, `NATIVE-V2.md`, `GARMIN.md`, `V2-QA-REPORT.md`. |

### 3D tooling
```bash
node scripts/demo-static.mjs .demo-static 5190 &           # static harness (no HMR)
node scripts/shoot-clips.mjs --url http://localhost:5190 --out .shots bench-press
node scripts/sheet-check.mjs http://localhost:5190 pull-up # does a contact sheet finish?
```

### Data and privacy
Everything lives in IndexedDB on the device. Nothing is sent anywhere, and there are no accounts, analytics or ads. Backups are plain JSON (`Settings → Data`).

### Licences
App code: all rights reserved by the owner. Bundled third-party assets: Noto Sans Hebrew (SIL OFL 1.1), Phosphor Icons (MIT), three.js (MIT), Base UI (MIT). The Android APK also bundles Garmin's Connect IQ Mobile SDK (`com.garmin.connectiq:ciq-companion-app-sdk`), which is not open source: Garmin CONNECT IQ SDK License Agreement. The full list is in the app under Settings → About.
