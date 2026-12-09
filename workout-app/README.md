# Spotter

אפליקציה לתיעוד אימוני כוח עם הדגמה תלת-ממדית לכל תרגיל.
**Spotter** is a strength-training log with a rotatable 3D technique demo for every exercise.

השם הקודם של האפליקציה היה Forma. המזהים הפנימיים לא השתנו, ולכן העדכון מותקן מעל הגרסה הקיימת וכל הנתונים נשארים.
Formerly called Forma. The ids an installed app and its data depend on keep the old name on purpose: the Android application id `app.forma.training`, the IndexedDB database `forma`, the `forma.*` storage keys, the notification channel ids, and the backup format id `forma-backup`; the watch app keeps its app id too. So the renamed app installs over the old one and keeps everything.

---

## בעברית: התקנה ושימוש

### התקנה על אנדרואיד (APK)
1. ב-GitHub נכנסים ל-**Actions** ← **Spotter Android APK** ← הריצה האחרונה שהסתיימה בהצלחה (וי ירוק).
2. בתחתית הדף, תחת **Artifacts**, מורידים את `spotter-debug-…` (קובץ zip עם ה-APK בתוכו).
3. בטלפון: פותחים את ה-zip, לוחצים על הקובץ `app-debug.apk` ומאשרים "התקנה ממקורות לא ידועים".
4. בפעם הראשונה שהטיימר רץ, האפליקציה מבקשת הרשאת התראות. צריך לאשר אותה, כדי שהטיימר יופיע במגירת ההתראות עם ספירה לאחור חיה.
5. מומלץ: הגדרות ← סוללה ← Spotter ← "ללא הגבלה". זה מונע ממכשירי Samsung ו-Xiaomi לעצור את הטיימר.

### מה יש באפליקציה
- **התוכנית שלך טעונה מראש.** A: חזה, יד אחורית, כתפיים ובטן. B: גב, יד קדמית ורגליים. האפליקציה זוכרת איזה אימון הבא בתור, ואפשר גם לבחור ידנית אימון אחר.
- **רישום מהיר.** ליד כל סט מופיע מה עשית בפעם הקודמת, והקשה אחת על ✓ רושמת אותו שוב. לשינוי משקל או חזרות יש מקלדת מספרים עם ‎±2.5.
- **טיימר מנוחה.** מתחיל לבד כשמסיימים סט. ממשיך לרוץ במגירת ההתראות גם כשיוצאים מהאפליקציה, עם כפתורי ‎−15, ‎+15 ודילוג, וצליל ורטט בסיום.
- **תלת-ממד לכל תרגיל.** אפשר לסובב לכל זווית, להאט ולבחור זוויות קבועות. השרירים העובדים מודגשים, ולצד ההדגמה יש הוראות, דגשים וטעויות נפוצות.
- **התקדמות.** גרף לכל תרגיל (1RM משוער, משקל מקסימלי, נפח, חזרות), שיאים אישיים, היסטוריה בלוח שנה, סטים שבועיים לפי שריר ומשקל גוף.
- **הערכת קלוריות לכל אימון.** לפי שיטת MET (עצימות × משקל גוף × זמן), עם טווח דיוק.
- **כלים.** מחשבון פלטות עם תרשים של המוט, מחשבון 1RM, וסטים של חימום.
- **עריכה מלאה.** אפשר לערוך תוכניות, אימונים מהעבר וסטים, וליצור תרגילים משלך. לכל תרגיל אפשר לשמור הערה וכיוון של מכונה (מושב, פין, גובה פולי).
- **עבודה בלי אינטרנט.** כל הנתונים נשמרים רק על המכשיר. יש גיבוי ושחזור לקובץ JSON וייצוא ל-CSV (הגדרות ← נתונים).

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
APKs are built in CI by `.github/workflows/forma-android.yml` (at the repo root). Every push touching `workout-app/` builds a debug APK artifact. Commits whose message contains `[skip ci]` are skipped. A signed release APK is built when the `ANDROID_KEYSTORE_BASE64`, `ANDROID_KEYSTORE_PASSWORD`, `ANDROID_KEY_ALIAS` and `ANDROID_KEY_PASSWORD` secrets exist.

### Project map
| Path | What |
|---|---|
| `src/core/` | Domain types, Dexie schema, `repo.ts` (all writes), pure logic: e1RM, progression, plates, warm-ups, PRs, volume, energy. Unit tested. |
| `src/data/` | Exercise library: bilingual coaching content (generated from `docs/research/exercises-*.json` by `scripts/build-exercises.mjs`) plus curated meta and program templates. |
| `src/ui/` | Design system. Read `src/ui/README.md` before writing UI. |
| `src/app/` | Shell, router, overlays and back button, settings, seeding, shared live-data hooks. |
| `src/features/*` | Feature modules: home, workout, timer, programs, progress, history, exercises, settings, tools, onboarding. |
| `src/demo3d/` | 3D engine: rig with two-bone IK, muscle overlays, equipment kit, 44 exercise clips, `DemoCanvas`. Read `src/demo3d/CLIPS.md`. |
| `src/native/` | Capacitor bridges: rest-timer plugin, haptics, keep-awake. |
| `android/` | Capacitor Android project, with the `RestTimer` plugin in `app/src/main/java/app/forma/training/`. |
| `docs/` | `PROMPT.md`, `RESEARCH.md` + `research/`, `PLAN.md`, `DECISIONS.md`. |

### 3D tooling
```bash
node scripts/demo-static.mjs .demo-static 5190 &           # static harness (no HMR)
node scripts/shoot-clips.mjs --url http://localhost:5190 --out .shots bench-press
node scripts/sheet-check.mjs http://localhost:5190 pull-up # does a contact sheet finish?
```

### Data and privacy
Everything lives in IndexedDB on the device. Nothing is sent anywhere, and there are no accounts, analytics or ads. Backups are plain JSON (`Settings → Data`).

### Licences
App code: all rights reserved by the owner. Bundled third-party assets: Noto Sans Hebrew (SIL OFL 1.1), Phosphor Icons (MIT), three.js (MIT), Base UI (MIT). The full list is in the app under Settings → About.
