# Spotter בשעון Garmin

אפליקציית שעון ל־**Epix Pro (דור 2) 51 מ״מ** (מזהה Connect IQ: `epix2pro51mm`). אותה אפליקציה
נבנית גם לגרסאות 47 מ״מ ו־42 מ״מ. הקוד ב־`workout-app/garmin/`, הפרוטוקול מול הטלפון
ב־`docs/V2-CONTRACTS.md` §7, והסנכרון (sync v4) ב־`docs/V3-CONTRACTS.md` §15.

> English summary at the end.

## מה האפליקציה עושה

הטלפון מנהל את האימון והשעון מציג אותו ושולט בו. השעון לא שומר את האימון: כל לחיצה נשלחת
לטלפון, והטלפון מחזיר את המצב החדש. עם זאת השעון לא מחכה לטלפון: תוצאת הלחיצה מוצגת מיד, באותו
רגע, עם רטט, והמצב מהטלפון רק מאשר אותה (D38). עם טלפון שתומך בסנכרון v4 הטלפון רושם כל לחיצה
פעם אחת בדיוק, בזמן שבו נלחצה (ראו „סנכרון עם הטלפון“ למטה).

| מסך | מה מוצג |
|---|---|
| **אין אימון** | „אפשר להתחיל אימון בטלפון“, או מצב החיבור לטלפון; בתחתית „▶ טניס“ (START פותח משחק טניס, D40) |
| **לפני סט** | התרגיל (מספר מתוך כמה), סט n מתוך N, משקל × חזרות (בלי משקל: „8 חזרות“) |
| **סט פעיל** | שם התרגיל (עד שתי שורות), סט n/N, שעון סט גדול, היעד |
| **מנוחה** | טבעת שמתרוקנת עם הזמן, ספירה לאחור גדולה (בצהוב כשהמנוחה נגמרה והזמן עובר; או ספירה עולה ואורך המנוחה, לפי ההגדרות, D57), חזרות הסט שנרשם (אפשר לתקן), והסט הבא |
| **עכשיו (GO)** | עם טלפון v3: כשהספירה מגיעה ל־0, „עכשיו“ בירוק, התרגיל, „סט 3/4 · 80×8“ (UP / DOWN משנים את החזרות), וכמה זמן עבר מסוף המנוחה |
| **האימון הושלם** | סטים שבוצעו, זמן האימון, ודופק ממוצע וקלוריות כשהם ידועים; בתחתית „✓ סיום ושמירה“ (START פותח את שאלת האישור) |

**בכל מסך רואים מה אפשר לעשות ממנו:**
- **סימן תפריט** (שלושה קווים קצרים) בקצה השמאלי, ליד UP, בכל מסך: לחיצה ארוכה על UP פותחת את
  התפריט, גם כשאין אימון.
- **שורת הפעולה** בתחתית המסך אומרת מה START עושה עכשיו, בצבע של הפעולה, וקשת באותו צבע על המסגרת
  ליד START (במפת לחיצה אחת גם ליד BACK, שעושה אותו דבר): „▶ טניס“ כשאין אימון, „▶ התחלת סט 3“
  (במסך „עכשיו“ בירוק, במנוחה באפור), „✓ סט 3 בוצע“ בסט פעיל (מעומעם בשלוש השניות הראשונות של הסט),
  „✓ סיום ושמירה“ באימון שהושלם, „‖ השהיה“ / „▶ המשך“ בקצב אוטומטי. הטקסט של המסך מתרחק מהסימנים, כך
  שהם לא מסתירים את הספירה.
- **מפת המקשים**: בפעם הראשונה עם טלפון v3 (ופעם אחת נוספת אחרי העדכון של D38) מוצגת לשש שניות
  מפה שבה ליד כל כפתור כתוב מה הוא עושה, ובראש המסך „כל לחיצה פועלת מיד“: לחיצה סוגרת את המפה וגם
  פועלת. מהתפריט („מקשים“) אפשר לפתוח אותה שוב; שם כל כפתור רק סוגר אותה.

בתרגיל בזמן (כמו פלאנק) אין חזרות לתקן: במנוחה אחריו מוצג הזמן שהוחזק („47 שניות“) במקום שורת
החזרות, ו־UP / DOWN לא עושים כלום. במסכי „לפני סט“ ו„סט פעיל“ היעד מופיע בשניות („45 שניות“, או
„‎+10 ק״ג × 45 שניות“), וכך גם בשורת הסט הבא.

- בסוף המנוחה השעון רוטט פעם אחת (וצפצוף כשצלילי השעון פעילים) ומדליק את המסך. כל עוד האפליקציה
  פתוחה בשעון, הטלפון לא מוסיף התראה משלו על סוף המנוחה (היא הייתה מגיעה לשעון פעם שנייה דרך
  Garmin Connect). ההתראה הקבועה של האימון בטלפון עדיין מציגה את זמן החריגה.
- יציאה מהאפליקציה בשעון דרך התפריט („יציאה מהאפליקציה“) מודיעה קודם לטלפון, והטלפון חוזר מיד
  להתריע בעצמו בסוף המנוחה. ביציאה בדרך אחרת (BACK, החלקה מהקצה) השעון מנסה להודיע גם כן; אם
  ההודעה לא הגיעה, מנוחה שמסתיימת עד 75 שניות אחרי היציאה עלולה להסתיים בלי רטט ובלי התראה.
- השעון סופר בעצמו בין הודעות הטלפון, כך שהשעון והספירה לאחור זזים גם כשהחיבור איטי.
- כשהטלפון לא זמין, בראש המסך מופיע באדום „אין חיבור לטלפון“.
- אחרי „בוצע“ המנוחה מוצגת מיד, עם ההודעה „סט 3 בוצע“, הסט הבא והספירה לאחור.
- ביטול שמחזיר מנוחה (למשל אחרי START בטעות) מחזיר גם את הרטט בסוף שלה.
- איך הלחיצות מגיעות לטלפון, ומה קורה כשהחיבור נקטע: „סנכרון עם הטלפון“ למטה.

### העיצוב של המסכים (D45)

מאז העיצוב החדש לכל המסכים, כולל הטניס, שפה חזותית אחת. שורת פעולה אחת בתחתית אומרת מה START
עושה עכשיו, והקשת של START באותו צבע; בטקסט אין שמות של כפתורים. הצבע לפי התפקיד: ירוק להתחלה
ולהצלחה, תכלת למנוחה ולהשהיה, כתום רק לאזהרות, אדום לשגיאות ולפעולות שמוחקות או מבטלות. התפריט
ושאלת האישור מצוירים בידי האפליקציה, במקום התפריט והדיאלוג של המערכת, שלא תורגמו לעברית ונתנו
לנגיעה לבחור: עכשיו נגיעה במסך לא בוחרת ולא מאשרת. בטקסט העברי של השעון שורה לא מתחילה בספרה, לא
נגמרת ב־„?“ או ב־„…“, ואין בה מקף עברי. בצרפתית: רק אותיות שבגופני השעון (Latin-1 ו־œ), גרש ישר,
בלי « », ורווח לא שביר (U+00A0) רק לפני „:“ ו־„?“. `tools/check.mjs` בודק את כל זה. `tools/watch-render.mjs`
מצייר את המסכים בלי סימולטור, בשלושת הגדלים (51, 47 ו־42 מ״מ) ובשלוש השפות (`--lang he,en,fr`).

### כפתורים

עם טלפון v3 (המפה של לחיצה אחת, V3-WORKOUT-UX §2.8, והעיצוב של D45):

| כפתור | פעולה |
|---|---|
| **START** (ימין למעלה) | כשאין אימון: טניס. לפני סט, במנוחה ובמסך „עכשיו“: התחלת הסט. בסט פעיל: הסט בוצע, והמנוחה שאחריו מוצגת מיד (בסט האחרון: האימון הושלם). באימון שהושלם: שאלת האישור „לסיים ולשמור את האימון“. בזמן אימון START פועל ברגע הלחיצה, לא בשחרור (D54) |
| **BACK / LAP** (ימין למטה), לחיצה קצרה | כמו START: התחלה, ואז בוצע (הקצב של Garmin). באימון שהושלם: הרמז „ביטול סט: בתפריט“. כשאין אימון: יציאה מהאפליקציה |
| **UP / DOWN** (שמאל) | במנוחה: חזרות הסט שנרשם; במסך „עכשיו“: חזרות הסט הבא, ‎+1 / ‎−1 |
| **לחיצה ארוכה על UP או על BACK** | התפריט, בכל מסך. השחרור של הלחיצה שפתחה אותו לא משנה חזרות ולא זז בתפריט |

**בתוך התפריט:** UP ו־DOWN עוברים שורה למעלה או למטה, בלי לחזור מהסוף להתחלה (בקצה: טיק,
והבחירה נשארת), כך שלשורה האדומה האחרונה מגיעים רק בכמה לחיצות מכוונות. START בוחר. BACK, קצר או
ארוך, סוגר את התפריט (לא יוצא מהאפליקציה ולא מתחיל סט). נגיעה, החלקה והחזקת UP לא עושות כלום.
אחרי 10 שניות בלי לחיצה התפריט נסגר.

**שאלת אישור** (סיום אימון, יציאה בזמן הקלטה, מחיקת משחק שמור): השאלה עם „?“ בסופה, ומתחתיה מה
יקרה. START מאשר, אבל לא בחצי השנייה הראשונה, כך ש־START כפול באימון שהושלם לא שומר מיד. BACK
(„ביטול“) חוזר לתפריט, או למסך „האימון הושלם“ אם השאלה נפתחה משם. UP ו־DOWN: שלוש רטיטות חלשות.
אחרי 10 שניות בלי לחיצה: חזרה לתפריט.

**הגנה מלחיצה כפולה (D38):** „בוצע“ לא נקלט בשלוש השניות הראשונות של הסט, והתחלה ממנוחה לא
נקלטת בשתי השניות הראשונות אחרי הרישום. לחיצה שלא נקלטה לא משנה דבר ומסומנת בשלוש רטיטות חלשות.
**רטט (D54):** התחלת סט — רטט קצר אחד; סוף סט — שני רטטים קצרים, עם הפסקה ברורה ביניהם. אותו דפוס
כשהלחיצה בשעון, כשהטלפון מתחיל או מסמן את הסט, בסט מתוזמן ובמתיחות. שאר הרטטים שונים משניהם: סוף
מנוחה — רטט ארוך אחד (עם צליל והדלקת מסך); לחיצה שלא נקלטה — שלוש רטיטות חלשות ומהירות; הטלפון הכריע
אחרת — רטט של חצי שנייה, חלש יותר; תיקון חזרות — טיק חלש. כל הרטטים לפי הגדרת הרטט של השעון. הרטט
מגיע לפני השליחה לטלפון, והמסך מתעדכן באותו פריים. הטבלה המלאה: V3-WORKOUT-UX §2.8.

**התפריט**, רק השורות שרלוונטיות, עד שש, וארבע מהן על המסך בכל רגע. הראשונה תמיד „חזרה לאימון“
(כשאין אימון ובאימון שהושלם: „חזרה“), והיא המסומנת כשהתפריט נפתח. אחריה, בסדר הזה: „סיום מנוחה“
(במנוחה, כל עוד הספירה רצה), „סט 3 כבר בוצע“ (לפני סט, במנוחה ובמסך „עכשיו“, בסט שנספר בחזרות:
רישום בלחיצה אחת, מה ש־START עשה עד D38), „השהיה“ / „המשך“ (בקצב אוטומטי), „מקשים“ (מפת המקשים;
היא יורדת ראשונה כשאין מקום), „סיום אימון“ (שאלת אישור אחת, ומתחתיה „גם ההקלטה בשעון תישמר“ כשהשעון
מקליט), „יציאה מהאפליקציה“ (כשהשורה מסומנת, בראש המסך: „ממשיך בטלפון“; כשהשעון מקליט, קודם שאלה,
וההקלטה עד אותו רגע נשמרת), ואחרונה, באדום, שורת הביטול: „ביטול סט אחרון“ (אחרי שנרשם סט), „ביטול
סט 3“ בסט פעיל (מחזיר למצב שלפני ההתחלה) או „ביטול החזקה אחרונה“ (בקצב אוטומטי). באימון שהושלם:
חזרה · מקשים · סיום ושמירה · יציאה מהאפליקציה · ביטול סט אחרון. כשאין אימון: חזרה · טניס · מקשים ·
יציאה מהאפליקציה, ובאדום „מחיקת המשחק השמור“ כשמשחק טניס שמור לא נטען. שורה שכבר לא מתאימה למצב
ברגע הבחירה לא עושה דבר ומציגה „לא עכשיו“.

עם טלפון v2 הכפתורים עובדים כמו קודם: START מתחיל ומסיים סט, BACK מבטל את הפעולה האחרונה.

**מגע (D53):** נגיעה במסך לא עושה כלום, בשום מסך: לא מתחילה סט, לא מסמנת „בוצע“, לא מבטלת, לא
פותחת תפריט, בלי רטט ובלי שינוי במסך. גם נגיעה ארוכה לא עושה כלום, וגם בתוך התפריט ושאלת האישור.
החלקות לא עושות כלום בזמן אימון. כך שרוול, מגבת או היד השנייה לא משנים את מה שנרשם; רק הכפתורים.

### השעה, השדות ותצוגת המנוחה (3.2.0, D55–D57)

- **השעה (D55):** בראש כל מסך, גם כשאין אימון, במתיחות ובטניס, השעה מוצגת קטנה ובאפור באמצע.
  הנקודה האדומה של ההקלטה משמאלה, ועיגול הסנכרון מימינה. לפי הגדרת השעון: „18:42“, או „6:42“
  בתצוגת 12 שעות (בלי AM / PM). מתעדכנת כשהדקה מתחלפת. בתפריט ובשאלת האישור היא לא מוצגת.
- **השדות (D56):** בטלפון, הגדרות › שעון ושליטה › „שדות בשעון“: אילו שדות השעון מציג ובאיזה סדר,
  עם תצוגה מקדימה קטנה. השעה ונקודת הסנכרון בשורה העליונה של המסך, אזור הדופק („Z3“, לפי האזורים
  שמוגדרים בשעון) ליד הדופק, וכל השאר בשורה שמעל המספר הגדול לפי הסדר: דופק, מספר הסט, מספר התרגיל,
  זמן האימון, קלוריות, הסט הקודם בתרגיל. כל מסך מציג את השדות הראשונים שנכנסים בו, עד שלוש קבוצות
  כולל המילה של המסך, ומשמיט את השאר: לא מקטינים, לא דוחסים, והמספר הגדול לא זז. ברירת המחדל: השעה,
  מספר הסט, דופק ונקודת הסנכרון. הרשימה מגיעה לשעון עם כל מצב של האימון (`wf`) ונשמרת בו, גם לטניס
  ולמסך שאין בו אימון.
- **תצוגת המנוחה (D57):** בטלפון, הגדרות › טיימר מנוחה: „ספירת מנוחה עולה“ (מאפס ומעלה, במקום הזמן
  שנשאר) ו„הצגת אורך המנוחה“ (אחרי הספירה „/ 2:00“ בגופן קטן יותר). הטבעת, הצבע הצהוב של 10 השניות
  האחרונות והחריגה („‎+0:26“) תמיד לפי הזמן שנשאר. בשעון: במסך המנוחה ובמעבר בין תרגילים (`rd`).
- **סט n/N (D57):** הסט שעל המסך תמיד „סט n/N“ (לפני סט, בסט, ובמנוחה בשורה „הבא · סט 3/4“); הסט
  שנרשם הוא „סט n“ עם מה שנרשם. במנוחה המילה למעלה „מנוחה“, וב„חריגה“ בכתום אחרי הסוף. „תרגיל n/N“
  הוא שדה רשות (כבוי כברירת מחדל).

### חזרה לאותה נקודה (D58)

- **אימון כוח ומתיחות:** כשיוצאים מאפליקציית השעון באמצע אימון (יציאה, החלקה, התראה, נעילה), השעון
  שומר את המצב האחרון שהציג. בפתיחה הבאה, עד 3 שעות אחרי, הוא מציג אותו מיד, עם הזמן שעבר בינתיים
  (המנוחה ממשיכה לרדת, הסט וההחזקה ממשיכים לרוץ), גם לפני שהטלפון עונה וגם בלי טלפון. המצב השמור
  משמש פעם אחת, והמצב הראשון מהטלפון מחליף אותו, בלי רטט על מה שקרה בטלפון בינתיים.
- **ההקלטה ב־Garmin Connect:** Connect IQ לא מאפשר להמשיך הקלטה אחרי שהאפליקציה נסגרה. היציאה שומרת
  את מה שהוקלט עד אז כפעילות חלקית, והפתיחה הבאה מתחילה חלק חדש (`g + 1`). הטלפון מאחד את החלקים
  לאימון אחד; ב־Garmin Connect הם נשארים פעילויות נפרדות.
- **טניס:** משחק שעזבו לפני פחות מ־10 דקות, ושעוד אפשר להמשיך, חוזר מיד למסך המשחק כחלק חדש (עם
  הרטט של „המשך“), בלי שאלה. אחרי יותר זמן, או כשאי אפשר להמשיך, מוצגת השאלה כמו קודם („המשך“,
  „סיום ושמירה“, „מחיקה“).

### סנכרון עם הטלפון (sync v4, ‏V3-CONTRACTS §15)

עם טלפון שתומך בסנכרון v4 (המצבים שהוא שולח נושאים את המפתח `cy`):

- **כל לחיצה נרשמת פעם אחת, בזמן שבו נלחצה.** השעון שולח בכל פעם רשימה אחת עם כל הלחיצות
  שהטלפון עוד לא אישר, מיד עם הלחיצה, ושוב אחרי 1, ‏2 ו־4 שניות ואחר כך כל 5 שניות, בלי הגבלת זמן,
  עד שהטלפון מאשר. הטלפון מחיל כל לחיצה פעם אחת, על הסט שהיה על מסך השעון, ורושם אותה בזמן שבו
  נלחצה גם כשהיא הגיעה באיחור. תיקון חזרות ב־UP / DOWN נשלח מיד, וכל לחיצה נוספת מחליפה את הקודמת
  ברשימה (ערך מוחלט, לא תוספת).
- **המסך לא קופץ אחורה.** השעון מציג את המצב מהטלפון ועליו הלחיצות שהטלפון עוד לא אישר. אחרי
  „בוצע“ המנוחה הבאה מוצגת מיד, עם הסט הבא והספירה לאחור (הטלפון שולח מראש איך ייראה המצב אחרי
  הסט). רטט ארוך והודעה כמו „בטלפון: מנוחה“ מגיעים רק כשהטלפון אישר התחלה, „בוצע“ או סיום מנוחה
  מהשעון ובכל זאת מציג משהו אחר, למשל כשנלחץ קודם בטלפון או שהתוכנית השתנתה.
- **אותם זמנים בשני המסכים.** הספירה לאחור ושעון הסט נספרים מהזמנים של הטלפון עצמו, דרך הפרש
  השעונים שהשעון מודד מכל הודעה, כך שהשעון והטלפון מראים אותו זמן (בסימולציה: עד 0.2 שניות הפרש).
- **נקודה חלולה** (עיגול אפור קטן בראש המסך, ליד הנקודה האדומה של ההקלטה): לחיצה מחכה לאישור
  הטלפון יותר מ־5 שניות. היא נעלמת כשהטלפון עונה. „אין חיבור לטלפון“ באדום מופיע כמו קודם, אחרי 75
  שניות בלי הודעה.
- **בלי טלפון:** עד 16 לחיצות (בערך 7 סטים) נשמרות ונשלחות כשהחיבור חוזר; לחיצה נוספת לא נקלטת
  (שלוש רטיטות חלשות ו„אין חיבור לטלפון“). אחרי סבב אחד בלי תשובה מהטלפון המנוחה מוצגת כ־„--“
  ו„הסט הבא“, ובה נקלטות רק התחלה ו„בוצע“ (כל לחיצה אחרת: „לא עכשיו“).
- **ביטול** מציג „ביטול...“ עד שהטלפון עונה („בוטל“ או „לא בוטל“), ובינתיים הכפתורים לא פועלים. אחרי
  10 שניות בלי תשובה מופיע „הביטול ממתין לטלפון“ והכפתורים חוזרים לפעול; הביטול עדיין יגיע לטלפון.
  „ביטול סט 3“ (בסט פעיל) מבטל רק את ההתחלה של הסט, והמנוחה שלפניו חוזרת.
- **סיום אימון** מחכה עד שהטלפון קיבל את כל הלחיצות שלפניו, כך שהסט האחרון לא הולך לאיבוד.
- **יציאה מהאפליקציה** עם לחיצות שעוד לא אושרו: הן נשמרות בשעון ונשלחות בפתיחה הבאה. גם הפעלה
  מחדש של אפליקציית הטלפון באמצע אימון לא מאבדת לחיצות, והשעון נשאר בסנכרון v4.
- **דופק:** חבילת הדופק הבאה מחכה כל עוד לחיצה צעירה מ־10 שניות מחכה לאישור, כך שהיא לא מעכבת את
  הלחיצה.

עם טלפון ישן (3.0.x, בלי `cy`) השעון עובד כמו לפני הסנכרון: ההודעה הבאה יוצאת ברגע שהקודמת הגיעה.
לחיצה (התחלה, בוצע, סיום מנוחה, סיום אימון) שהשליחה שלה נכשלה נשלחת שוב אחרי 0.7, ‏1.4 ו־2.8 שניות
ואחר כך כל 5 שניות, עד 30 שניות, ואף פעם לא נזרקת כדי לפנות מקום להודעה אחרת; כשהתור מלא בלחיצות,
לחיצה חדשה לא נקלטת. ביטול שלא הסתיים לא נשלח שוב, כי ייתכן שהוא עוד יגיע, ושני עותקים היו מבטלים
שתי פעולות. אחרי „בוצע“, עד שמגיע המצב מהטלפון (בדרך כלל 1–3 שניות), הספירה מוצגת כ־„--“ והשורה
התחתונה „הסט הבא“. במשך 8 שניות אחרי לחיצה השעון מתעלם ממצבים שהטלפון שלח לפני שקיבל אותה; אם גם
אחרי זה הטלפון מראה משהו אחר, המצב של הטלפון מנצח, עם רטט ארוך והודעה כמו „בטלפון: מנוחה“. תיקון
חזרות נשלח חצי שנייה אחרי הלחיצה האחרונה ונשאר על המסך עד שהטלפון מציג אותו.

### מתיחות בקצב אוטומטי (v3, V3-CONTRACTS §14.5)

באימון מתיחות בקצב אוטומטי השעון סופר בעצמו כל החזקה וכל ספירה לאחור מהמצב האחרון שהגיע מהטלפון,
כך שהאימון ממשיך גם כשמסך הטלפון כבוי. באפס השעון רוטט; אם תוך שנייה וחצי לא הגיע מהטלפון מצב
חדש, השעון מודיע לטלפון שההחזקה (או הספירה) הסתיימה (`ae` / `as`) ומציג מיד את השלב הבא.

| כפתור | פעולה |
|---|---|
| **START** | השהיה / המשך (לפני ההחזקה הראשונה: התחלה) |
| **DOWN** | דילוג: סיום ההחזקה, או התחלת ההחזקה הבאה בזמן הספירה לאחור |
| **UP** | ‎+10 שניות להחזקה או לספירה לאחור (מוצג מיד) |
| **BACK / LAP** | ביטול הפעולה האחרונה |
| **לחיצה ארוכה על BACK או על UP** | התפריט |

**רטט** (V3-SPEC §9.5 כפי ש־D54 שינתה, בלי צליל ובלי הדלקת מסך): תחילת החזקה, גם בצד השני וגם בפריט
חדש — קצר אחד, כמו התחלת סט; נקודת PNF (דחיפה → הרפיה) — קצר אחד; סוף החזקה — שניים קצרים, כמו סוף
סט; סוף האימון — שלושה ארוכים. גם „דילוג“ (DOWN) רוטט כך: קצר אחד כשהוא מתחיל החזקה, שניים כשהוא
מסיים אותה.

**המסך:** הצד ו„1/2“ (או „בהשהיה“), ספירה גדולה בתוך טבעת שמתרוקנת (ירוקה בהחזקה, צהובה בספירה
לאחור, אפורה בהשהיה), הדופק, שם הפריט ומה הלאה: „החלפת צד · שמאל“, „הבא: …“ או „החזקה אחרונה“.
בספירה לאחור: „החלפת צד“ או „הבא“, שם הפריט, והצד והאורך של ההחזקה הבאה („שמאל · 30 שניות“).

**הקלטה:** אימון עם `ak: stretch` נרשם כפעילות גמישות, עם הקפה אחת לכל פריט (לא לכל החזקה), והשניות
בהקפה הן סכום ההחזקות של הפריט. שחרור (cool-down) הוא אימון נפרד (`sid` אחר), ולכן נרשם כפעילות
גמישות קצרה משלו. אימון בלי `rec: 1` (כמו T1, שמוצג כהדרכה בלבד) לא מוקלט. את `ak` ואת `rec`
קובע הטלפון (Mobility ו־Quick 5 נשלחים כ־`stretch`; בקשה פתוחה ב־`v3-requests/focus-app.md`).

### הקלטה ל־Garmin Connect (v3, שלב 2b)

עם טלפון v3 והגדרה **הקלטה ל־Garmin** פעילה (ברירת המחדל), השעון מקליט את האימון כפעילות Garmin:
אימון כוח (או גמישות למתיחות), דופק מהחיישן, הקפה לכל סט עם שדות התרגיל, הסט, החזרות, המשקל
והשניות, ובסיכום סטים, חזרות ונפח. נקודה אדומה בראש המסך מראה שהשעון מקליט. בזמן מנוחה הדופק מוצג
מתחת לספירה. כשהאימון מסתיים בטלפון, השעון שומר את ההקלטה (או מוחק אותה כשהאימון נמחק). יציאה
מהאפליקציה באמצע שומרת את מה שהוקלט עד אז; פתיחה מחדש מתחילה חלק שני, ומסך האימון חוזר לאותה נקודה
(D58). הדופק נשלח לטלפון כל
5 שניות ונשמר באימון. ההקלטה לא נעצרת במנוחות (עצירה של כדקה סוגרת את האפליקציה בחלק מהשעונים).

## צד הטלפון

1. **Garmin Connect** מותקן בטלפון, והשעון מחובר אליו (מוצג כ„מחובר“ באפליקציה).
2. ב־Spotter: **הגדרות → שעון ושליטה → שעון Garmin** פועל (ברירת המחדל).
   באותו מקום, המתג **שעון באנגלית** מעביר את השעון כולו לאנגלית: שמות התרגילים והמילים של השעון
   עצמו. כשהמתג כבוי, השעון בשפת האפליקציה (עברית, אנגלית או צרפתית).
3. התחלת אימון ב־Spotter ופתיחת Spotter בשעון (START מתצוגת השעון → רשימת האפליקציות → Spotter).
   הסדר לא משנה: בפתיחה השעון מבקש מהטלפון את המצב, והטלפון שולח עדכון בכל שינוי וכל 30 שניות.

המילים של השעון עצמו (תפריטים, כותרות, הודעות) בשפה שהטלפון שולח בכל עדכון (`lg`): עברית, אנגלית
או צרפתית. השעון זוכר אותה לפתיחה הבאה. לפני העדכון הראשון, ועם טלפון ישן שלא שולח אותה, הן בשפת
השעון עצמו (עברית, צרפתית, אחרת אנגלית). כששפת השעון סינית, יפנית, קוריאנית, תאית או וייטנאמית,
המילים באנגלית: בשפות האלה השעון מצייר בגופן אחר, בלי עברית. המילים יושבות בטבלה לכל שפה
(`resources/txt`), שנוצרת מקובצי המחרוזות ב־`node workout-app/garmin/tools/gen-txt.mjs`; אחרי כל
שינוי במחרוזות מריצים אותו, ו־`tools/check.mjs` נכשל כשהטבלה לא מעודכנת.

## בנייה אוטומטית ב־GitHub

הקובץ `.github/workflows/garmin-watch.yml` רץ בכל שינוי תחת `workout-app/garmin/`, וגם בשינוי מזהה
האפליקציה בצד הטלפון (`src/native/workoutSession.ts`) או בחוזה (`docs/V2-CONTRACTS.md`), בכל ענף.
בלי הגדרה נוספת הוא מריץ רק בדיקה עצמית (`tools/check.mjs`) ומסיים בהצלחה, ובסיכום הריצה כתוב
איך להפעיל את הבנייה. ה־SDK של Garmin וקובצי המכשירים יורדים רק אחרי התחברות לחשבון Garmin, ולכן:

1. חשבון Garmin חינמי (מומלץ חשבון נפרד, כי הסיסמה נשמרת ב־GitHub) **בלי אימות דו־שלבי**:
   ההתחברות משורת הפקודה לא יודעת לענות על קוד אימות, ונכשלת בחשבון שהוא פעיל בו.
2. ב־GitHub, במאגר: **Settings → Secrets and variables → Actions → New repository secret**,
   ושני סודות: `GARMIN_USERNAME` (כתובת המייל של החשבון) ו־`GARMIN_PASSWORD`.
3. רשות, תחת **Variables**: `GARMIN_SDK_VERSION` (ברירת מחדל `9.2.0`, גרסה מדויקת, כדי ש־SDK חדש
   לא ישבור את הבנייה בלי שינוי בקוד; לעבור לגרסה חדשה דרך המשתנה הזה) ו־`GARMIN_AGREEMENT_HASH`
   (קיבוע הסכם הרישיון של ה־SDK; בלעדיו הבנייה מקבלת את ההסכם הנוכחי).
4. הפעלת בנייה: שמירת שינוי כלשהו בקובץ `workout-app/garmin/rebuild.txt` בענף
   `claude/workout-tracking-app-ls1czg` (באתר GitHub: פתיחת הקובץ בענף הזה → סמל העיפרון →
   **Commit changes**). כל push שמשנה קובץ תחת `workout-app/garmin/` מריץ בנייה. מהמחשב אפשר גם:
   `gh workflow run garmin-watch.yml --ref claude/workout-tracking-app-ls1czg`.
   כפתור **Run workflow** במסך Actions לא מופיע: GitHub מציג אותו רק כשקובץ ה־workflow נמצא בענף
   הראשי (`main`), והוא עדיין רק בענף הזה. ברשימת Actions ה־workflow עשוי להופיע בשם הישן
   **Forma Garmin watch app**.

הבנייה חותמת כל פעם במפתח חד־פעמי. להתקנה ידנית (sideload) זה לא משנה, ואפשר להעתיק גרסה חדשה
מעל הישנה.

### ניסיון בנייה וצילומי מסך בלי push

הקוד של השעון מתקמפל רק ב־CI (אין SDK מקומי). כדי לבדוק שינוי לפני push, אפשר להריץ „ניסיון“
(try) של `.github/workflows/watch-shots.yml`: הוא לוקח קומיט שכבר נמצא ב־GitHub (`base`), מחיל עליו
patch של התיקייה `workout-app/garmin`, בונה את האפליקציה לשלושת הגדלים (epix2pro51mm / 47mm / 42mm,
השלב „Build the app itself“) ואז את גלריית צילומי המסך (`source/Gallery.mc` עם `shots.jungle` /
`shots-he.jungle`). שני השלבים חייבים להצליח. עם `shots=true` הוא גם מצלם כל שלב בגלריה בסימולטור,
בעברית ובאנגלית. קומפילציה בלבד לוקחת כ־2–4 דקות, עם צילומים כ־9 דקות.

```bash
cd workout-app
BASE=<קומיט שנמצא ב־GitHub>
P=$(git diff $BASE -- garmin | gzip -9 | base64 -w0); echo ${#P}   # עד כ־60 000 תווים
TAG=<שם קצר>-$(date +%s)
gh api -X POST repos/<owner>/<repo>/actions/workflows/watch-shots.yml/dispatches \
  -f ref=claude/workout-tracking-app-ls1czg -f "inputs[base]=$BASE" -f "inputs[patch]=$P" \
  -f "inputs[tag]=$TAG" -f "inputs[shots]=false"
# הריצה נקראת "Watch try $TAG":
gh api "repos/<owner>/<repo>/actions/workflows/watch-shots.yml/runs?event=workflow_dispatch&per_page=20" \
  --jq ".workflow_runs[] | select(.display_title==\"Watch try $TAG\") | .id"
gh api repos/<owner>/<repo>/actions/runs/<run>/jobs --jq '.jobs[0].id'
gh api repos/<owner>/<repo>/actions/jobs/<job>/logs > try.log
node scripts/notif-shots-decode.mjs try.log <תיקייה>   # עם shots=true: he-<step>.png, en-<step>.png
```

- GitHub מגביל את כל הקלטים של dispatch יחד לכ־65 000 תווים, ולכן patch גדול מכ־60 000 תווים
  נדחה („inputs are too large“). אז דוחפים קודם את הקוד ומריצים עם `base` = הקומיט שנדחף ו־`patch`
  ריק.
- כל ניסיון עם `tag` רץ בקבוצת concurrency משלו, כך שניסיונות במקביל לא מבטלים זה את זה.
- בלי הסודות של Garmin (`GARMIN_USERNAME` / `GARMIN_PASSWORD`) הריצה רק מסבירה איך להפעיל אותה.
- push רגיל לא מצלם; מתי כן, כתוב בראש קובץ ה־workflow.

## הורדת הקובץ

בריצה שהצליחה: **Actions → Forma (או Spotter) Garmin watch app → הריצה האחרונה → Artifacts →
`spotter-watch-<מספר>`** (באתר GitHub, לא באפליקציית GitHub בנייד; הקובץ נשמר 30 יום). ריצה של
בדיקה עצמית בלבד (בלי הסודות) לא מעלה קובץ. ה־zip מכיל:

- `spotter.prg`: ל־Epix Pro (דור 2) 51 מ״מ.
- `spotter-epix2pro47mm.prg`, `spotter-epix2pro42mm.prg`: לגדלים האחרים.

בנייה שמופעלת ידנית, או מקומיט שבהודעה שלו מופיע `[telegram-watch]`, שולחת את `spotter.prg` גם לצ׳אט הטלגרם (עם אותם סודות טלגרם של ה־APK).

## התקנה בשעון (sideload)

1. חיבור השעון למחשב בכבל ה־USB שלו.
2. פתיחת השעון ככונן (ב־Windows הוא מופיע בסייר הקבצים, לפעמים כ„מכשיר נייד“).
3. העתקת `spotter.prg` לתיקייה **`GARMIN/APPS`** (בדיוק בשם הזה; אם התיקייה לא קיימת, ליצור אותה).
   אם יש שם `forma.prg` (השם הקודם של האפליקציה), למחוק אותו קודם: זו אותה אפליקציה עם אותו מזהה,
   ובתיקייה צריך להיות עותק אחד שלה.
4. ניתוק בטוח (Eject) והוצאת הכבל. האפליקציה מופיעה ברשימת האפליקציות בשם Spotter (START מתצוגת השעון).

כשהשעון לא נפתח ככונן (MTP):
- **השעון רק נטען**: מצב ה־USB בשעון הוא „Garmin“, ובו Windows לא מציג אותו. בשעון: הגדרות › מערכת ›
  מצב USB › **העברת מדיה** (MTP), ואז לחבר שוב. כך זה עבד ב־Epix Pro (Gen 2).
- **macOS**: ‏Finder לא מציג מכשירי MTP. אפשר להשתמש ב־OpenMTP (חינמי) כדי להעתיק לאותה תיקייה.
- **Linux**: מנהל הקבצים (gvfs) בדרך כלל מציג את השעון; אחרת `jmtpfs` או `go-mtpfs`.
- **טלפון Android**: כבל OTG (USB-C ל־USB-C) ואפליקציית קבצים שתומכת ב־MTP. זה לא עובד עם כל טלפון.

להסרה: מחיקת `spotter.prg` מ־`GARMIN/APPS`.

## בנייה מקומית

1. התקנת **VS Code** ואת התוסף **Monkey C** (של Garmin).
2. התקנת **Connect IQ SDK Manager** מאתר המפתחים של Garmin, התחברות, הורדת SDK עדכני ואת המכשיר
   **Epix Pro (Gen 2) 51mm**.
3. ב־VS Code: **Monkey C: Generate a Developer Key** (פעם אחת), ואז פתיחת התיקייה `workout-app/garmin`.
4. **Monkey C: Build for Device** → `epix2pro51mm` נותן קובץ `.prg` להתקנה כמו למעלה.
   **Monkey C: Run** פותח את הסימולטור. בלי טלפון הוא מציג את מסך ההתחברות.

שורת פקודה, עם ה־SDK ב־PATH:

```bash
cd workout-app/garmin
monkeyc -d epix2pro51mm -f monkey.jungle -o spotter.prg -y /path/to/developer_key.der -w
```

בדיקה עצמית בלי SDK: `node workout-app/garmin/tools/check.mjs` (ובדיקה שהיא תופסת טעויות נפוצות:
`node workout-app/garmin/tools/check-mutations.mjs`). סמל האפליקציה נוצר מחדש עם
`python3 workout-app/garmin/tools/make_icon.py`. מפתחות וקובצי `.prg` לא נכנסים ל־git (`garmin/.gitignore`).

רישיון: אפליקציית האנדרואיד כוללת את ה־SDK של Garmin Connect IQ לטלפון (`com.garmin.connectiq:ciq-companion-app-sdk`), שאינו קוד פתוח, לפי הסכם הרישיון של Garmin CONNECT IQ SDK.

## פתרון בעיות

| מה קורה | הסיבה והפתרון |
|---|---|
| ב־Spotter כתוב „אפליקציית Spotter לא מותקנת“, או שהשעון נשאר על „התחברות לטלפון“ | הטלפון מחפש את אפליקציית השעון לפי המזהה שלה. המזהה ב־`garmin/manifest.xml` חייב להיות זהה ל־`CONNECT_IQ_APP_ID` ב־`src/native/workoutSession.ts` (`tools/check.mjs` בודק). חוץ מזה: האפליקציה פועלת בטלפון, המתג „שעון Garmin“ פועל, Garmin Connect פתוח והשעון מחובר. הסטטוס בטלפון מתעדכן ברגע שאפליקציית השעון פתוחה. |
| בשעון: „נדרש עדכון“ | גרסת הפרוטוקול בטלפון ובשעון שונה. „צריך לעדכן את האפליקציה בשעון“: התקנת `.prg` חדש. „…בטלפון“: התקנת APK חדש. |
| אין רטט בסוף המנוחה | הרטט של השעון כבוי: **הגדרות → מערכת → צלילים ורטט**. גם מצב „נא לא להפריע“ עלול להשתיק. הרטט מגיע רק כשהאפליקציה פתוחה בשעון. |
| רטט כפול או הודעה שמסתירה את המסך בסוף המנוחה | כשאפליקציית השעון פתוחה, הטלפון לא שולח התראת „המנוחה נגמרה“, כדי ש־Garmin Connect לא יעביר אותה לשעון בנוסף לרטט של האפליקציה. אפליקציית השעון מודיעה לטלפון שהיא פתוחה לפחות כל 30 שניות. אם בכל זאת מגיעה הודעה כפולה (למשל מגרסה ישנה של אפליקציית השעון), אפשר לכבות את Spotter בהתראות של Garmin Connect (הגדרות ההתראות של המכשיר → אפליקציות). |
| לחיצה ארוכה על BACK לא פותחת תפריט | יש קושחות ששומרות את הלחיצה הזו לעצמן. לחיצה ארוכה על UP פותחת את אותו תפריט (נגיעה במסך לא עושה כלום, D53). |
| „אין חיבור לטלפון“ באדום | Bluetooth כבוי, Garmin Connect לא פועל, או שהטלפון לא שלח עדכון יותר מדקה. השעון מבקש מצב מחדש כל 15 שניות. גם עדכון ישן, שחיכה בשעון מלפני פתיחת האפליקציה (למשל כשהאפליקציה נסגרה בטלפון באמצע אימון), נספר מהרגע שהטלפון שלח אותו: השעונים בו מקודמים לפי הזמן שעבר, והשורה האדומה מופיעה כשעברו יותר מ־75 שניות מאז. |
| החלקה ימינה באמצע אימון יוצאת מהאפליקציה | בחלק מהקושחות של Garmin החלקה ימינה מהקצה השמאלי היא תמיד „חזרה“, גם כשהאפליקציה מתעלמת ממנה. האימון ממשיך בטלפון; פותחים שוב את Spotter בשעון והמצב חוזר. אפשר גם לכבות את מסך המגע בהגדרות המערכת של השעון. |
| עיגול אפור חלול בראש המסך | לחיצה מחכה לאישור הטלפון יותר מ־5 שניות (סנכרון v4): הטלפון רחוק, Bluetooth כבוי, או ש־Garmin Connect או Spotter לא רצים. הלחיצות נשמרות (עד 16) ויישלחו כשהחיבור חוזר; אין צורך ללחוץ שוב. |
| עברית עם מספרים מוצגת בסדר מוזר | השעון מסדר עברית לבד; טקסט מעורב (מספרים בתוך עברית) לא נבדק על השעון עצמו. אפשר להפעיל **שעון באנגלית** ב־Spotter (הגדרות → שעון ושליטה). |

## בדיקות בשעון אמיתי (סנכרון v4)

מה שהבדיקות האוטומטיות והסימולציה לא יכולות לבדוק. כ־20 דקות באימון אחד, עם אפליקציית השעון
והאפליקציה בטלפון בגרסאות עם סנכרון v4.

| # | מה עושים | מה אמור לקרות |
|---|---|---|
| C1 | במנוחה START, ואחרי 3 שניות לפחות שוב START | מסך הסט מופיע ברגע הלחיצה (לפני שעוזבים את הכפתור) עם רטט קצר אחד. ב„בוצע“ שני רטטים קצרים, והמנוחה הבאה מיד, עם הסט הבא והספירה הנכונה. כשהטלפון מתעדכן, שום דבר בשעון לא משתנה |
| C2 | START פעמיים מהר, פעם בסט ופעם במנוחה | בלחיצה השנייה שלוש רטיטות חלשות, ושום דבר אחר |
| C3 | להסתכל על הכרטיס בטלפון אחרי כל לחיצה בשעון | הכרטיס מתעדכן תוך שנייה–שתיים |
| C4 | במנוחה, להחזיק את השעון ליד הטלפון 10 שניות | הספירות לאחור שונות בחצי שנייה לכל היותר |
| C5 | התחלה ו„בוצע“ בכרטיס בטלפון | השעון מתעדכן תוך כשתי שניות, עם אותו רטט כמו בשעון: קצר אחד בהתחלה, שניים בסיום |
| C6 | להשאיר את הטלפון בלוקר (או לכבות Bluetooth), לעשות שני סטים בשעון ולחזור | בלי כפילויות, בלי סטים חסרים, וזמנים הגיוניים בטלפון. בזמן הניתוק: עיגול חלול אחרי 5 שניות, „אין חיבור לטלפון“ אחרי 75 שניות |
| C7 | מסך הטלפון כבוי והאפליקציה ברקע לאורך מנוחה שלמה, ואז לחיצה בשעון | הלחיצה נרשמת בטלפון תוך כמה שניות |
| C8 | בתפריט במנוחה: „ביטול סט אחרון“; בתפריט בסט: „ביטול סט N“ | „ביטול...“, ואז המצב הקודם בשני המסכים ו„בוטל“. ביטול סט מחזיר את המנוחה שלפניו |
| C9 | ללחוץ בכרטיס ובשעון באותו רגע | שני המסכים מגיעים לאותו מצב; לכל היותר רטט ארוך אחד בשעון |
| C10 | אימון של שעה | הסוללה יורדת בערך כמו קודם; הרטטים ברורים ולא מציקים |
| C11 | פתיחה ראשונה אחרי העדכון | ההסבר („START = התחלה / בוצע“) מוצג פעם אחת, אם גרסה קודמת של D38 לא הציגה אותו כבר |
| C12 | באמצע אימון: לצאת מאפליקציית השעון מיד אחרי לחיצה ולפתוח שוב; ובנפרד, לסגור את Spotter בטלפון בכוח ולפתוח מחדש | שום לחיצה לא הולכת לאיבוד ושום לחיצה לא נרשמת פעמיים; השעון נשאר בסנכרון (במנוחה לא מופיע „--“) |
| C13 | נגיעה, נגיעה ארוכה ומגבת על המסך: לפני סט, בסט, במנוחה, במתיחות, בתפריט ובשאלת האישור | שום דבר לא קורה: בלי רטט, בלי שינוי במסך, הטלפון לא משתנה (D53) |
| C14 | להחזיק START שנייה שלמה לפני סט, ושוב בסט אחרי 3 שניות | הסט מתחיל, ואחר כך מסתיים, ברגע שהכפתור יורד ולא כשעוזבים אותו; פעם אחת בכל לחיצה (D54) |
| C15 | רטטים בלי להסתכל: התחלה, „בוצע“, לחיצה כפולה מהירה, סוף מנוחה, החזקה במתיחות | התחלה (קצר אחד) וסיום (שניים קצרים) מורגשים ומובחנים בבירור, גם במתיחות; שלוש הרטיטות החלשות והרטט הארוך של סוף המנוחה שונים משניהם. אם הרטט חלש מדי, לרשום |
| C16 | להסתכל על השעה בראש המסך: לפני אימון, בסט, במנוחה, במתיחות ובטניס; להחליף בשעון בין 12 ל־24 שעות | השעה נכונה, מתחלפת עם הדקה, בפורמט של השעון, ולא נוגעת בנקודות או בטבעת (D55) |
| C17 | בטלפון להדליק את כל השדות, לשנות סדר, ולהתחיל אימון | השעון מציג את השדות הראשונים לפי הסדר, בלי טקסט חתוך או צפוף, והמספר הגדול במקומו; אזור הדופק תואם לאזורים שבשעון (D56) |
| C18 | להדליק „ספירת מנוחה עולה“ ו„הצגת אורך המנוחה“, ולנוח עד אחרי הסוף | הספירה עולה מאפס עם „/ 2:00“, הטבעת מתרוקנת, הצהוב ב־10 השניות האחרונות, ואחרי הסוף „‎+0:26“ בלי האורך (D57) |
| C19 | באמצע מנוחה לצאת מאפליקציית השעון (BACK, החלקה), לחכות 30 שניות ולפתוח; לחזור על זה כשהטלפון רחוק | אותה מנוחה מיד, עם הזמן שעבר, גם בלי טלפון; ב־Garmin Connect שני חלקים, ובטלפון אימון אחד (D58) |

## Tennis on the watch (D40–D44)

The watch keeps the score and records the match itself (D40). From idle, START (not a tap: a stray
tap on the wrist must not start a match) opens
"▶ טניס" / "Tennis": who serves first (UP me, DOWN the opponent; START for the format). A match
left on RESTORE with "later" stays stored, and START brings RESTORE back instead (a new match
would overwrite it). On the UPDATE screen START only asks the phone again; Tennis is in the idle
menu there.

**Keys while playing** (left wrist, the default; the format row "watch wrist" mirrors them):

| Key | Left wrist | Right wrist |
|---|---|---|
| My point | UP | START |
| Opponent's point | DOWN | BACK |
| Undo the last point | BACK | DOWN |
| Key map for 3 s (short) / match menu (held 0.6 s) | START | UP |

Points score on key-down, one per press, with no hold. START and BACK pressed together within
0.15 s change nothing (the wrist-bend guard). Touch is ignored. Every press buzzes in its own
pattern (me, opponent, game, set, undo). At match point the result screen comes by itself; START
saves. The menu (back to the match, switch server, pause, the key map, end the match, delete the
match) and its confirms are drawn in the watch's own style: the "?" is a token and BACK cancels;
a START within 0.5 s of a confirm opening is ignored (a double press never deletes). The log
holds 960 entries (64 packed numbers, the phone's limit): a point past that is refused with the
"nope" buzz, and the match can still be ended and saved. Phone workout buzzes are muted while
tennis is on the screen.

**Recording.** Tennis activity (generic sport if the watch refuses Tennis), name "Spotter Tennis",
one lap per set. Developer fields: lap 20–23 `games_me`, `games_opp`, `tb_me`, `tb_opp`; session
30–36 `sets_me`, `sets_opp`, `result` (0 unfinished, 1 won, 2 lost), `points_me`, `points_opp`,
`match_id` (the epoch seconds in the id), `format` (`sets + 10·ad + 100·tb + 1000·mtb +
10000·dbl + 100000·first`). Starting a match closes a phone workout's recording first (what was
recorded is kept); while a match records, a phone recording is refused with `rec failed
err:"busy"`.

**Parts.** An app exit, a lock or a crash ends a part; the next start shows RESTORE ("continue",
"end and save", "delete"), except after less than 10 minutes away when the match can continue: then
it goes straight back to PLAY as "continue" does (D58). Continue starts part `g + 1` and the match's next revision (`v + 1`). At most 8 parts, each at most 12 h (a
part is saved at 12 h), and the match spans at most 7 days, so continue is offered only while a
full part still fits. A part cut by a crash is listed with `saved = 0`. `tnLive` also keeps the
earlier parts' kcal and heart-rate sample sums (`hr`), so the summary covers every part.

**The summary (watch → phone, as sent):**

```
{t:"tennis", p:1, ws, t0, m:"tw<epoch s>", v, st:"end",
 a, b,            start / end, epoch s (each part ≤ 12 h, the match ≤ 7 days)
 du,              moving seconds (pauses out)
 f:[sets, ad, tb, mtb, first, dbl],
 g:[[gm, go, tbm, tbo, kind], …],   kind 0 games, 1 7-6 tiebreak, 2 match tiebreak, 3 unfinished
 r,               0 unfinished, 1 won, 2 lost
 pw:[me, opp],    points won
 pl:[…], pn,      the point log, base 4 (0 me, 1 opp, 2 server switch), 15 codes per number
 ps:[[start, end, g, saved], …],    up to 8 parts
 pz:[[a, b], …],  pauses
 kc, ha, hm}      kcal of every part; heart rate: Garmin's for one part, else the samples
                  of every part; each left out when unknown (never 0)
```

- Kept in `tnPend` (up to 10, survives restarts); the match leaves `tnLive` only once `tnPend`
  holds its summary, so a storage write that fails keeps the match for RESTORE. Sent in rounds: one summary every 1.5 s, a round
  every 30 s (every 10 min after 20 rounds); a phone message starts a round at once, at most every
  10 s.
- The phone answers with a state carrying `tk:[mid, v, hg, hn]` (for 10 min). The watch drops
  every pending summary with `m == mid` and `v ≤ tk.v`, and passes `hg`/`hn` to the heart-rate
  stream of `sid = mid` (ignored when `hg < 1`). That stream never waits for any other ack.
- Never `st:"live"`. No live score on the phone (D44).
- While tennis is on the screen, every other watch message carries `tn:1`; the phone then does not
  treat the watch app as showing a phone workout and keeps its own rest-end alert.
- The single golden match is `garmin/tools/fixtures/tennis-golden.json`: the watch engine tests
  replay its log, `tools/tennis-run.test.mjs` plays it key by key and must send its `summary`, the
  phone's tests (vitest, JUnit `WorkoutWatchTennisTest`, e2e) parse the same `summary`.

**Tests.** `node garmin/tools/check.mjs` runs `tennis.test.mjs` (engine, fuzz),
`tennis-map.test.mjs` (keys) and `tennis-run.test.mjs` (the app in the Node harness with the real
Recorder over stand-ins: golden run, undo, restart and parts, phone absent, touch, exit, corrupt
restore, recorder guards, "later", the UPDATE screen, storage full, the log cap, kcal over parts,
the confirm guard). Screens: the gallery steps `67-tn-setup` to `91-tn-saved-score`, e.g. `node
garmin/tools/watch-render.mjs --steps 67,68,69 --lang he,en --device epix2pro47mm` (51mm, 47mm, 42mm).

### Device checks for tennis (epix Pro)

| # | Check | Pass |
|---|---|---|
| C1 | 2 min of Garmin's own Tennis; read its FIT (import diagnostics "fit 8/x") | Note the sub-sport. Use 22 only if Garmin does. |
| C2 | A Spotter match in Connect | Type Tennis, name "Spotter Tennis", laps per set |
| C3 | Health Connect after sync | One entry with the score, no duplicate; note the exercise type |
| C4 | First press with the display dark, AOD on and off | The press scores (buzz). If it only wakes the screen, set "always on during activity". |
| C5 | On court: serve toss, two-handed backhand, leaning on the racket | No phantom points, no menu. Count phantom undos and key-map flashes. |
| C5b | 5 presses in 2 s | Five points, five buzzes, screen in step |
| C6 | Haptics while moving | Me / opponent / game / set / undo told apart without looking |
| C7 | Battery over 90 min | Note the % (compare with Garmin's Tennis) |
| C8 | Take the watch off or let it lock mid-match, reopen Spotter within 10 min, and once after more than 10 min | Within 10 min straight back to PLAY with the continue buzz (D58); later RESTORE, and continue works; both parts reach the phone |
| C9 | A towel on the screen during play | Nothing scores |
| C10 | Phone in the bag, Spotter closed; open it afterwards with the watch app open | "✓ בטלפון" within 30 s; the entry has the score |
| C11 | Changeover cues against the real ends | Match the court |
| C12 | HR effort on the phone after saving and after the Garmin import | Effort shown; no gap in the HR chart |
| C13 | Watch setting "Auto Lock during activity" | Off, or touch only |
| C14 | Each key short and held 2 s on PLAY; BACK on SETUP; START and BACK on SAVED | One action and one buzz per press; held UP scores once; held START opens the menu once. Leaving never exits the app or reopens setup. |
| C15 | Debug build: force an uncaught error mid-match (`onStop` does not run) | Note whether part 1's FIT is kept. RESTORE on reopen either way. |

## English summary

- **What it is:** a Connect IQ watch app for the Epix Pro (Gen 2) 51 mm (`epix2pro51mm`, also
  built for 47 mm and 42 mm). The phone runs the workout; the watch shows it (idle, exercise
  intro, set timer, rest ring with countdown and the next set, workout complete) and sends presses
  back. One vibration (plus a tone when watch tones are on) when the rest reaches zero, also for a
  rest brought back by undo. A bodyweight target reads "8 reps"; a timed set (plank) shows its
  target in seconds on READY / WORKING and in the next-set line ("45 sec"), and the rest after it
  shows the time held ("47 sec") instead of the reps row, with UP / DOWN doing nothing (protocol
  keys `k` / `d`, `docs/V2-CONTRACTS.md` §7). Long exercise names go on two lines on the set
  screen instead of being cut.
- **v3 (one-tap map, V3-WORKOUT-UX §2.8, owner directive 2, D38, D53, D54):** START starts the set in
  READY, GO and REST and marks it done in WORKING, showing the next rest at once (DONE: the End
  confirm); during a workout it acts on key-down, before the key is let go (D54); on idle START opens
  Tennis (on the release, as before); a short BACK is LAP and does the same as START, on its release
  (DONE: the undo hint "Undo a set: in the menu"); UP / DOWN change the logged set's reps in REST and
  the next set's on GO; hold UP or hold BACK opens the menu in every state. Touch does nothing anywhere
  (D53): a tap, a touch and hold or a release sends nothing, buzzes nothing and redraws nothing, menus
  and confirms included. Guards on the watch's own screen: done is refused for the first 3 s of a set
  (the action line is dimmed meanwhile), a start for 2 s after a log; a refused press changes nothing
  and gives three weak ticks. Every press redraws at once with its own haptic (D54: a set starts one
  short buzz, 150 ms at full strength; a set is done two short buzzes 250 ms apart; the same when the
  phone starts or marks the set, for a timed set and for stretch holds; refused three weak ticks; a
  reps edit a faint tick; the phone overriding a press a softer 500 ms buzz). UP acts on its release,
  so a hold never also changes reps. The menu rows and the START labels are `source/MenuModel.mc`, tested row by row by
  `tools/menu-model.test.mjs`.
- **Watch redesign (D45):** every screen, tennis included, has one visual language: one bottom action
  line (y 0.83) that says what START does now ("▶ Start set 3", "✓ Set 3 done", "✓ Finish and save",
  "▶ Tennis" on idle), with the START bezel arc in its colour and no key names in text; a menu sign
  beside UP (9 o'clock); colour by role (green go or done, sky rest or paused, amber warnings, red
  errors and destructive rows). The menu is drawn by the app (`source/Menus.mc`), not Menu2: up to 6
  rows, 4 in view; the first row is Back to workout ("Back" on idle and DONE) and is selected when it
  opens; then End rest / Set N already done / Pause or Resume / Keys / End workout / Exit app, only
  the rows that apply ("Keys" drops first when over 6); the undo row (Undo last set, Cancel set N, Undo
  last hold) is last and red. Idle: Back · Tennis · Keys · Exit app (+ Delete saved match, red). In
  the menu UP / DOWN move without wrapping, START chooses, BACK closes (never exits), a tap, a swipe and
  hold UP do nothing, and it closes after 10 s. The confirm (End workout, Exit app while recording,
  Delete the saved match) is drawn too: the question with "?" as its own token, the consequence under
  it, START confirms (not within 0.5 s of opening, so START, START on DONE never saves at once), BACK
  ("Cancel") returns to the menu or to DONE. The key map shows once on the first workout screen for 6 s
  ("Presses act at once": a press closes it and acts) and from the menu's Keys (any key closes it).
  Hebrew lines never start with a digit, never end with "?" or "…" and hold no maqaf (`check.mjs`).
  French uses only the watch fonts' letters (Latin-1 and œ), an ASCII apostrophe, no « », and a
  no-break space (U+00A0, not U+202F) before ":" and "?" only.
  `tools/watch-render.mjs` renders every screen without the simulator on all three sizes, in he, en
  and fr (`--lang`).
- **The watch's words (3.2):** every non-idle state carries `lg` ("he" | "en" | "fr"; "en" when
  "Watch in English" is on). The watch shows its own words in it and keeps it for the next start;
  before any `lg` (and with an older phone) it uses the strings its system language picked
  (`resources-heb`, `resources-fre`, else English). Connect IQ picks those by system language only,
  so the words live in one JSON table per language (`resources/txt`, loaded with
  `Application.loadResource`), made from the strings XML by `tools/gen-txt.mjs`; `check.mjs` fails
  when a table is stale or misses an id. Under a Chinese, Japanese, Korean, Thai or Vietnamese system
  language the words stay English: the firmware draws those languages with other fonts, with no
  Hebrew (`tools/lang.test.mjs`).
- **Stretch auto pace (v3, `V3-CONTRACTS.md` §14.5):** the watch counts each hold and countdown
  down from the last state, so the session goes on with the phone's screen off. At zero it
  vibrates, waits 1.5 s for a newer state, then sends `ae` / `as` with the step key and shows the
  next boundary at once (from `nrs` / `nd`). START pauses / resumes (READY: starts the first hold),
  DOWN skips, UP adds 10 s (`hold` with the new total, shown at once), BACK undoes, long BACK or
  long UP opens the menu. Vibration only (§9.5 as D54 changed it): every hold starts with 1 short (the
  next side and a new item alike, as a set starts), a PNF cue 1 short, a hold ends 2 short (as a set
  ends), the session ends 3 long. The
  screen: side and hold n/N (or Paused), a big count in a draining ring (green hold, yellow
  countdown, grey paused), heart rate, the item, and "Switch · Left" / "Next: …" / "Last hold". A
  flexibility recording (`ak: stretch`) laps once per item, its seconds summing the item's holds; a
  cool-down is its own `sid`, so its own short activity; no `rec: 1` (T1) records nothing.
- **Recording (v3, phase 2b):** with a v3 phone and Record to Garmin on, the watch records a
  Strength (or Flexibility) activity with a lap per set and developer fields (exercise, set, reps,
  load, seconds; sets, total reps, volume), streams heart rate to the phone every 5 s, shows the
  heart rate in rests and a red dot while recording, saves or discards when the phone ends the
  workout, and saves the part so far when the app exits mid-workout. Details: `V3-CONTRACTS.md` §13.
- **Buttons (v2 phone):** START = start / finish the set; UP / DOWN in rest = reps ±1 (sent half a
  second after the last press, kept on screen until the phone shows it); BACK = undo (leaves the
  app when no workout runs; a second BACK within 2 s, before the first undo shows on the watch, is
  ignored with no "Undo" toast, because the phone would drop it as a copy of the first); long-press
  BACK or hold UP = menu (end rest, end workout with confirmation, exit app). Touch does nothing
  (D53), and during a workout swipes do nothing: only the buttons change reps or undo, so a sleeve
  cannot (the swipe behaviours pass through to an `onSwipe` that ignores them, and BACK acts only on
  a press the watch saw going down).
- **Time of day, fields, rest display (3.2.0, D55–D57):** every screen (idle, workout, stretching,
  DONE, tennis) shows the time of day small and grey at the top centre, the red recording dot on its
  left and the sync dot on its right, in the watch's 12 / 24 h format ("18:42" / "6:42", no am / pm),
  redrawn when the minute changes. Settings › Watch and controls › Watch fields picks the fields and
  their order (`wf`, codes 1–9): the time and the sync dot sit in the status row, the zone ("Z3", the
  watch's own zones) beside the heart rate, and heart rate, set number, exercise number, workout time,
  kcal and the previous set of the exercise share each screen's top line in that order, at most three
  groups with the screen's own word; what does not fit is dropped, never squeezed, and the big number
  never moves. Default: time, set, heart rate, sync dot. Settings › Rest timer › "Count the rest up" and
  "Show the rest's length" (`rd`: bit 1 up, bit 2 total) change the REST and transition counts: from
  0:00 up, and "/ 2:00" smaller after the count; the ring, the last-10 s amber and the overtime "+0:26"
  stay on the time left. The set on screen reads "Set n/N"; the logged set "Set n"; "Exercise n/N" is
  the optional field.
- **Back to the same point (D58):** leaving the app mid-workout keeps the last state shown; the next
  start (within 3 h, v3 sessions only) shows it at once, counted on by the time away, before the phone
  answers or without it; used once, and the phone's first state replaces it without a buzz. A
  recording cannot continue after the app exits: the part so far is saved as a partial activity and
  the next start records part `g + 1`, which the phone merges (Garmin Connect lists the parts
  apart). A tennis match left less than 10 minutes ago that can continue goes straight back to PLAY
  as a new part; later, RESTORE asks as before.
- **Leaving mid-rest:** Exit app sends `{t:'bye', p:1}` first (it exits once that is out, or after
  1 s), and the phone stops counting the watch app as open, so it posts the rest-end alert itself.
  Other ways out (BACK, an edge swipe) send it best effort; when it does not arrive, a rest that
  ends within 75 s of leaving can end with no buzz and no phone alert.
- **Phone:** Garmin Connect installed and the watch paired; Spotter → Settings → Watch and controls
  → Garmin watch on. "Watch in English" there puts the whole watch in English (exercise names and
  its own words); off, the watch follows the app's language (Hebrew, English or French).
- **CI:** runs on pushes (any branch) that change `workout-app/garmin/`, the phone-side app id
  (`src/native/workoutSession.ts`) or the contract (`docs/V2-CONTRACTS.md`). To start a build,
  commit any change to `workout-app/garmin/rebuild.txt` on `claude/workout-tracking-app-ls1czg`
  (the GitHub web editor works), or run `gh workflow run garmin-watch.yml --ref
  claude/workout-tracking-app-ls1czg`. The Actions page has no Run workflow button for it until
  the file is on the default branch (`main`), and may list it under its old name "Forma Garmin
  watch app". The `.prg` files are in the run's artifact `spotter-watch-<run>` (web UI, 30 days);
  a self-check-only run uploads none. Add
  repository secrets `GARMIN_USERNAME` / `GARMIN_PASSWORD` (a free Garmin account with two-step
  verification **off**; the command-line login cannot answer a code). Optional variables
  `GARMIN_SDK_VERSION` (default `9.2.0`, exact, so a new SDK cannot break the build on its own) and
  `GARMIN_AGREEMENT_HASH`. Without secrets the workflow only runs the self-check (and its
  mutation test) and explains this in its summary.
- **CI try (compile or photograph watch code without pushing it):** dispatch
  `.github/workflows/watch-shots.yml` with `base` = a commit on the remote, `patch` = `git diff <base>
  -- workout-app/garmin | gzip -9 | base64 -w0` (at most about 60 000 characters: GitHub limits a
  dispatch's inputs to about 65 000 in all, so for a bigger change push first and send `base` = that
  commit with an empty `patch`), `tag` = a short unique name (the run is titled "Watch try <tag>" and
  has its own concurrency group) and `shots` = false to compile only (the app for epix2pro51mm, 47mm
  and 42mm, then the screenshot gallery, `source/Gallery.mc`; both must compile, about 2–4 min) or
  true to also photograph every gallery step in Hebrew and English (about 9 min). Find the run by its
  title, read its job log (`gh api repos/<owner>/<repo>/actions/jobs/<job>/logs`) and decode the
  shots with `node workout-app/scripts/notif-shots-decode.mjs <log> <dir>`. The commands are in the
  Hebrew section above.
- **Install:** download the artifact `spotter-watch-<run>`, copy `spotter.prg` to `GARMIN/APPS` over
  USB (delete an older `forma.prg` there first: the app's former name, same app id), eject. On macOS use OpenMTP (Finder does not mount MTP).
- **Local build:** VS Code + Monkey C extension + SDK Manager; `monkeyc -d epix2pro51mm -f
  monkey.jungle -o spotter.prg -y developer_key.der -w`. `node workout-app/garmin/tools/check.mjs`
  runs the checks that need no SDK.
- **Sync v4 (D38, `V3-CONTRACTS.md` §15), with a phone whose states carry `cy`:** every press goes in
  one list of the presses the phone has not acknowledged, sent at once and again 1, 2 and 4 s later,
  then every 5 s with no time limit; the phone applies each press once, to the set the watch showed,
  back-dated to the moment it was pressed. The watch shows the phone's state with its unacknowledged
  presses on top, so the screen never snaps back; after a done the next rest shows at once with its set
  and countdown (the phone's `nn` preview). The long buzz and "Phone: <phase>" come only when the phone
  acknowledged a start, done or End rest and shows something else (the card was pressed first, the plan
  changed). Timers count from the phone's own times through a measured clock offset, so both screens
  agree (within 0.2 s in the simulation). A small hollow grey circle at the top, beside the recording
  dot, means a press has waited more than 5 s. Up to 16 presses (about 7 sets) wait for the phone, then
  a press is refused with "Phone not connected"; after one cycle without the phone the rest reads "--"
  and "Next set", where only start and done are taken ("Not now" for the rest). An undo shows
  "Undoing..." and blocks presses until the phone answers ("Undone" / "Not undone"), 10 s at most
  ("Undo waits for phone"). End workout waits until the phone has every press before it. Unsent presses
  survive leaving the app and a phone app restart. Heart-rate batches wait while a press younger than
  10 s does.
- **Link with a 3.0.x phone (no `cy`):** the next message goes as soon as one is out. A start, done, End
  rest or End workout whose delivery fails is sent again after 0.7, 1.4 and 2.8 s, then every 5 s, for
  up to 30 s, and is never dropped to make room; when the queue holds only presses a new one is refused
  with "Phone not connected". An undo that timed out is not sent again (it may still arrive, and two
  copies would undo twice). After a done the next rest shows at once ("--" and "Next set" until the
  phone's state names it); for 8 s states the phone sent before it saw the press are ignored, then the
  phone's state wins with a long buzz and "Phone: <phase>". A state that waited in the watch's mailbox
  from before the app opened is counted forward by its age, and its age counts toward the 75 s after
  which the screen says "Phone not connected" (and the watch asks again every 15 s).
- **Device checks (sync v4, about 20 minutes in one workout; the Hebrew table above):** C1 START in a
  rest, then START ≥ 3 s later: the set the moment the key goes down, with one short buzz, then two
  short buzzes and the next rest at once with the right set and countdown, nothing changing when the
  phone catches up. C2 START twice fast in a
  set and in a rest: three weak ticks, nothing else. C3 the phone card follows each watch press within
  1-2 s. C4 watch next to phone for 10 s in a rest: the countdowns differ by at most 0.5 s. C5 the
  card's start / done: the watch follows within about 2 s, with the same buzz as its own press (one
  short, two short). C6 phone in the locker (or Bluetooth
  off) for two sets: no duplicates, none missing, sensible times; the hollow dot after 5 s and "Phone
  not connected" after 75 s meanwhile. C7 phone screen off and app in the background for a whole rest,
  then a watch press: applied within a few seconds. C8 menu Undo last set, and Cancel set N in a set:
  "Undoing...", then the previous state on both screens and "Undone" (Cancel set brings back the rest
  before it). C9 card and watch pressed at once: both end the same, at most one long buzz on the watch.
  C10 a one-hour workout: battery about as before, vibrations distinct and not annoying. C11 first launch
  after the update: the hint shows once (unless an earlier D38 build showed it). C12 leave the watch app
  right after a press and reopen it; separately force-stop Spotter on the phone and reopen it: no press
  lost or doubled, and the watch stays on sync v4 (no "--" in rests). C13 a tap, a touch and hold and a
  towel on the screen in every state, the menu and the confirm included: nothing happens (D53). C14 START
  held for a second: the set starts (and later ends) when the key goes down, once per press (D54). C15
  the buzzes without looking: start (one short) and done (two short) clearly apart, also in stretching;
  the refused and rest-end buzzes differ from both; note it if they feel weak. C16 the time of day at
  the top on idle, a set, a rest, stretching and tennis, and after switching the watch between 12 and
  24 h: right, changes with the minute, clear of the dots and the ring (D55). C17 every field on, a new
  order, then a workout: the first fields in order, nothing cut or crowded, the big number in place,
  the zone as the watch's zones say (D56). C18 rest counting up with the length, past the end: up from
  0:00 with "/ 2:00", the ring draining, amber in the last 10 s, then "+0:26" without the length (D57).
  C19 leave the watch app mid-rest, reopen after 30 s, again with the phone away: the same rest at
  once, counted on, also without the phone; two parts in Garmin Connect, one workout on the phone
  (D58).
- **Troubleshooting:** app not found → the manifest id must equal `CONNECT_IQ_APP_ID`;
  "Update needed" → protocol mismatch, update the side it names; no vibration → watch sound and
  vibration settings / do not disturb; double buzz → while the watch app is open (it says hello
  at least every 30 s during a workout) the phone posts no rest-end alert for Garmin Connect to
  mirror; if one still comes through (an older watch app), turn Spotter off in Garmin Connect
  notifications; a swipe right exits the app mid-workout → some Garmin firmware always treats the
  left-edge swipe as back; the workout goes on on the phone, reopen Spotter on the watch (or turn the
  touch screen off in the watch's system settings).

Licence: the Android app bundles Garmin's Connect IQ Mobile SDK (`com.garmin.connectiq:ciq-companion-app-sdk` 2.4.0), which is not open source; it is used under the Garmin CONNECT IQ SDK License Agreement and CONNECT IQ Application Developer Agreement (https://developer.garmin.com/connect-iq/sdk/).
