# Short demo: narration script and Arabic subtitles

Video: `Football_Spark_Demo_Short_EN_voice_AR_subs.mp4` (5 min 16 s, 1600×900, H.264 + AAC audio).
Subtitles: `Football_Spark_Demo_Short_AR.srt` (the same Arabic text that is burned into the video).

**How it was made.** The dashboard was driven by Playwright (headless Chromium) on Linux against the real Streamlit app and the project's real gold data; every click, filter and scroll really happened. The English voice is **synthetic** (Kokoro text-to-speech, voice `am_michael`), generated from the script below and placed at the exact time each Arabic subtitle appears. It was not recorded on Windows, and club badges show initials because crest images are not in the repository.

**To record it with a real voice on Windows:** start the dashboard (`.\.venv\Scripts\python.exe -m streamlit run dashboard/app.py`), visit each page once to warm the cache, start Xbox Game Bar (Win + Alt + R, microphone on with Win + Alt + M) or OBS, and read the English column below in order while doing the same actions. Load the `.srt` file in your video editor (or VLC: Subtitle → Add subtitle file) for the Arabic text. Keep each sentence within the time shown so the subtitles stay in sync.

## Intro

| Time | English narration (spoken) | Arabic subtitle (on screen) |
|---|---|---|
| 0:00.9 | This is Football Spark Analytics, our big data project. | هذا مشروع Football Spark Analytics، مشروعنا في مادة البيانات الضخمة (Big Data). |
| 0:05.3 | We processed the complete event data of four European leagues for the 2015/16 season: 1,517 matches and 5.3 million events. | عالجنا بيانات الأحداث الكاملة لأربعة دوريات أوروبية في موسم 2015/16: ‏1,517 مباراة و5.3 مليون حدث. |
| 0:18.4 | The source is StatsBomb Open Data: 3,038 nested JSON files, about 4.3 gigabytes. | مصدر البيانات هو StatsBomb Open Data: ‏3,038 ملف JSON متداخل، بحجم 4.3 جيجابايت تقريبًا. |

## Pipeline

| Time | English narration (spoken) | Arabic subtitle (on screen) |
|---|---|---|
| 0:27.9 | Apache Spark does all the heavy processing, in a medallion pipeline. | يقوم Apache Spark بكل المعالجة الثقيلة، من خلال pipeline على نمط medallion. |
| 0:33.2 | Bronze reads the raw JSON with stored schemas and writes partitioned Parquet. | مرحلة Bronze تقرأ ملفات JSON الخام باستخدام schemas محفوظة، وتكتبها بصيغة Parquet مقسّمة (partitioned). |
| 0:39.0 | Silver applies ten cleaning rules, R1 to R10, and builds clean events, shots, passes and matches. | مرحلة Silver تطبّق عشر قواعد تنظيف من R1 إلى R10، وتبني جداول نظيفة للأحداث والتسديدات والتمريرات والمباريات. |
| 0:46.9 | Gold aggregates them into analytics tables, using Spark SQL, window functions and broadcast joins. | مرحلة Gold تجمّعها في جداول تحليلية باستخدام Spark SQL و window functions و broadcast joins. |
| 0:55.0 | Spark MLlib then trains an expected goals model and a KMeans player clustering. | بعد ذلك يدرّب Spark MLlib نموذج الأهداف المتوقعة (xG) ونموذج KMeans لتجميع اللاعبين. |

## Spark code

| Time | English narration (spoken) | Arabic subtitle (on screen) |
|---|---|---|
| 1:02.1 | This is real code from our project. The league table is built with Spark SQL, ranking teams with RANK over a window partitioned by league. | هذا كود حقيقي من مشروعنا: جدول الدوري يُبنى بـ Spark SQL، ويرتّب الفرق باستخدام RANK على window مقسّمة حسب الدوري. |
| 1:12.2 | We also measured our choices. Reading Parquet took 0.43 seconds, against 3.16 seconds for the raw JSON. | وقمنا أيضًا بقياس اختياراتنا: قراءة Parquet استغرقت 0.43 ثانية، مقابل 3.16 ثانية لملفات JSON الخام. |

## Overview

| Time | English narration (spoken) | Arabic subtitle (on screen) |
|---|---|---|
| 1:29.0 | The dashboard is built with Streamlit. It reads only the gold tables, so it never needs to run Spark. | لوحة التحكم (dashboard) مبنية بـ Streamlit، وتقرأ جداول Gold فقط، لذلك لا تحتاج إلى تشغيل Spark. |
| 1:36.3 | The Overview shows the headline numbers: 1,517 matches, 3,997 goals, and 2.63 goals per match. | صفحة Overview تعرض الأرقام الرئيسية: ‏1,517 مباراة، و3,997 هدفًا، و2.63 هدف في المباراة. |
| 1:51.7 | The league filter applies to every page. Removing Ligue 1 recalculates every figure instantly. | فلتر الدوريات يُطبَّق على كل الصفحات، وعند إزالة Ligue 1 تُعاد حسابات كل الأرقام فورًا. |

## Leagues & Teams

| Time | English narration (spoken) | Arabic subtitle (on screen) |
|---|---|---|
| 2:08.2 | Leagues and Teams rebuilds the final table from the events. Leicester City are champions with 81 points. | صفحة Leagues & Teams تعيد بناء جدول الترتيب النهائي من الأحداث: Leicester City بطلًا برصيد 81 نقطة. |
| 2:21.5 | The title race can also be shown as rolling expected goals difference. | ويمكن أيضًا عرض سباق اللقب بفارق الأهداف المتوقعة (xG difference) المتحرك. |
| 2:28.9 | Our main finding: across all 80 teams, final points correlate with expected goals difference at 0.889, but with possession only at 0.639. For the Premier League alone, it is 0.90. | أهم نتيجة توصلنا إليها: عبر الفرق الثمانين، ترتبط النقاط النهائية بفارق xG بمعامل 0.889، بينما ترتبط بالاستحواذ بمعامل 0.639 فقط. وفي الدوري الإنجليزي وحده يصل المعامل إلى 0.90. |

## Scouting Center

| Time | English narration (spoken) | Arabic subtitle (on screen) |
|---|---|---|
| 3:00.5 | The Scouting Center covers 2,681 player-seasons. Here we raise the minimum minutes and keep only forwards. | صفحة Scouting Center تغطي 2,681 لاعبًا في الموسم. هنا نرفع الحد الأدنى للدقائق ونُبقي المهاجمين فقط. |
| 3:09.8 | Suárez leads with 40 goals, ahead of Higuaín and Ibrahimović with 36. | يتصدّر Suárez برصيد 40 هدفًا، يليه Higuaín و Ibrahimović برصيد 36 هدفًا لكل منهما. |
| 3:17.8 | Player roles come from KMeans clustering. Three clusters gave the best silhouette score, 0.407. | أدوار اللاعبين ناتجة عن تجميع KMeans، وأعطى عدد ثلاث مجموعات أفضل silhouette score وهو 0.407. |

## Match Center

| Time | English narration (spoken) | Arabic subtitle (on screen) |
|---|---|---|
| 3:41.3 | The Match Center replays any match: the score, the match stats, the shot map, and the expected goals race. | صفحة Match Center تعيد عرض أي مباراة: النتيجة، وإحصائيات المباراة، وخريطة التسديدات، وسباق الأهداف المتوقعة (xG race). |

## xG Analytics

| Time | English narration (spoken) | Arabic subtitle (on screen) |
|---|---|---|
| 3:53.4 | Our expected goals model was trained on 37,488 shots, split by match, so no match appears in both training and test data. | درّبنا نموذج xG على 37,488 تسديدة، وقسّمنا البيانات حسب المباراة حتى لا تظهر أي مباراة في بيانات التدريب والاختبار معًا. |
| 4:05.0 | Logistic Regression was selected, with a ROC AUC of 0.800, close to StatsBomb's own model at 0.811. | اخترنا Logistic Regression بقيمة ROC-AUC تساوي 0.800، وهي قريبة من نموذج StatsBomb نفسه (0.811). |
| 4:18.7 | The calibration curve shows that the predicted probabilities follow the real goal rates. | منحنى المعايرة (calibration) يوضّح أن الاحتمالات المتوقعة تتبع معدلات التهديف الحقيقية. |

## Data Quality

| Time | English narration (spoken) | Arabic subtitle (on screen) |
|---|---|---|
| 4:29.7 | Data Quality shows what each cleaning rule changed, per league. For example, goals counted from the events matched every final score. | صفحة Data Quality تعرض ما غيّرته كل قاعدة تنظيف في كل دوري؛ مثلًا، الأهداف المحسوبة من الأحداث طابقت كل النتائج النهائية. |

## Findings

| Time | English narration (spoken) | Arabic subtitle (on screen) |
|---|---|---|
| 4:44.0 | Findings sums up the season. Distance decides goals: 44.7 percent of shots from inside six yards are scored, but only 2.3 percent from beyond twenty-five. | صفحة Findings تلخّص الموسم: المسافة تحسم الأهداف، فـ 44.7% من التسديدات داخل 6 ياردات تتحول إلى أهداف، مقابل 2.3% فقط من أبعد من 25 ياردة. |

## Summary

| Time | English narration (spoken) | Arabic subtitle (on screen) |
|---|---|---|
| 5:02.3 | To conclude: Spark processed 5.3 million events, MLlib gave us an accurate expected goals model, and the dashboard makes everything explorable. | في الختام: عالج Spark ‏5.3 مليون حدث، ومنحنا MLlib نموذج xG دقيقًا، وجعلت لوحة التحكم كل النتائج قابلة للاستكشاف. |
| 5:13.8 | Thank you. | شكرًا لكم. |
