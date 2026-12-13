# كيف تعمل لوحة التحكم (Dashboard)

## 1.1 الفكرة ببساطة

لوحة التحكم هي الواجهة التي يرى فيها المستخدم نتائج المشروع. هي تطبيق ويب مبني بـ **Streamlit** (مكتبة Python لبناء تطبيقات البيانات)، والرسوم البيانية مبنية بـ **Plotly** (رسوم تفاعلية: عند وضع الماوس على أي نقطة تظهر قيمتها).

**أهم نقطة في الشرح:** لوحة التحكم **لا تشغّل Spark**. كل المعالجة الثقيلة حدثت مسبقًا في الـ pipeline، ولوحة التحكم تقرأ فقط جداول **Gold** الصغيرة (حوالي 4.9 ميجابايت) بـ pandas. لذلك تفتح بسرعة، ويمكن تشغيلها على أي جهاز.

```
Raw JSON (4.3 GB) → Bronze → Silver → Gold Parquet (4.9 MB) → Dashboard (pandas + Streamlit)
```

## 1.2 تشغيلها

من مجلد المشروع في PowerShell على Windows:

```
.\.venv\Scripts\python.exe -m streamlit run dashboard/app.py
```

ثم افتحي الرابط `http://localhost:8501` في المتصفح. إذا لم توجد جداول Gold، تعرض الصفحة شاشة إعداد (setup) تشرح الأوامر المطلوبة بدلًا من أن تتوقف بخطأ.

## 1.3 أين الكود؟

| الملف | ماذا يحتوي |
|---|---|
| `dashboard/app.py` | التطبيق كله: الشريط الجانبي وصفحات العرض السبع |
| `dashboard/gold_data.py` | قراءة جداول Gold (`read_gold`، السطر 26) وحساب النتائج المكتوبة في صفحة Findings |
| `dashboard/theme.py` | التصميم: الألوان، بطاقات الـ KPI، العناوين، شكل الرسوم |
| `dashboard/clubs.py` | شعارات الأندية والأعلام (وإذا لم توجد صورة الشعار تظهر الحروف الأولى من اسم النادي) |

دوال الصفحات في `app.py`:

| الصفحة | الدالة | السطر |
|---|---|---:|
| Overview | `page_overview` | 155 |
| Leagues & Teams | `page_leagues` | 253 |
| Scouting Center | `page_players` | 416 |
| Match Center | `page_matches` | 578 |
| xG Analytics | `page_xg` | 669 |
| Data Quality | `page_quality` | 794 |
| Findings | `page_findings` | 891 |

## 1.4 الـ Caching

الدالة `load` (السطر 55 في `app.py`) عليها `@st.cache_data`. معنى ذلك أن كل جدول Gold يُقرأ من القرص مرة واحدة فقط، ثم يبقى في الذاكرة، فيصبح التنقل بين الصفحات سريعًا جدًا (ثانية أو ثانيتان). وبنفس الطريقة تُحمَّل تقارير النموذج وتقرير الجودة (الأسطر 59–74).

## 1.5 الشريط الجانبي (Sidebar)

* **Navigate** (السطر 127): اختيار واحدة من الصفحات السبع.
* **Leagues in view** (السطر 129): فلتر الدوريات. يُطبَّق على **كل الصفحات**. إذا أزلتِ دوريًا، تُعاد حسابات كل الأرقام والرسوم فورًا. صفحتا Leagues & Teams و Match Center تختاران دوريًا واحدًا من الدوريات المحددة هنا.
* ملاحظة أسفل الشريط: الموسم تاريخي (2015/16) وليس مباشرًا، والبيانات من StatsBomb Open Data.

**جملة للعرض:** *"The dashboard never runs Spark. It reads only the small gold tables, cached in memory, so every page loads in a second or two, and one league filter in the sidebar applies to every page."*

# صفحة 1: Overview (نظرة عامة)

![Overview](img/d_overview.jpg)

## الهدف

صورة سريعة عن الموسم كله في شاشة واحدة.

## ماذا تعرض؟

**بطاقات الأرقام الرئيسية (KPIs)** للدوريات المختارة (الأرقام التالية عند اختيار الدوريات الأربعة):

| البطاقة | القيمة | المعنى |
|---|---:|---|
| Matches | 1,517 | عدد المباريات |
| Goals | 3,997 | عدد الأهداف من النتائج النهائية |
| Goals / gm | 2.63 | متوسط الأهداف في المباراة |
| xG / gm | 2.47 | متوسط الأهداف المتوقعة في المباراة (xG من StatsBomb) |
| Shots / gm | 25.0 | متوسط التسديدات في المباراة |
| Conversion | 10.2% | نسبة التسديدات التي أصبحت أهدافًا |
| Pass acc. | 77.2% | نسبة التمريرات الناجحة |

ثم:

* **The leagues:** بطاقة لكل دوري فيها البطل وهدّاف الدوري وأرقام مختصرة.
* **League comparison:** مقارنة الدوريات الأربعة لكل مباراة: الأهداف (La Liga الأعلى بـ 2.74، و Ligue 1 الأقل بـ 2.52)، والتسديدات، ونسبة التحويل، ونسبة التمرير (Serie A الأعلى بحوالي 78%).
* **Goal timing:** الأهداف حسب الدقيقة (أكثرها في آخر ربع ساعة: 918 هدفًا).
* **Home advantage:** نسبة فوز صاحب الأرض والتعادل والفوز خارج الأرض لكل دوري.
* **Key findings:** أهم النتائج مختصرة، والتفاصيل في صفحة Findings.

![Overview (أسفل الصفحة)](img/d_overview_1.jpg)

## التفاعل

* فلتر الدوريات في الشريط الجانبي: جرّبي إزالة Ligue 1، وستتغير كل الأرقام فورًا.
* وضع الماوس على أي عمود في الرسوم يعرض قيمته.

## مصدر البيانات

جداول Gold: ‏`league_comparison` و `team_season` و `player_season` و `home_away` و `goal_timing` و `shot_zones`.

## ماذا تقولين؟

*"The Overview shows the headline numbers for everything in view: 1,517 matches, 3,997 goals, 2.63 goals per match. Below, one card per league and the league comparison: La Liga scores the most, Ligue 1 the least."*

# صفحة 2: Leagues & Teams (الدوريات والفرق)

![Leagues & Teams](img/d_teams.jpg)

## الهدف

جدول الترتيب لكل دوري، وكيف تطوّر سباق اللقب، ومقارنة الفرق.

## ماذا تعرض؟

* **اختيار الدوري** (أزرار أعلى الصفحة): Premier League أو La Liga أو Serie A أو Ligue 1.
* **بطاقات KPI:** البطل ونقاطه وفارق أهدافه (Leicester City: ‏81 نقطة في الدوري الإنجليزي)، وعدد المباريات، وعدد الأهداف، والفريق صاحب أفضل فارق xG، والفارق بين البطل والوصيف (10 نقاط في الدوري الإنجليزي).
* **Table:** جدول الترتيب الكامل. **هذا الجدول أُعيد بناؤه من الأحداث بـ Spark SQL** (الدالة `league_table` في `analytics.py`، مع `RANK() OVER`)، ويطابق الجدول الرسمي. ضعي الماوس على عنوان أي عمود لتظهر تعريفاته.
* **Goals vs xG:** هل سجّل الفريق أكثر أو أقل من فرصه المتوقعة؟
* **xG difference vs points:** العلاقة بين فارق xG والنقاط داخل الدوري المختار (في الدوري الإنجليزي r = 0.90).

![Leagues & Teams: الرسوم](img/d_teams_1.jpg)

* **Head to head:** اختاري فريقين (Team A و Team B) لمقارنة أرقامهما جنبًا إلى جنب، مع **Points race** بين الفريقين.
* **Season progression:** تطوّر الموسم لعدة فرق، مع اختيار المقياس: النقاط التراكمية، أو الترتيب، أو النقاط في آخر 5 مباريات، أو فارق xG في آخر 5 مباريات. هذه الأرقام محسوبة بـ **window functions** في Spark (الدالة `team_form`).

![Head to head و Season progression](img/d_teams_2.jpg)

* **Pass network (season level):** شبكة تمريرات فريق على مدار الموسم. كل نقطة = متوسط مكان اللاعب عند التمرير، وسُمك الخط = عدد التمريرات بين لاعبين. يمكن اختيار الفريق والحد الأدنى للتمريرات بين أي لاعبين.

![Pass network](img/d_teams_3.jpg)

## مصدر البيانات

جداول Gold: ‏`league_table` و `team_season` و `team_form` و `pass_network`.

## ماذا تقولين؟

*"Leagues and Teams rebuilds the final table from the events with Spark SQL, and it matches the real table: Leicester champions with 81 points. The title race can be shown as points, position, form, or rolling xG difference, and there is a season pass network for any team."*

# صفحة 3: Scouting Center (مركز الكشافة)

![Scouting Center](img/d_players.jpg)

## الهدف

البحث عن اللاعبين ومقارنتهم وترتيبهم، كما يفعل كشّاف (scout) في نادٍ.

## ماذا تعرض؟

* **الفلاتر:**
  * **Minimum minutes:** الحد الأدنى للدقائق (الافتراضي 900)، حتى لا يظهر لاعب لعب دقائق قليلة بأرقام مبالغ فيها.
  * **Position group:** الكل، أو مهاجم، أو وسط، أو مدافع، أو حارس.
  * **Team:** فريق معيّن.
  * **Rank by:** المقياس الذي يُرتَّب به اللاعبون (أهداف، xG، تمريرات مفتاحية…).
  * **Search player:** البحث بالاسم.
* **Top players:** بطاقات لأفضل اللاعبين حسب المقياس المختار (Suárez ‏40 هدفًا، Higuaín و Ibrahimović ‏36).
* **Top 15:** رسم بأفضل 15 لاعبًا، بلون الدوري.
* **Scouting profile:** اختيار لاعب (واختياريًا لاعب ثانٍ للمقارنة)، وعرض الـ percentile لكل مقياس مقارنة باللاعبين في نفس مجموعة المركز.

![Top 15 و Scouting profile](img/d_players_1.jpg)

* **Player roles (MLlib KMeans · 11 per-90 features):** الأدوار الثلاثة التي وجدها نموذج KMeans، ورسم **Players by role** (يمكن اختيار المحورين)، و**Cluster centres (z-score)**: ما الذي يميّز كل مجموعة.

![Player roles](img/d_players_2.jpg)

* **Shot map (size = xG):** كل تسديدات اللاعب المختار على الملعب؛ حجم الدائرة = قيمة xG، واللون يميّز الهدف. مع بطاقات: عدد التسديدات، والأهداف، ومجموع xG، ومتوسط xG للتسديدة (مثال Suárez: ‏139 تسديدة، 40 هدفًا، 27.6 xG).

![Shot map](img/d_players_3.jpg)

## مصدر البيانات

جداول Gold: ‏`player_season` (‏2,681 لاعبًا في الموسم) و `shots_map`، ونتائج KMeans في `player_roles_PL_LL_SA_L1`.

## ماذا تقولين؟

*"The Scouting Center covers 2,681 player-seasons. We filter by minutes and position, rank by any metric, compare a player with his position group, see his KMeans role, and his shot map sized by xG."*

# صفحة 4: Match Center (مركز المباريات)

![Match Center](img/d_match.jpg)

## الهدف

إعادة عرض أي مباراة من الـ 1,517 مباراة بالتفصيل.

## ماذا تعرض؟

* **الاختيار:** الدوري، ثم الفريق (أو الكل)، ثم المباراة.
* **رأس المباراة:** الفريقان والنتيجة ومجموع xG لكل فريق.
* **Match stats:** مقارنة إحصائيات الفريقين: الأهداف، و xG، و xG بدون ركلات الجزاء (non-penalty xG)، والتسديدات، والتسديدات على المرمى، ونسبة الاستحواذ (حصة الفريق من الأحداث على الكرة)، والتمريرات، ونسبة التمرير الناجح، والتمريرات التقدمية.
* **Shot map (home → · away ←):** كل تسديدات المباراة؛ الفريق المضيف يهاجم يمينًا والضيف يسارًا، والنجمة ★ = هدف.
* **xG race (★ goal):** مجموع xG التراكمي لكل فريق دقيقة بدقيقة، مع علامة عند كل هدف. يوضّح من صنع فرصًا أكثر ومتى.

![Match stats و xG race](img/d_match_1.jpg)

**ملاحظة مهمة:** شبكة التمريرات (pass network) **ليست** في هذه الصفحة؛ هي في صفحة Leagues & Teams على مستوى الموسم.

## مصدر البيانات

جداول Gold: ‏`team_match_stats` (صف لكل فريق في كل مباراة: 3,034 صفًا) و `shots_map`.

## ماذا تقولين؟

*"The Match Center replays any of the 1,517 matches: the score, the match stats, the shot map, and the xG race, which shows the cumulative expected goals of both teams minute by minute."*

# صفحة 5: xG Analytics (تحليل نموذج xG)

![xG Analytics](img/d_model.jpg)

## الهدف

عرض نموذج الأهداف المتوقعة (xG) الذي دربناه بـ Spark MLlib، ونتائجه بصدق.

## ماذا تعرض؟

* **Model run:** اختيار نسخة التدريب (الافتراضية: الدوريات الأربعة).
* **بطاقات KPI:**

| البطاقة | القيمة | المعنى |
|---|---:|---|
| Best model | Logistic reg. | النموذج صاحب أقل log loss على بيانات الاختبار |
| ROC-AUC | 0.800 | قدرة النموذج على التمييز بين الهدف وغير الهدف (StatsBomb ‏0.811) |
| Log loss | 0.256 | جودة الاحتمالات؛ الأقل أفضل (الـ baseline ‏0.317) |
| Brier | 0.0726 | متوسط مربع الخطأ في الاحتمال؛ الأقل أفضل |
| Test shots | 7,508 | تسديدات الاختبار من 302 مباراة لم يرها النموذج |
| Leaked matches | 0 | لا توجد مباراة في التدريب والاختبار معًا |

* **Method:** ثلاث بطاقات: البيانات (37,488 تسديدة ليست ركلات جزاء)، ومنع الـ leakage (التقسيم حسب المباراة)، والنماذج (LR و Random Forest و GBT مع CrossValidator).
* **Model comparison:** مقارنة النماذج الثلاثة والـ baseline و StatsBomb على بيانات الاختبار.
* **Calibration:** الاحتمال المتوقع مقابل معدل التهديف الحقيقي؛ كلما اقترب الخط من القطر كان النموذج أدق.
* **Feature effects:** أثر كل خاصية في Logistic Regression (مثلًا المسافة الأبعد تقلل احتمال الهدف).

![Model comparison و Calibration و Feature effects](img/d_model_1.jpg)

* **Our xG vs StatsBomb:** كل تسديدة اختبار: قيمتنا مقابل قيمة StatsBomb، مع درجة التوافق.

![Our xG vs StatsBomb](img/d_model_2.jpg)

## مصدر البيانات

تقارير النموذج في `reports/model/xg_metrics_*.json`، وجداول Gold: ‏`xg_calibration_PL_LL_SA_L1` و `xg_test_predictions_PL_LL_SA_L1`.

## ماذا تقولين؟

*"xG Analytics shows the model exactly as trained: Logistic Regression with ROC-AUC 0.800, close to StatsBomb's 0.811, tested on 7,508 shots from 302 unseen matches, with zero matches leaked between training and test."*

# صفحة 6: Data Quality (جودة البيانات)

![Data Quality](img/d_quality.jpg)

## الهدف

إظهار ما فعله التنظيف بشفافية: كل قاعدة وكم صفًا غيّرت في كل دوري.

## ماذا تعرض؟

* **Report:** اختيار تقرير الجودة (الدوريات الأربعة، أو الدوري الإنجليزي وحده).
* **بطاقات KPI:**

| البطاقة | القيمة | المعنى |
|---|---:|---|
| Events | 5,321,459 | الأحداث من Bronze إلى Silver (لم يُفقد أي حدث) |
| Matches | 1,517 | المباريات |
| Duplicates | 0 | أحداث مكررة (R1) |
| Mismatches | 0 | مباريات لا تطابق فيها الأهداف النتيجة (R9) |
| Names fixed | 33,947 | صفوف تم توحيد اسم الفريق فيها (R10، الدوري الفرنسي) |
| No frame | 354 | تسديدات بلا freeze frame، وكلها ركلات جزاء (R8) |

* **Validation (must be 0):** فحوص يجب أن تكون صفرًا: مباريات مكررة، تشكيلات مكررة، عدم تطابق النتائج، مباريات بلا أحداث.
* **Cleaning rules (rows affected):** جدول القواعد R1–R10 وعدد الصفوف المتأثرة في كل دوري، مع رسم **Per 100,000 events** لمقارنة الدوريات بعدل.
* **Missing values (% null · silver tables):** خريطة حرارية (heatmap) لنسبة القيم المفقودة في كل عمود مهم في كل دوري.

![Cleaning rules و Missing values](img/d_quality_2.jpg)

## مصدر البيانات

التقرير `reports/data_quality_PL_LL_SA_L1.json` وملف القيم المفقودة `reports/missing_values_PL_LL_SA_L1.json`، وكلاهما **يكتبه الـ pipeline نفسه** (`src/clean.py`)، وليس مكتوبًا يدويًا.

## ماذا تقولين؟

*"Data Quality makes the cleaning transparent: 5.3 million events checked, zero duplicates, zero score mismatches, 33,947 team names standardised. Every number here is written by the pipeline itself, so it is reproducible."*

# صفحة 7: Findings (النتائج)

![Findings](img/d_findings.jpg)

## الهدف

تلخيص ما يخبرنا به الموسم بلغة بسيطة، مع الدليل.

## ماذا تعرض؟

* **بطاقات النتائج:** كل بطاقة فيها عنوان النتيجة، وشرح قصير، ومصدرها (أي جدول Gold). تُحسب **مباشرةً** من البيانات حسب الدوريات المختارة (الدالة `insights` في `gold_data.py`، السطر 143). أمثلة:
  * فارق xG يفسّر الترتيب أكثر من الاستحواذ (r = 0.889 مقابل 0.639 للفرق الثمانين).
  * المسافة تحسم التهديف (44.7% من داخل 6 ياردات مقابل 2.3% من أبعد من 25 ياردة).
  * أفضلية الأرض موجودة في كل الدوريات.
  * أكثر الأهداف في آخر ربع ساعة.
* **Evidence:** الرسوم التي تدعم النتائج: **xG difference vs points · 80 teams**، و**Conversion by distance**، و**Goals minus xG · biggest gaps** (اللاعبون الذين سجلوا أكثر أو أقل من المتوقع).

![Evidence](img/d_findings_1.jpg)

* **Plain-text findings (for the report):** نص النتائج جاهز للنسخ في التقرير.

## مصدر البيانات

جداول Gold: ‏`team_season` و `home_away` و `goal_timing` و `shot_zones` و `player_season` و `league_comparison` و `league_table`.

## ماذا تقولين؟

*"Findings sums up the season with the evidence next to each statement: chance quality explains the table, distance and pressure decide conversion, home advantage is real everywhere, and many goals come late."*

# أسئلة متوقعة عن لوحة التحكم

**س1. لماذا لا تستخدم لوحة التحكم Spark مباشرةً؟**
لأن البيانات بعد المعالجة صغيرة (4.9 MB في Gold). تشغيل Spark في كل مرة يفتح فيها المستخدم صفحة سيكون بطيئًا جدًا (بدء الـ JVM وحده يأخذ ثواني). Spark يقوم بالعمل الثقيل مرة واحدة، ولوحة التحكم تعرض النتائج فقط.

**س2. كيف تكون الصفحات سريعة؟**
بالـ caching: الدالة `load` عليها `@st.cache_data`، فكل جدول يُقرأ مرة واحدة ويبقى في الذاكرة.

**س3. هل الأرقام في لوحة التحكم مكتوبة يدويًا؟**
لا. كل رقم محسوب من جداول Gold أو من التقارير التي يكتبها الـ pipeline. حتى النتائج المكتوبة في صفحة Findings تُحسب مباشرةً، وتتغير عند تغيير فلتر الدوريات.

**س4. ماذا يحدث لو لم توجد البيانات؟**
تعرض لوحة التحكم شاشة إعداد تشرح الأوامر المطلوبة لتشغيل الـ pipeline، بدلًا من أن تتوقف برسالة خطأ.

**س5. لماذا تظهر الحروف الأولى بدل شعارات الأندية؟**
صور الشعارات ليست في المستودع بعد بسبب حقوق الاستخدام، فتعرض لوحة التحكم الحروف الأولى من اسم النادي كبديل.

**س6. هل لوحة التحكم مختبرة؟**
نعم، هناك اختبارات في `tests/test_dashboard.py` و `tests/test_dashboard_app.py` ضمن الـ 118 اختبارًا الناجحة، وتم فتح الصفحات السبع في متصفح آلي دون أي أخطاء.

**س7. هل البيانات مباشرة (live)؟**
لا. هو موسم تاريخي (2015/16)، ومكتوب ذلك في الشريط الجانبي وأعلى صفحة Overview.

**س8. أين شبكة التمريرات؟**
في صفحة Leagues & Teams، على مستوى الموسم لكل فريق، وليست في Match Center.
