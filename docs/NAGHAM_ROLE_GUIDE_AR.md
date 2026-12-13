# 1. الدور والمسؤوليات والمساهمات الموثّقة

**الاسم:** نغم حسن (Nagham Hassan)
**الدور المُسند:** Data Preprocessing & Spark Data Processing (المعالجة المسبقة للبيانات ومعالجة البيانات باستخدام Spark)

## 1.1 ما الذي يشمله هذا الدور؟

في العرض والمناقشة أنتِ مسؤولة عن كل ما يحدث بين الملفات الخام (raw files) والجداول الجاهزة للتحليل:

| المجال | ما يجب أن تستطيعي شرحه | الكود الأساسي |
|---|---|---|
| البيانات الخام | مصدر البيانات، محتوى الملف الواحد، حجم البيانات | `scripts/download_statsbomb.py` و `data/raw/` |
| جلسة Spark | كيف يبدأ Spark وكيف تم ضبطه ليعمل على جهاز laptop | الدالة `get_spark` في `src/utils.py` |
| طبقة Bronze | قراءة 3,038 ملف JSON مباشرةً داخل Spark، الـ stored schemas، الـ broadcast join، كتابة Parquet مقسّمة، فحص schema drift | `src/bronze.py` |
| طبقة Silver | قواعد التنظيف R1–R10، تسطيح البيانات (flattening)، جداول التسديدات والتمريرات والمباريات ودقائق اللعب | `src/clean.py` |
| جودة البيانات | القيم المفقودة، التكرارات، السجلات غير الصالحة، التحقق، تقرير الجودة | `quality_report` و `missing_values` في `src/clean.py`، والتقرير `reports/data_quality_PL_LL_SA_L1.md` |
| معالجة Spark لطبقة Gold | الـ filtering والـ joins والـ group-by aggregations والـ window functions والـ Spark SQL التي تحوّل Silver إلى Gold | `src/analytics.py` (الدوال الخاصة بالفرق واللاعبين) |
| الاختبارات التي تثبت ذلك | ماذا يختبر كل test خاص بالمعالجة المسبقة | `tests/test_bronze.py` و `tests/test_clean.py` |

نماذج التعلم الآلي (xG و KMeans) ونتائج الـ EDA ولوحة التحكم (dashboard) مسؤولية زملائك. يكفي أن تعرفي كيف تغذّي جداولك هذه الأجزاء (جملة واحدة لكل منها)، ولستِ مطالبة بالدفاع عن تفاصيلها الداخلية.

## 1.2 الدور المُسند مقابل المساهمات البرمجية الموثّقة

طلبتِ التمييز بين الأمرين، وهذا ما يُظهره سجل Git بالضبط (تم الفحص بـ `git log` بتاريخ 13 ديسمبر 2026):

| الدليل | ما يُظهره |
|---|---|
| الـ commits التي مؤلفها **Nagham Hassan** | 3 commits: عمليات دمج (merge) لطلبات السحب (pull requests) رقم 1 و2 و3 بتاريخ 12 ديسمبر 2026. لا تحتوي هذه الـ commits على كود مكتوب يدويًا؛ الدمج يعني أنكِ راجعتِ العمل وقبلتِ إدخاله في الفرع الرئيسي. |
| `src/bronze.py` | أُنشئ في الـ commit `34e5373` (12 ديسمبر 2026)، واسم المؤلف **Claude** (مساعد برمجة بالذكاء الاصطناعي)، على الفرع `project-thread-5zythg` الذي وصل إلى الفرع الرئيسي عبر طلبات السحب التي دمجتِها. |
| `src/clean.py` | أُنشئ في `bbdef6b` وتم تعديله في `b27fa5c` (قاعدة R10) و`7ec5724` (التقرير لكل دوري، القيم المفقودة، إبقاء الـ null كما هو)؛ كلها باسم **Claude** ودُمجت عبر طلبات السحب الخاصة بكِ. |
| `src/utils.py` | أُنشئ في الـ commit الأول للمستودع (`c00daac`، Senaye Weldebrehan)، وأضاف Ahmed Hesham تعليقات شرح (`b7f529d`)، وآخر تعديل في `34e5373` (Claude). |
| `src/ingestion.py` و `src/transformations.py` | الـ pipeline الأصلي (baseline) من الـ commit الأول. محفوظ للمقارنة، ولا يستخدمه الـ pipeline النهائي. |

**ماذا يعني هذا في المناقشة؟** قدّمي نفسك على أنكِ عضو الفريق المسؤول عن مرحلة المعالجة المسبقة ومعالجة البيانات بـ Spark: تفهمينها، وتستطيعين تشغيلها، ودمجتِها، وتستطيعين الدفاع عن كل قرار فيها. **لا** تقولي "كتبتُ كل سطر في `clean.py`" إلا إذا كان لديكِ دليل خارج Git (مثل ملاحظاتك أو مسوّداتك السابقة). وإذا سأل الدكتور عن طريقة كتابة الكود، فأجيبي بصدق وفق قواعد مادتكم بخصوص استخدام الذكاء الاصطناعي. جملة آمنة يمكنكِ استخدامها: *"This stage was my responsibility. The code was developed with an AI coding assistant on my branch; I reviewed it, merged it, and I can explain every function and every number it produces."*

# 2. البيانات الأصلية

## 2.1 المصدر

**StatsBomb Open Data** على GitHub، وهي مجانية للاستخدام البحثي غير التجاري مع ذكر المصدر (attribution). نستخدم موسم 2015/16 (`season_id = 27`) لأربعة دوريات، معرّفة في `src/config.py` (الأسطر 34–37):

| الرمز | الدوري | competition_id | المباريات | الأحداث (events) |
|---|---|---:|---:|---:|
| PL | Premier League | 2 | 380 | 1,313,773 |
| LL | La Liga | 11 | 380 | 1,295,354 |
| SA | Serie A | 12 | 380 | 1,353,739 |
| L1 | Ligue 1 | 7 | **377** | 1,358,593 |
| | **الإجمالي** | | **1,517** | **5,321,459** |

الدوري الفرنسي فيه 377 مباراة بدلًا من 380 لأن StatsBomb لم تنشر ثلاث مباريات. هذه خاصية في المصدر نفسه، وليست بيانات فقدناها أثناء التنظيف.

## 2.2 شكل الملفات الخام

السكربت `scripts/download_statsbomb.py` يحمّل الملفات (باستخدام مكتبات Python القياسية فقط، دون API key):

* `data/raw/matches/<competition_id>_27.json`: أربعة ملفات، ملف لكل دوري، وكل ملف مصفوفة JSON بالمباريات (الفريقان، النتيجة، التاريخ، الملعب، الحكم)؛
* `data/raw/events/<match_id>.json`: ‏1,517 ملفًا، ملف لكل مباراة، وكل ملف مصفوفة من حوالي 3,500 حدث؛
* `data/raw/lineups/<match_id>.json`: ‏1,517 ملفًا، تشكيلتا الفريقين مع فترات تمركز كل لاعب (position spells).

الإجمالي: 4 + 1,517 × 2 = **3,038 ملفًا بحجم 4.3 جيجابايت** (حسب الأمر `du -sh data/raw`).

الحدث الواحد عبارة عن كائن JSON **متداخل (nested)**: فيه حقول مشتركة (`id` و `index` و `period` و `minute` و `second` و `type` و `team` و `player` و `location` = [x, y]) بالإضافة إلى جزء خاص بنوع الحدث، مثل `pass` (المستلم، مكان النهاية، النتيجة، الارتفاع) أو `shot` (النتيجة، `statsbomb_xg`، جزء الجسم، و`freeze_frame` وهو مصفوفة بمواقع كل اللاعبين الظاهرين لحظة التسديد). أبعاد الملعب 120 × 80 وحدة، والمرمى المهاجَم عند x = 120 وبين y = 36 و44 (`config.py`، الأسطر 42–44).

**شرح مبسّط للدكتور:** *"Each match is one JSON file with about 3,500 events. Each event says who did what, where and when, with extra nested details depending on the event type. Across four leagues that is 5.3 million nested records in 3,038 files."*

# 3. طبقات الـ Medallion pipeline الأربع

## 3.1 الفكرة ببساطة

**الـ Medallion architecture** تعني تخزين البيانات في طبقات، كل طبقة أعلى جودة من التي قبلها. كل طبقة تُكتب على القرص، فيمكن إعادة تشغيل أي مرحلة دون تكرار المراحل السابقة، ويمكن تتبّع أي رقم إلى مصدره.

| الطبقة | المجلد | الحجم | ماذا تحتوي | من يكتبها |
|---|---|---:|---|---|
| Raw | `data/raw` | 4.3 GB | ملفات JSON كما حُمّلت تمامًا، ولا تُعدَّل أبدًا | `scripts/download_statsbomb.py` |
| Bronze | `data/processed/bronze` | 592 MB | نسخة Parquet كاملة دون فقد (lossless) بنفس البنية المتداخلة، مع مفاتيح الدوري | `src/bronze.py` |
| Silver | `data/processed/silver` | 402 MB | جداول نظيفة ومسطّحة ومحددة الأنواع: events و shots و passes و matches و player_minutes | `src/clean.py` |
| Gold | `data/processed/gold` | 4.9 MB | جداول ملخّصة صغيرة للـ EDA والتعلم الآلي ولوحة التحكم | `src/analytics.py` |

**لماذا استخدمناها؟** قراءة JSON الخام بطيئة والاستعلام عليه صعب؛ والتحليل يحتاج جداول مسطّحة ونظيفة؛ والمناقشة تحتاج إمكانية التتبّع ("من أين جاء هذا الرقم؟"). الفصل بين الطبقات يحقق الثلاثة.

**ماذا يحدث للحجم؟** ‏4.3 جيجابايت JSON تصبح 592 ميجابايت Parquet مضغوطة وعمودية (نفس المعلومات)، ثم 402 ميجابايت جداول نظيفة، ثم 4.9 ميجابايت من النتائج. هذا التقلّص هو سبب أن Spark مطلوب في البداية فقط، وأن لوحة التحكم تستطيع استخدام pandas.

## 3.2 طبقة Bronze: ماذا يحدث؟

الأمر: `python src/bronze.py --leagues PL LL SA L1`

1. قراءة ملفات المباريات الأربعة باستخدام stored schema، وإضافة `competition_id` و `season_id` واسم الدوري.
2. بناء جدول مفاتيح صغير (`match_id, competition_id, season_id, league`، ‏1,517 صفًا) وتخزينه في الذاكرة بـ `cache()`.
3. فحص **schema drift**: استنتاج الـ schema من عيّنة من الملفات الخام، والإبلاغ عن أي حقل غير موجود في الـ schema المحفوظ.
4. قراءة كل ملفات الأحداث والتشكيلات بالـ stored schemas، وأخذ `match_id` من اسم الملف، وإضافة مفاتيح الدوري بـ **broadcast join**.
5. الكتابة بصيغة Parquet مقسّمة (partitioned) حسب `competition_id` و `season_id`.

النتيجة: bronze/matches فيه 1,517 صفًا، وbronze/events فيه 5,321,459 صفًا (46 عمودًا، وما زال متداخلًا)، وbronze/lineups فيه 3,034 صفًا (تشكيلتان لكل مباراة).

## 3.3 طبقة Silver: ماذا يحدث؟

الأمر: `python src/clean.py --leagues PL LL SA L1`

1. قراءة Bronze مع filter على الدوريات المختارة والموسم 27 (partition pruning).
2. بناء اسم موحّد (canonical) واحد لكل team id وتوحيد الأسماء (R10).
3. حذف الأحداث المكررة حسب الـ id (R1).
4. بناء خمسة جداول مسطّحة: `events` (28 عمودًا، القواعد R2 و R3 و R6 و R7)، و`shots` (خصائص هندسية وخصائص الـ freeze frame، القاعدة R8)، و`passes` (R4 و R5)، و`matches` (عمود النتيجة)، و`player_minutes` (من التشكيلات).
5. كتابة كل جدول بصيغة Parquet مقسّمة حسب الدوري والموسم.
6. إعادة قراءة Silver وإنتاج تقرير الجودة وتقرير القيم المفقودة (R9 وكل الأعداد).

النتيجة: events = ‏5,321,459، و shots = ‏37,888، و passes = ‏1,481,813، و matches = ‏1,517، و player_minutes = ‏57,665.

## 3.4 طبقة Gold: ماذا يحدث؟

الأمر `python src/analytics.py --leagues PL LL SA L1` يقرأ جداول Silver ويطبّق عليها filter و join و aggregation لتصبح جداول صغيرة مثل `league_table` (80 صفًا، صف لكل فريق)، و`team_match_stats` و`team_form` (3,034 صفًا، صف لكل فريق في كل مباراة)، و`player_season` (2,681 صفًا). كل جدول Gold يُكتب مقسّمًا حسب `competition_id` (الدالة `write_gold`، السطر 273 في `analytics.py`). القسم 8 يشرح عمليات Spark المستخدمة.

# 4. قواعد التنظيف R1–R10 بالتفصيل

القواعد العشر مكتوبة في الـ docstring أعلى `src/clean.py` (الأسطر 12–24)، وكل قاعدة لها عدد في تقرير الجودة. الأعداد التالية من `reports/data_quality_PL_LL_SA_L1.md` بالترتيب (PL / LL / SA / L1).

## R1: تكرار رقم الحدث (Duplicate event id)

* **المشكلة:** ظهور نفس الحدث (نفس `id`) مرتين يعني حساب التمريرة أو التسديدة أو الهدف مرتين.
* **القرار:** الإبقاء على صف واحد لكل id، وهو الأول حسب `match_id` ثم `index`.
* **الكود:** `duplicate_ids` (السطر 66) و`dedupe_events` (السطر 71). الدالة `duplicate_ids` تعمل groupBy على عمود `id` فقط، وتُبقي الـ ids التي تكررت أكثر من مرة. إذا لم يوجد أي تكرار، ترجع `dedupe_events` البيانات كما هي؛ وإلا ترقّم النسخ بـ `row_number()` على window مقسّمة حسب `id` وتُبقي رقم 1.
* **لماذا كُتبت هكذا؟** تشغيل window على 5.3 مليون صف كامل ومتداخل عملية مكلفة. الفحص أولًا بـ groupBy على عمود واحد رخيص، فلا تعمل الخطوة المكلفة إلا عند الحاجة.
* **النتيجة:** 0 / 0 / 0 / 0 تكرار. ومع ذلك القاعدة ضرورية: فهي تثبت عدم وجود تكرار، وتحمي من أي تحميل خاطئ مستقبلًا. يختبرها `test_duplicates_dropped`.
* **قولي:** *"We check for duplicate event ids with a cheap group-by on the id column; only if one exists do we run the window function. In our data there were zero."*

## R2: موقع خارج الملعب

* **المشكلة:** عدد قليل من الأحداث له إحداثيات خارج النطاق 0–120 × 0–80، فتظهر النقاط خارج الملعب المرسوم وتتشوّه حسابات المسافة.
* **القرار:** قصّ القيمة إلى حدود الملعب (clip) ووضع علامة `flag_location_clipped`؛ أما **الموقع المفقود فيبقى null**.
* **الكود:** `_clip` (السطر 51) و`clean_events` (السطر 123). الدالة `_clip` تستخدم `least(greatest(c, lo), hi)` داخل `when(c.isNull(), null)`.
* **الخطأ الذي تمنعه:** الدالتان `greatest` و`least` في Spark تتجاهلان الـ null، فبدون هذا الشرط سيتحوّل الموقع المفقود بصمت إلى 0 (راية الركنية). يختبر ذلك `test_missing_location_stays_null`.
* **النتيجة:** 3 / 9 / 1 / 2 = 15 حدثًا تم قصّها. وهناك 37,460 حدثًا بلا موقع أصلًا (أنواع غير مكانية مثل التبديلات)، وتم الإبقاء عليها.

## R3: مدة سالبة

* **المشكلة:** مدة أقل من صفر مستحيلة فيزيائيًا.
* **القرار:** تحويلها إلى null ووضع علامة `flag_negative_duration`.
* **الكود:** في `clean_events`: ‏`F.when(F.col("duration") < 0, None).otherwise(F.col("duration"))`.
* **النتيجة:** 2 / 2 / 0 / 1 = 5 أحداث. يختبرها `test_negative_duration_becomes_null`.

## R4: نتيجة التمريرة null تعني Complete

* **المشكلة:** في بيانات StatsBomb، التمريرة الناجحة **ليس لها** حقل outcome أصلًا؛ فقط التمريرات الفاشلة لها نتيجة (Incomplete أو Out أو Pass Offside أو Unknown). لو تعاملنا معها بسذاجة لظهرت كل تمريرة ناجحة كبيانات مفقودة.
* **القرار:** تحويل null إلى "Complete" (قاعدة موثّقة من StatsBomb).
* **الكود:** في `build_passes` (السطر 204): ‏`F.coalesce(F.col("pass.outcome.name"), F.lit("Complete"))`.
* **النتيجة:** 1,136,687 تمريرة من أصل 1,481,813 أصبحت Complete بعد التحويل. يختبرها `test_null_pass_outcome_recoded_complete`.

## R5: نتيجة التمريرة "Unknown"

* **المشكلة:** 9,620 تمريرة (1,961 / 2,465 / 2,699 / 2,495) نتيجتها "Unknown"، أي لا نعرف إن نجحت أم لا.
* **القرار:** الإبقاء عليها (فقد حدثت وتُحسب كتمريرات)، لكن استبعادها من نسبة نجاح التمرير عبر العمود `outcome_known`.
* **الكود:** في `build_passes`: ‏`(outcome != "Unknown").alias("outcome_known")`؛ وفي Gold تُحسب نسبة النجاح = الناجحة ÷ المعروفة (في `team_match_stats` و`player_season`).

## R6: الحقلان under_pressure و counterpress عندما يكونان null يعنيان false

* **المشكلة:** هذه الحقول المنطقية (boolean) لا تظهر في البيانات إلا عندما تكون قيمتها true.
* **القرار:** تحويل null إلى false باستخدام `F.coalesce("under_pressure", F.lit(False))`.
* **النتيجة:** 1,124,389 حدثًا تحت الضغط، والباقي أصبح false. يختبرها `test_null_under_pressure_means_false_and_system_events_flagged`.

## R7: أحداث بلا لاعب (system events)

* **المشكلة:** أحداث مثل Starting XI و Half Start و Half End ليس لها لاعب.
* **القرار:** الإبقاء عليها في جدول `events` (لأنها تحدد الخط الزمني للمباراة)، مع علامة `is_system_event = player is null`، واستبعادها من إحصائيات اللاعبين والاستحواذ.
* **النتيجة:** 4,737 / 4,853 / 5,309 / 5,494 = 20,393 حدثًا.

## R8: تسديدات بلا freeze frame

* **المشكلة:** 354 تسديدة (73 / 81 / 117 / 83) ليس لها freeze frame.
* **ما اكتشفناه:** الـ 354 كلها ركلات جزاء (السطر R8b في التقرير)، وStatsBomb تسجّلها دون freeze frame.
* **القرار:** الإبقاء على التسديدة، وجعل خصائص الـ freeze frame قيمة null بدلًا من رقم خاطئ.
* **الكود:** في `build_shots` (السطر 160). الدالة `size()` في Spark ترجع −1 للمصفوفة الـ null، لذلك يضع الكود صراحةً `opponents_in_cone` و`opponents_within_5y` = null عندما تكون `has_freeze_frame` = false.

## R9: التحقق من النتيجة

* **المشكلة:** لو كانت هناك أحداث مفقودة أو مكررة، فلن تطابق الأهداف الموجودة في الأحداث النتيجة الرسمية.
* **القرار:** هذه قاعدة تحقق فقط، ويجب أن يكون العدد صفرًا.
* **الكود:** `score_mismatches` (السطر 299): الأهداف = التسديدات التي `is_goal = 1` في الأشواط 1–4 (دون ركلات الترجيح) + أحداث "Own Goal For" (التي تُسجَّل للفريق المستفيد)؛ ثم groupBy حسب المباراة والفريق؛ ثم join مع الفريقين المضيف والضيف في `matches`؛ ثم الإبقاء على المباريات غير المتطابقة.
* **النتيجة:** 0 / 0 / 0 / 0. كل النتائج النهائية للـ 1,517 مباراة أُعيد حسابها من الأحداث بشكل صحيح. هذا أقوى دليل منفرد على أن البيانات بعد التنظيف كاملة.

## R10: فريق واحد بأكثر من اسم

* **المشكلة:** في الدوري الفرنسي يظهر نفس الـ team id بطريقتين في الكتابة (Marseille و Caen)، فينقسم النادي الواحد إلى ناديين في أي groupBy.
* **القرار:** اسم موحّد واحد لكل team id، مأخوذ من ملف المباريات.
* **الكود:** `canonical_team_names` (السطر 84) تبني خريطة id → اسم من الفريقين المضيف والضيف؛ و`standardise_team_names` (السطر 107) تعيد كتابة `team.name` و`possession_team.name` باستخدام broadcast join، وتستخدم `withField` لتغيير حقل واحد داخل الـ struct المتداخل؛ و`standardise_lineup_names` (السطر 118) تفعل الشيء نفسه للتشكيلات.
* **النتيجة:** 0 / 0 / 0 / **33,947** صفًا تم تغيير اسم الفريق فيها، كلها في الدوري الفرنسي. يختبرها `test_r10_team_names_standardised_by_id`.

# 5. القيم المفقودة والتكرارات والسجلات غير الصالحة والتحقق

## 5.1 القيم المفقودة (Missing values)

**ببساطة:** القيمة المفقودة (null) هي حقل بلا قيمة، والـ null ليس خطأً دائمًا.

**سياستنا:** لا نملأ أبدًا قيمة لا نعرفها. تبقى الـ null كما هي إلا إذا حددت قاعدة معناها (R4 و R6)، ونعدّها لكل عمود ولكل دوري بالدالة `missing_values` (السطر 392) للأعمدة المذكورة في `MISSING_COLUMNS` (السطر 280). الدالة تحسب كل أعداد الـ null للجدول في **مرور واحد (one pass)** على البيانات: ‏`groupBy("league").agg(sum(isNull))` لكل عمود.

| الجدول.العمود | عدد الـ null ‏(PL / LL / SA / L1) | لماذا ليس خطأ |
|---|---|---|
| events.player | 4,737 / 4,853 / 5,309 / 5,494 | أحداث نظام (R7) |
| events.x | 8,077 / 9,182 / 10,078 / 10,123 | أحداث غير مكانية |
| events.duration | حوالي 26% في كل دوري | الأحداث اللحظية ليس لها مدة |
| shots.opponents_in_cone | 73 / 81 / 117 / 83 | ركلات جزاء بلا freeze frame ‏(R8) |
| passes.recipient | 28,294 / 35,948 / 15,455 / 16,241 | التمريرة لم تصل إلى زميل |
| passes.body_part | حوالي 7–8% | لا يُسجَّل لبعض أنواع التمرير |
| matches.referee | 0 / 19 / 0 / 30 | لم ينشره المصدر |
| matches.stadium | 0 / 0 / 0 / 5 | لم ينشره المصدر |

الأعمدة الأساسية التي يجب ألا تكون null أبدًا (النتائج، التواريخ، `statsbomb_xg`، مكان نهاية التسديدة) فيها صفر null.

## 5.2 التكرارات (Duplicates)

ثلاثة فحوص للتكرار، وكلها صفر: تكرار رقم الحدث (R1)، وتكرار رقم المباراة في ملف المباريات (`duplicate_match_id`)، وتكرار تشكيلة نفس الفريق في نفس المباراة (`duplicate_lineup`)، وكلها داخل `quality_report` (السطر 315).

## 5.3 السجلات غير الصالحة (Invalid records)

القيم غير الصالحة تُصحَّح وتُعلَّم وتُعدّ، ولا تُحذف بصمت أبدًا: مواقع خارج الملعب (R2، ‏15)، ومدد سالبة (R3، ‏5)، وأسماء فرق غير متسقة (R10، ‏33,947).

## 5.4 فحوص التحقق (Validation)

* R9: أهداف الأحداث = النتيجة النهائية في كل الـ 1,517 مباراة؛
* `matches_without_events` = 0: كل مباراة لها ملف أحداث؛
* `events_silver_rows` = `events_raw_rows` = ‏5,321,459: لم يُفقد أي حدث بين Bronze و Silver؛
* schema drift (في Bronze): يتم الإبلاغ عن الحقول الموجودة في الملفات الخام وغير الموجودة في الـ schema المحفوظ.

**قولي:** *"Our rule was: never delete or invent data silently. Every rule is counted per league in a report generated by the pipeline itself, and the final check, that goals in the events reproduce every official score, came out at zero mismatches."*

# 6. كيف تتغير البيانات في كل مرحلة

| المرحلة | عدد الصفوف | الشكل | مثال لسجل واحد |
|---|---:|---|---|
| JSON الخام | 5,321,459 حدثًا في 1,517 ملفًا | JSON متداخل، نص بلا أنواع | `{"id": "...", "type": {"id": 30, "name": "Pass"}, "location": [61.0, 40.1], "pass": {...}}` |
| Bronze events | 5,321,459 | Parquet، ‏46 عمودًا رئيسيًا، ما زال متداخلًا، الأنواع من الـ stored schema، مع `match_id` و `competition_id` و `season_id` و `league` | نفس المحتوى لكن عمودي ومضغوط |
| Silver events | 5,321,459 | مسطّح، 28 عمودًا: `type` و `team` و `player` و `x` و `y` و `duration` والعلامات | `type = "Pass", team = "Leicester City", x = 61.0, y = 40.1, under_pressure = false` |
| Silver passes | 1,481,813 | صف لكل تمريرة مع `outcome` و `completed` و `outcome_known` و `is_progressive` | `outcome = "Complete", completed = true` |
| Silver shots | 37,888 | صف لكل تسديدة مع `distance` و `angle` و `opponents_in_cone` و `is_goal` | |
| Silver player_minutes | 57,665 | صف لكل لاعب في كل مباراة | `minutes = 90.0, started = true` |
| Gold league_table | 80 | صف لكل فريق | `Leicester City, played 38, points 81, position 1` |
| Gold player_season | 2,681 | صف لكل لاعب وفريق | أهداف، xG، تمريرات، معدلات لكل 90 دقيقة |

عدد صفوف الأحداث ثابت من Raw إلى Silver: التنظيف صحّح القيم لكنه لم يحذف شيئًا (لم توجد تكرارات). التقليل يحدث في Gold عن طريق التجميع (aggregation).

# 7. الـ PySpark DataFrames والتحويلات (Transformations)

## 7.1 المفاهيم ببساطة

| المفهوم | المعنى البسيط | أين في الكود |
|---|---|---|
| SparkSession | نقطة الدخول التي تشغّل Spark | `utils.get_spark` (السطر 15) |
| DataFrame | جدول موزّع له schema | كل دالة في bronze.py و clean.py تستقبل DataFrame وترجع DataFrame |
| Transformation | خطوة تصف DataFrame جديدًا (`select` و `filter` و `withColumn` و `join` و `groupBy`)؛ وهي **lazy**: لا يُنفَّذ شيء بعد | مثل `clean_events` |
| Action | خطوة تجعل Spark ينفّذ فعلًا (`count` و `collect` و `write`) | `write(...)` و `.count()` في التقرير |
| Lazy evaluation | يبني Spark خطة من كل التحويلات ويحسّنها قبل التنفيذ | بناء Silver كله يُنفَّذ عند `.write` |
| Partition | جزء من الـ DataFrame تعالجه مهمة (task) واحدة | Parquet مقسّم حسب الدوري والموسم |

## 7.2 جلسة Spark (الدالة `utils.get_spark`، السطر 15)

* `master("local[*]")`: استخدام كل أنوية المعالج في الجهاز (فقط عند عدم وجود إعدادات spark-submit)؛
* `spark.driver.memory` = ‏4g (ويمكن تغييرها بالمتغير `FSA_DRIVER_MEMORY`)؛
* `spark.sql.shuffle.partitions` = ‏8 بدلًا من القيمة الافتراضية 200، لأن 200 جزء صغير جدًا يضيّع الوقت على laptop؛
* `spark.sql.sources.partitionOverwriteMode = dynamic`: إعادة تشغيل دوري واحد تستبدل أجزاء هذا الدوري فقط؛
* المنطقة الزمنية للجلسة UTC، وتفعيل Arrow لتحويل سريع من Spark إلى pandas.

## 7.3 التحويلات المستخدمة في المعالجة المسبقة

| التحويل | ماذا يفعل | مثال من الكود |
|---|---|---|
| `spark.read.schema(...).json(files)` | قراءة JSON بـ stored schema دون استنتاج | `read_matches` و `read_per_match` |
| `withColumn` | إضافة عمود أو استبداله | `match_id` من اسم الملف؛ `league` من خريطة |
| `input_file_name()` + `regexp_extract` | من أي ملف جاء الصف ← رقم المباراة | `read_per_match` (السطر 64) و `match_id_from_path` |
| `select` + `alias` | تسطيح الحقول المتداخلة إلى أعمدة | في `clean_events`: ‏`F.col("type.name").alias("type")` |
| `filter` | الإبقاء على الصفوف حسب شرط | في `build_shots`: ‏`type.name == "Shot"` |
| `when / otherwise` و `coalesce` | قيم شرطية وقيم افتراضية للـ null | R3 و R4 و R6 |
| `join(F.broadcast(small), ...)` | ربط جدول كبير بجدول صغير دون shuffle | مفاتيح الدوري (Bronze)، أسماء الفرق (R10) |
| `unionByName` | دمج DataFrame فوق آخر حسب أسماء الأعمدة | الفريق المضيف والضيف في `canonical_team_names` |
| `explode` و `explode_outer` | صف لكل عنصر في المصفوفة | التشكيلة ← اللاعبون ← فترات التمركز (`build_player_minutes`) |
| Window مع `row_number` و `first` | ترتيب الصفوف داخل مجموعة | حذف التكرار في R1؛ المركز الرئيسي للاعب في المباراة |
| Higher-order functions مثل `filter` و `transform` و `size` على المصفوفات | العمل داخل المصفوفة دون explode | خصائص الـ freeze frame في `build_shots` |
| `withField` | تغيير حقل واحد داخل struct | R10 على `team.name` |
| `groupBy().agg()` | التجميع | تقرير الجودة، القيم المفقودة، الدقائق |
| `write.partitionBy().parquet()` | تخزين النتائج | كل الطبقات |

# 8. الـ Filtering والـ Aggregations وعمليات Spark الأخرى

## 8.1 الـ Filtering والـ Partition pruning

الدالة `clean.run` (السطر 443) تقرأ Bronze بشرط `competition_id.isin(...) & season_id == 27`. ولأن Bronze مقسّم حسب هذين العمودين، يقرأ Spark المجلدات المختارة فقط (**partition pruning**)، والأعمدة المطلوبة فقط (**column pruning**، وهي ميزة في Parquet). القياس الذي أجريناه (`reports/benchmarks.md`، على Premier League، أفضل نتيجة من 3 تشغيلات): عدّ الأحداث حسب النوع استغرق **3.16 ثانية من JSON الخام** و **0.43 ثانية من Bronze Parquet**.

## 8.2 الـ Broadcast joins

الـ join العادي يعمل shuffle للجدولين عبر الـ cluster حسب مفتاح الربط. أما عندما يكون أحد الجدولين صغيرًا، فيرسل Spark نسخة منه إلى كل مهمة (**broadcast hash join**)، فلا يتحرك الجدول الكبير أبدًا. استخدمنا ذلك لربط جدول المفاتيح (1,517 صفًا) بـ 5.3 مليون حدث في Bronze، ولخريطة أسماء الفرق في R10. القياس: join بين التمريرات والمباريات استغرق **0.44 ثانية بـ broadcast مقابل 0.60 ثانية بـ sort-merge**.

## 8.3 الـ Caching

الدالة `cache()` تحفظ الـ DataFrame في الذاكرة عندما يُستخدم أكثر من مرة: جدول المفاتيح في Bronze، والأسماء الموحّدة في Silver، وجدول الأحداث المختصر و`team_match_stats` في Gold. القياس: ثلاث aggregations على أحداث مفلترة استغرقت **0.90 ثانية دون cache و 0.43 ثانية بعد `cache()`**.

## 8.4 الـ Aggregations

* الدالة `_by_league` في تقرير الجودة (السطر 288): عدّ شروط كثيرة في **مرور واحد** لكل جدول: ‏`sum(when(cond, 1).otherwise(0))` لكل فحص، مع groupBy حسب الدوري.
* الدالة `build_player_minutes` (السطر 249): تجمع فترات التمركز لتصبح دقائق لعب لكل لاعب في كل مباراة؛ والفترة التي ليس لها وقت نهاية تستمر حتى آخر حدث في المباراة.
* الدالة `team_match_stats` في Gold (السطر 76): التسديدات والـ xG والتمريرات ونسبة النجاح ونسبة الاستحواذ لكل فريق في كل مباراة، عبر groupBy على التسديدات والتمريرات والأحداث ثم joins.
* الدالة `player_season` في Gold (السطر 187): المجاميع الموسمية لكل لاعب وفريق، ثم المعدلات لكل 90 دقيقة (`القيمة ÷ (الدقائق ÷ 90)`).

## 8.5 الـ Window functions

الـ window function تحسب قيمة لكل صف اعتمادًا على مجموعة صفوف مرتبطة به، دون دمج الصفوف في صف واحد.

* حذف التكرار في R1: ‏`row_number()` على `partitionBy("id")`.
* دقائق اللاعبين: `first(position)` حسب أطول فترة ← المركز الرئيسي.
* الدالة `team_form` في Gold (السطر 103): ‏`sum(points)` على مباريات كل فريق مرتبة بالتاريخ تعطي النقاط التراكمية؛ و`rowsBetween(-4, 0)` تعطي مستوى آخر 5 مباريات؛ و`rank()` لكل رقم جولة تعطي ترتيب الفريق بعد كل جولة.
* نسبة الاستحواذ: عدد الأحداث ÷ `sum(count) over (partition by match_id)`.

## 8.6 الـ Spark SQL

الدالة `league_table` (السطر 55 في analytics.py) تسجّل temporary view وتنفّذ SQL فيها `GROUP BY` و`RANK() OVER (PARTITION BY competition_id ORDER BY النقاط، فارق الأهداف، الأهداف المسجلة)`. هذا يعيد بناء جداول الترتيب الرسمية من نتائج المباريات (Leicester 81 نقطة، Barcelona 91، Juventus 91، PSG 93)، ويختبره `test_analytics.py::test_league_table_points_and_rank`.

## 8.7 الـ Higher-order functions على الـ freeze frame

الدالة `build_shots` تعدّ المدافعين بين الكرة والمرمى دون عمل explode للمصفوفة:

```python
opp = "filter(shot.freeze_frame, p -> NOT p.teammate)"
F.expr(f"size(filter({opp}, p -> {_in_cone_expr('x', 'y')}))").alias("opponents_in_cone")
```

الدالة `_in_cone_expr` (السطر 148) تختبر هل النقطة داخل المثلث (مكان التسديدة، القائم الأيسر، القائم الأيمن)، مكتوبة كـ SQL lambda. لو عملنا explode لـ 37,888 تسديدة × حتى 22 لاعبًا، لنتج جدول وسيط كبير وshuffle؛ أما الـ higher-order function فتنفّذ العمل داخل كل صف.

# 9. الملفات والدوال وأجزاء الكود

## 9.1 الملف `src/bronze.py` ‏(157 سطرًا)

| الدالة (السطر) | المدخل | المخرج | الغرض |
|---|---|---|---|
| `match_id_from_path` (43) | عمود فيه مسار ملف | عمود long | regex ‏`(\d+)\.json$` |
| `read_matches` (52) | Spark، مجلد raw، الدوريات | DataFrame للمباريات مع `competition_id` و `season_id` و `league` | stored schema، ‏multiLine JSON، اسم الدوري عبر `create_map` |
| `read_per_match` (64) | Spark، مجلد raw، ‏"events" أو "lineups"، جدول المفاتيح | الأحداث أو التشكيلات مع مفاتيح الدوري | stored schema، ‏`input_file_name`، ‏broadcast join |
| `schema_drift` (81) | Spark، قائمة ملفات، الـ schema المحفوظ | قائمة بمسارات الحقول غير الموجودة في الـ schema | استنتاج عيّنة ومقارنة المسارات |
| `write` (102) | DataFrame، مسار | Parquet على القرص | `partitionBy("competition_id", "season_id")` |
| `run` (110) | الدوريات، المجلدات | قاموس ملخّص (المباريات، الصفوف، الـ drift) | تنظيم المرحلة؛ وإعادة تقسيم التشكيلات لتجنّب ملفات صغيرة كثيرة |

الـ stored schemas موجودة في `src/schemas/events_schema.json` و`lineups_schema.json` و`matches_schema.json`، وتُحمَّل بـ `utils.load_schema`.

## 9.2 الملف `src/clean.py` ‏(499 سطرًا)

| الدالة (السطر) | المدخل | المخرج | القواعد |
|---|---|---|---|
| `_clip` (51) | عمود وحدود | عمود مقصوص مع إبقاء الـ null | R2 |
| `clock_to_minutes` (59) | عمود نصي "MM:SS" | دقائق (double) | التشكيلات |
| `duplicate_ids` (66) | أحداث Bronze | الـ ids المكررة | R1 |
| `dedupe_events` (71) | أحداث Bronze | أحداث بصف واحد لكل id | R1 |
| `canonical_team_names` (84) | مباريات Bronze | `team_id, canonical` | R10 |
| `team_name_mismatches_by_league` (99) | الأحداث، الأسماء | {الدوري: العدد} | عدّ R10 |
| `standardise_team_names` (107) | الأحداث، الأسماء | أحداث بأسماء موحّدة | R10 |
| `clean_events` (123) | أحداث بلا تكرار | أحداث Silver، ‏28 عمودًا مسطّحًا | R2 و R3 و R6 و R7 |
| `_in_cone_expr` (148) | أسماء أعمدة x و y للتسديدة | نص SQL lambda | اختبار المثلث |
| `build_shots` (160) | أحداث بلا تكرار | تسديدات Silver | R8 |
| `build_passes` (204) | أحداث بلا تكرار | تمريرات Silver | R4 و R5 |
| `build_matches` (235) | مباريات Bronze | مباريات Silver مع `result` ‏H/D/A | |
| `build_player_minutes` (249) | تشكيلات Bronze، أحداث Silver | دقائق لكل لاعب في كل مباراة | |
| `MISSING_COLUMNS` (280) | | الأعمدة التي نعدّ فيها الـ null | |
| `_by_league` (288) | DataFrame، شروط مسمّاة | {الفحص: {الدوري: العدد}} | مرور واحد |
| `score_mismatches` (299) | الأحداث، التسديدات، المباريات | المباريات التي لا تطابق فيها أهداف الأحداث النتيجة | R9 |
| `quality_report` (315) | جداول Bronze و Silver | قائمة الفحوص مع الأعداد لكل دوري | الكل |
| `missing_values` (392) | جداول Silver | الـ null لكل عمود ودوري | |
| `write_report` (408) | الصفوف، القيم المفقودة | `reports/data_quality_<tag>.md` و `.json` | |
| `run` (443) | الدوريات، المجلدات | صفوف التقرير | تنظيم المرحلة |

## 9.3 الملف `src/analytics.py` (الأجزاء المتعلقة بمعالجة Spark)

`team_match_rows` (39)، `league_table` (55)، `team_match_stats` (76)، `team_form` (103)، `team_season` (119)، `player_season` (187)، `write_gold` (273)، `run` (279).

## 9.4 الاختبارات (`python -m pytest -q tests/test_bronze.py tests/test_clean.py`)

* `test_bronze.py`: تحديد الدوريات، و`match_id_from_path`، وتحميل الـ stored schemas واحتواؤها على الحقول التي يستخدمها الـ pipeline، وتشغيل كامل على ملفات صغيرة.
* `test_clean.py` (11 اختبارًا): القص والعلامة، بقاء الموقع المفقود null، المدة السالبة، القيمة الافتراضية لـ under_pressure وأحداث النظام، حذف التكرار، تحويل نتيجة التمريرة null إلى Complete، هندسة التسديدة وخصائص الـ freeze frame، ‏`clock_to_minutes`، عمود نتيجة المباراة، أسماء R10، تقرير الجودة لكل دوري.

نتيجة كل الاختبارات: 118 passed و 1 skipped (تشغيل على Linux بتاريخ 12 ديسمبر 2026؛ ولم يتم التشغيل على Windows من هنا).

# 10. مدخلات ومخرجات الدوال الأساسية (عرض عملي)

| الخطوة | المدخل | المخرج |
|---|---|---|
| `read_matches` | 4 ملفات JSON | 1,517 صفًا |
| `read_per_match("events")` | 1,517 ملف JSON + المفاتيح | 5,321,459 صفًا متداخلًا |
| `read_per_match("lineups")` | 1,517 ملف JSON + المفاتيح | 3,034 صفًا (صف لكل فريق في كل مباراة) |
| `dedupe_events` | 5,321,459 صفًا | 5,321,459 صفًا (صفر تكرار) |
| `standardise_team_names` | 5,321,459 صفًا | نفس الصفوف؛ تم استبدال 33,947 اسمًا في الدوري الفرنسي |
| `clean_events` | أحداث متداخلة | 5,321,459 صفًا مسطّحًا، ‏28 عمودًا |
| `build_shots` | الأحداث التي نوعها Shot | 37,888 صفًا |
| `build_passes` | الأحداث التي نوعها Pass | 1,481,813 صفًا |
| `build_matches` | مباريات Bronze | 1,517 صفًا |
| `build_player_minutes` | 3,034 تشكيلة + الأحداث | 57,665 صفًا |
| `quality_report` | كل ما سبق | 21 فحصًا × 4 دوريات |
| `league_table` ‏(Gold) | 1,517 مباراة ← 3,034 صف (فريق-مباراة) | 80 صفًا |

# 11. أرقام موثّقة يمكنكِ ذكرها

| المعلومة | القيمة | المصدر |
|---|---|---|
| عدد الملفات الخام / حجمها | 3,038 / ‏4.3 GB | `du`، سكربت التحميل |
| المباريات | 1,517 (الدوري الفرنسي: 377) | تقرير الجودة |
| الأحداث (Bronze = Silver) | 5,321,459 | تقرير الجودة |
| التسديدات / التمريرات | 37,888 / 1,481,813 | تقرير الجودة |
| صفوف لاعب-مباراة | 57,665 | silver/player_minutes |
| التكرارات (أحداث، مباريات، تشكيلات) | 0 / 0 / 0 | تقرير الجودة |
| مواقع تم قصّها | 15 | R2 |
| مدد سالبة | 5 | R3 |
| تمريرات نتيجتها Unknown | 9,620 | R5 |
| أحداث النظام | 20,393 | R7 |
| تسديدات بلا freeze frame | 354 (كلها ركلات جزاء) | R8 |
| مباريات لا تطابق نتيجتها | 0 | R9 |
| أسماء فرق تم توحيدها | 33,947 (الدوري الفرنسي) | R10 |
| أحجام الطبقات | 4.3 GB ← 592 MB ← 402 MB ← 4.9 MB | `du -sh` |
| قراءة JSON مقابل Parquet | 3.16 ث مقابل 0.43 ث (PL) | `reports/benchmarks.md` |
| Broadcast مقابل sort-merge | 0.44 ث مقابل 0.60 ث | نفس الملف |
| دون cache مقابل مع cache | 0.90 ث مقابل 0.43 ث | نفس الملف |

# 12. كيف تقدّمين الجزء الخاص بكِ

**الشرائح الخاصة بكِ:** ‏Dataset، و Workflow (الـ pipeline)، و Data cleaning and preprocessing، و How we use Apache Spark، بالإضافة إلى صفحة Data Quality في لوحة التحكم.

**تسلسل العرض (حوالي 3–4 دقائق):**

1. البيانات: 4 دوريات، 1,517 مباراة، 5.3 مليون حدث متداخل، 3,038 ملفًا، 4.3 جيجابايت.
2. لماذا Spark: البيانات كبيرة ومتداخلة جدًا على عملية pandas واحدة؛ Spark يقرأ الملفات بالتوازي ويحسّن خطة التنفيذ.
3. Bronze: قراءة مباشرة بـ Spark مع stored schemas، رقم المباراة من اسم الملف، broadcast join، ‏Parquet مقسّم؛ من 4.3 GB إلى 592 MB.
4. Silver: القواعد العشر مع مثالين (R4: نتيجة null تعني تمريرة ناجحة؛ R10: أسماء فرق الدوري الفرنسي).
5. الجودة: كل قاعدة معدودة لكل دوري؛ صفر تكرار؛ صفر عدم تطابق في R9.
6. الأداء: ‏Parquet ‏0.43 ث مقابل JSON ‏3.16 ث؛ الـ broadcast join؛ الـ cache.
7. التسليم: "هذه الجداول النظيفة تغذّي التحليل ونموذج xG ولوحة التحكم."

**خيار عرض مباشر:** افتحي صفحة Data Quality، وأشيري إلى جدول R1–R10 والأعداد لكل دوري، ثم إلى جدول القيم المفقودة.

# 13. أسئلة متوقعة مع إجاباتها

**س1. لماذا احتجتم إلى Spark؟ ألا يستطيع pandas فعل ذلك؟**
pandas يحمّل كل البيانات في ذاكرة عملية واحدة. ‏4.3 جيجابايت من JSON المتداخل تصبح أكبر بكثير في الذاكرة، وتسطيح البنى المتداخلة بـ Python بطيء. Spark يقرأ الـ 3,038 ملفًا بالتوازي، ويحافظ على الأنواع المتداخلة، ويحسّن الخطة كاملة قبل التنفيذ. وبعد أن تقل البيانات إلى 4.9 ميجابايت في Gold، نستخدم pandas فعلًا في لوحة التحكم.

**س2. ما الفرق بين Bronze و Silver؟**
Bronze نسخة كاملة دون فقد: نفس البنية المتداخلة الموجودة في JSON، لكن مخزّنة كـ Parquet محدد الأنواع ومضغوط ومقسّم ومعه مفاتيح الدوري. أما Silver فهي بيانات منظّفة ومسطّحة: طُبّقت عليها القواعد R1–R10، وفيها جدول لكل موضوع تحليل (الأحداث، التسديدات، التمريرات، المباريات، دقائق اللاعبين).

**س3. لماذا stored schemas بدلًا من ترك Spark يستنتج الـ schema؟**
الاستنتاج (inference) يقرأ البيانات مرة إضافية، وهذا مكلف مع 3,038 ملفًا، وقد يخمّن أنواعًا مختلفة لملفات مختلفة، مثل integer في مباراة و double في أخرى. الـ stored schema سريع ويضمن نفس الأنواع في كل تشغيل. ومع ذلك نكتشف الحقول الجديدة عبر فحص schema drift.

**س4. كيف تعرفون إلى أي مباراة ينتمي الحدث؟**
ملفات الأحداث لا تحتوي رقم المباراة؛ الرقم هو اسم الملف. نضيف `input_file_name()` ونستخرج الرقم بـ regular expression (الدالة `match_id_from_path`)، ثم نعمل broadcast join مع مفاتيح الدوري.

**س5. هل حذفتم أي صفوف؟**
لم يُحذف أي حدث: في Bronze و Silver يوجد 5,321,459 حدثًا، ولم توجد تكرارات. القيم غير الصالحة تم تصحيحها ووضع علامة عليها بدلًا من حذفها (15 موقعًا تم قصّه، و5 مدد سالبة). نفضّل التصحيح والعدّ على الحذف، حتى لا يختفي شيء بصمت.

**س6. كيف تعاملتم مع القيم المفقودة؟**
لا نخترع قيمًا. تبقى الـ null كما هي، إلا إذا حدد توثيق المصدر معناها (نتيجة تمريرة null = ناجحة؛ under_pressure = null تعني false). نعدّ الـ null لكل عمود ودوري، ونستطيع تفسير كل حالة، مثل أن التمريرة بلا مستلم لم تصل إلى زميل.

**س7. كيف تتأكدون أن البيانات بعد التنظيف صحيحة؟**
بالقاعدة R9: نعدّ الأهداف من الأحداث ونقارنها بالنتيجة الرسمية لكل مباراة، وكل الـ 1,517 مباراة متطابقة. ونتحقق أيضًا أن لكل مباراة أحداثًا، وأنه لا توجد ids أو مباريات أو تشكيلات مكررة، وأن عدد الصفوف ثابت من Bronze إلى Silver. بالإضافة إلى 11 unit test لقواعد التنظيف.

**س8. لماذا التقسيم حسب الدوري والموسم؟**
معظم الاستعلامات تختار دوريًا أو أكثر. مع المجلدات المقسّمة يقرأ Spark المجلدات المطلوبة فقط (partition pruning)، وإعادة تشغيل دوري واحد تستبدل أجزاءه فقط (dynamic overwrite mode).

**س9. ما هو الـ broadcast join وأين استخدمتموه؟**
عندما يكون أحد الجدولين صغيرًا، يرسل Spark نسخة منه إلى كل مهمة، فلا يحدث shuffle للجدول الكبير. ربطنا مفاتيح الدوري (1,517 صفًا) بـ 5.3 مليون حدث بهذه الطريقة، وكذلك خريطة أسماء الفرق في R10. في القياس استغرق 0.44 ثانية مقابل 0.60 ثانية للـ sort-merge join.

**س10. ما هو الـ lazy evaluation؟**
التحويلات مثل select و filter و join تبني خطة فقط. ينفّذها Spark عند استدعاء action مثل `write` أو `count`، بعد أن يدمج الـ Catalyst optimiser الخطوات ويعيد ترتيبها، مثل دفع الـ filters إلى قارئ Parquet مباشرة.

**س11. لماذا R4 تحويل وليس بيانات مفقودة؟**
توثيق StatsBomb يقول إن التمريرات الناجحة ليس لها outcome، والتمريرات الفاشلة فقط لها نتيجة. لو اعتبرنا الـ null بيانات مفقودة لأصبحت نسبة نجاح التمرير بلا معنى. بعد التحويل أصبحت 1,136,687 تمريرة ناجحة.

**س12. ما مشكلة أسماء الفرق في الدوري الفرنسي؟**
نفس الـ team id ظهر بطريقتين في كتابة اسمي Marseille و Caen، فأي groupBy على الاسم سيقسم النادي الواحد إلى ناديين. أخذنا اسمًا موحّدًا لكل id من ملف المباريات واستبدلناه في كل مكان بـ broadcast join، فتغيّر 33,947 صفًا من الأحداث.

# 14. أسئلة تقنية صعبة

**س13. اشرحي مشكلة الـ null في الدالة `_clip`.**
الدالتان `greatest` و `least` تتجاهلان الـ null: ‏`greatest(null, 0)` ترجع 0. لذلك لو قصصنا موقعًا مفقودًا إلى المدى [0, 120] لأصبح 0، أي ركن الملعب. لفّفنا التعبير بـ `when(c.isNull(), null)` حتى يبقى الموقع المفقود مفقودًا، ويحمي ذلك الاختبار `test_missing_location_stays_null`.

**س14. لماذا نفحص التكرار قبل تشغيل الـ window في R1؟**
الـ window المقسّمة حسب id تعمل shuffle لكل الـ 5.3 مليون صف الكاملة المتداخلة. أما `duplicate_ids` فتعمل groupBy على عمود الـ id فقط، وهي أخف بكثير. وإن لم تجد شيئًا (وهذه حالتنا) يتم تخطّي الخطوة المكلفة.

**س15. كيف تتجنّب الـ higher-order functions عملية الـ explode؟**
الدالتان `filter(array, lambda)` و `size()` تعملان داخل كل صف. لو عملنا explode للـ freeze frame لنتج صف لكل لاعب ظاهر (حتى 22 لكل تسديدة)، ثم shuffle لتجميعها مرة أخرى، ثم join مع التسديدات. الـ higher-order function تحسب العدد في مكانه.

**س16. لماذا تحتاج الدالة `size()` إلى معالجة خاصة؟**
في Spark، الدالة `size(null)` ترجع −1 افتراضيًا وليس null. فلركلات الجزاء بلا freeze frame سيكون العدد −1، وهي قيمة خاطئة. لذلك نجعل الخاصية null كلما كانت `has_freeze_frame` = false.

**س17. كيف تُحسب R9، ولماذا الأشواط من 1 إلى 4 فقط؟**
الأهداف = التسديدات التي نتيجتها Goal في الأشواط 1–4 + أحداث "Own Goal For"، مع groupBy حسب المباراة والفريق، ثم left join مع الفريقين المضيف والضيف. الشوط 5 هو ركلات الترجيح، ولا يُحسب في النتيجة. والأهداف العكسية تُسجَّل كـ "Own Goal For" للفريق المستفيد، فتُحسب له.

**س18. لماذا `spark.sql.shuffle.partitions = 8`؟**
القيمة الافتراضية 200، وهي مصممة للـ clusters. على laptop واحد، 200 مهمة صغيرة في كل shuffle تضيف عبئًا في الجدولة. ثمانية أجزاء تناسب عدد الأنوية وحجم البيانات في كل shuffle.

**س19. كيف تُحسب دقائق اللعب؟**
التشكيلات فيها فترات تمركز لكل لاعب بوقت بداية ("from") ووقت نهاية ("to"). الدالة `build_player_minutes` تعمل explode للاعبين وفتراتهم، وتحوّل "MM:SS" إلى دقائق، وتجعل وقت النهاية المفقود (اللاعب ما زال في الملعب حتى النهاية) يساوي وقت آخر حدث في المباراة، ثم تجمع أطوال الفترات، وتعتبر اللاعب أساسيًا إذا بدأت إحدى فتراته عند الدقيقة 0. لا نستخدم وصف "Starting XI"، لأن إحدى تشكيلات الدوري الإنجليزي تصف لاعبيها الأساسيين بـ "Tactical Shift".

**س20. كم يكلّف تقرير الجودة من ناحية Spark؟**
الدالة `_by_league` تحسب كل الفحوص الخاصة بجدول واحد في aggregation واحدة باستخدام conditional sums، بدلًا من `count()` منفصل لكل فحص. لذلك التقرير عبارة عن عدد قليل من المرورات على البيانات، وليس عشرات المرورات.

**س21. ما الذي سيتغير على cluster حقيقي؟**
الكود يبقى كما هو؛ يتغير فقط عنوان الـ master وإعدادات الذاكرة. سيُرفع عدد الـ shuffle partitions مرة أخرى، وستتوسع القراءة المتوازية للملفات والـ broadcast joins عبر الـ executors.

**س22. ما هو الـ schema drift وكيف تكتشفونه؟**
الـ schema drift يعني أن المصدر يضيف حقولًا أو يغيّرها مع الوقت. الدالة `schema_drift` تستنتج الـ schema من عيّنة من الملفات الخام، وتستخرج كل المسارات النهائية (leaf paths)، وتبلغ عن المسارات غير الموجودة في الـ stored schema، حتى نلاحظ أي حقل جديد بدلًا من أن يُحذف بصمت.

# 15. نصوص للتدريب

النصوص التالية بالإنجليزية لأن العرض سيكون بالإنجليزية، وتحت كل نص ملخّص عربي للفكرة.

## 15.1 النسخة القصيرة (دقيقتان)

"My part was data preprocessing and Spark data processing. We start from StatsBomb Open Data: four leagues of the 2015/16 season, 1,517 matches, 5.3 million nested events in 3,038 JSON files, 4.3 gigabytes.

The pipeline has three layers. Bronze reads every file natively in Spark with stored schemas, takes the match id from the file name, attaches the league with a broadcast join, and writes Parquet partitioned by competition and season. That alone shrinks 4.3 gigabytes to under 600 megabytes, and reading it is seven times faster: 0.43 seconds against 3.16.

Silver applies ten cleaning rules. For example, a null pass outcome means the pass was completed, so we recode it; off-pitch coordinates are clipped and flagged; and in Ligue 1 two clubs had two spellings, so 33,947 rows were standardised by team id. We never delete or invent data silently: every rule is counted per league.

Finally we validate. There are zero duplicates, and goals counted from the events reproduce all 1,517 official scores. These clean tables feed our analysis, the xG model and the dashboard."

**الفكرة بالعربي:** البيانات (4 دوريات، 5.3 مليون حدث، 4.3 GB) ← Bronze (قراءة بـ Spark، ‏stored schemas، ‏broadcast join، ‏Parquet أسرع 7 مرات) ← Silver (عشر قواعد، مع مثال R4 ومثال R10) ← التحقق (صفر تكرار، وكل النتائج الـ 1,517 مطابقة) ← هذه الجداول تغذّي باقي المشروع.

## 15.2 النسخة الأطول (4 دقائق)

"I was responsible for data preprocessing and Spark data processing: turning raw files into clean, reliable tables.

**The data.** StatsBomb Open Data for the 2015/16 Premier League, La Liga, Serie A and Ligue 1. One JSON file per match with about 3,500 events each: passes, shots, tackles, each with pitch coordinates and nested details. A shot even contains a freeze frame with the position of every visible player. In total 1,517 matches, 5,321,459 events, 3,038 files and 4.3 gigabytes. Ligue 1 has 377 matches because three were never published.

**Why Spark.** This is too big and too nested to handle comfortably in one pandas process. Spark reads files in parallel, keeps the nested types, and optimises the whole plan before running it.

**Bronze.** We read the JSON with stored schemas, so there is no inference pass and types are identical in every run. The match id is not inside the event files, so we take it from the file name with `input_file_name`. We attach the league with a broadcast join of a 1,517-row keys table, so the 5 million events are never shuffled, and we write Parquet partitioned by competition and season. A schema-drift check warns us if the source adds fields.

**Silver.** Here are the ten cleaning rules. R1 removes duplicate event ids, and we found none. R2 clips 15 off-pitch locations but keeps missing locations null; Spark's greatest and least functions would otherwise turn a null into zero. R3 nulls 5 negative durations. R4 and R5: a null pass outcome means complete, while 'Unknown' outcomes are kept but excluded from completion percentage. R6 sets absent pressure flags to false. R7 flags 20,393 system events without a player. R8 keeps 354 penalties that have no freeze frame, with null features. R9 checks every score. R10 gives each team id one name, which fixed 33,947 Ligue 1 rows. We then build flat tables: 5.3 million events, 37,888 shots, 1.48 million passes, 1,517 matches and 57,665 player-match rows for minutes played.

**Quality.** Every rule and every null is counted per league in a report written by the pipeline itself. There are no duplicate events, matches or lineups, no event is lost between bronze and silver, and goals counted from the events reproduce all 1,517 official scores.

**Processing for gold.** From silver we filter, join and aggregate with Spark: the league table with Spark SQL and RANK over a window, team form with rolling windows, player totals with per-90 rates. We measured our choices: Parquet 0.43 seconds against 3.16 for JSON, a broadcast join 0.44 against 0.60, and caching halved repeated aggregations.

That is the foundation everything else in our project stands on."

**الفكرة بالعربي:** نفس تسلسل النسخة القصيرة، مع تفاصيل أكثر: لماذا Spark، وتفاصيل Bronze (stored schemas، رقم المباراة من اسم الملف، broadcast join، فحص schema drift)، وكل قاعدة من R1 إلى R10 مع عددها، ثم الجداول الناتجة، ثم الجودة، ثم عمليات Gold (Spark SQL و windows و per-90) ونتائج القياس.
