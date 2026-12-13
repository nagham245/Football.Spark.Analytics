# دليل مذاكرة الـ Data Pipeline — نغم حسن

**الدور:** Data Preprocessing & Spark Data Processing
**الهدف:** تفهمي كل ملف في مسار البيانات، تحفظي أهم الدوال، وتجاوبي على أسئلة المناقشة.
**القاعدة:** كل رقم هنا متاخد من ملفات المشروع نفسها (reports/ و data/processed/). مفيش رقم متألف.

---

## 0. الصورة الكبيرة في 30 ثانية

> Raw JSON (StatsBomb) → **Bronze** (Parquet بـ schema ثابتة) → **Silver** (بيانات نضيفة، 10 قواعد تنظيف) → **Gold** (جداول تحليل جاهزة) → **Models** (xG + Player Roles) → **Dashboard** (Streamlit)

ترتيب التشغيل الحقيقي (من `scripts/run_windows.ps1`):

```
download_statsbomb.py → bronze.py → clean.py → analytics.py → xg_model.py → player_roles.py → streamlit run dashboard/app.py
```

- Spark بيشتغل **local[*]** يعني على جهاز واحد بكل الـ cores. مفيش cluster ومفيش HDFS.
- الدوريات: PL (2,27)، LL (11,27)، SA (12,27)، L1 (7,27). الأرقام دي `competition_id, season_id`، والموسم 2015/16.

---

## 1. رحلة البيانات (Data Journey)

```
┌──────────┐   ┌──────────┐   ┌──────────┐   ┌──────────┐   ┌──────────┐   ┌───────────┐
│   RAW    │──▶│  BRONZE  │──▶│  SILVER  │──▶│   GOLD   │──▶│  MODELS  │──▶│ DASHBOARD │
│ JSON     │   │ Parquet  │   │ Parquet  │   │ Parquet  │   │ Spark ML │   │ Streamlit │
│ 4.3 GB   │   │ 592 MB   │   │ 402 MB   │   │ 4.9 MB   │   │          │   │           │
└──────────┘   └──────────┘   └──────────┘   └──────────┘   └──────────┘   └───────────┘
 download_      bronze.py      clean.py       analytics.py   xg_model.py    dashboard/
 statsbomb.py                                                player_roles.py app.py
```

| المرحلة | بتعمل إيه | إيه اللي بيتغير في الداتا |
|---|---|---|
| **Raw** | تنزيل ملفات JSON من GitHub بتاع StatsBomb | 3,039 ملف: competitions.json + 4 ملفات matches + 1,517 events + 1,517 lineups |
| **Bronze** | قراءة الـ JSON بـ schema محفوظة وكتابته Parquet | نفس المحتوى تقريبًا، بس اتضاف `match_id` و`competition_id` و`season_id`، والتخزين بقى columnar ومقسوم partitions. الـ events فيها 46 عمود |
| **Silver** | تطبيق 10 قواعد تنظيف (R1–R10) وبناء جداول متخصصة | events بقت 28 عمود، واتعملت جداول جديدة: shots (37,888)، passes (1,481,813)، matches، player_minutes (57,665) |
| **Gold** | تجميعات وتحليلات (aggregations, windows, SQL) | من ملايين الصفوف لجداول صغيرة: league_table (80 صف)، team_match_stats (3,034)، player_season (2,681)… |
| **Models** | تدريب xG (احتمال الهدف) وclustering لأدوار اللاعبين | بيضيف predictions وcalibration وplayer_roles في gold، والموديل نفسه في `data/processed/models/` |
| **Dashboard** | بيقرأ Gold بس ويعرضه | مفيش تعديل على الداتا، عرض فقط |

---

## 2. شرح الملفات واحد واحد

### 2.1 `scripts/download_statsbomb.py` — جمع البيانات (Data Collection)

- **الغرض:** ينزّل بيانات StatsBomb المفتوحة للدوريات المطلوبة.
- **Input:** أكواد الدوريات (`--leagues PL LL SA L1`).
- **Output:** ملفات JSON في `data/raw/`.

| الدالة | السطر | بتعمل إيه |
|---|---|---|
| `fetch` | 43 | بتجيب URL واحد مع retry لحد 6 مرات وtimeout قدره 120 ثانية |
| `save` | 64 | بتكتب في ملف `.part` الأول وبعدين rename، فلو النت قطع مايبقاش فيه ملف بايظ |
| `download_one` | 73 | بتنزّل ملف واحد لو مش موجود |
| `main` | 81 | بتجيب competitions ثم matches، وبعدها events وlineups لكل ماتش بـ 8 threads (`ThreadPoolExecutor`) |

- **أهم حاجة تتقال:** السكريبت **resumable**، يعني لو اتقطع وشغلتيه تاني بيكمّل من مكانه.
- **الثوابت:** `BASE` = raw.githubusercontent.com/statsbomb/open-data، و`LEAGUE_SEASONS`.
- **الربط:** ده أول ملف. بيسلّم `data/raw/` لـ `bronze.py`.
- ⚠️ التعليق اللي في أول الملف بيقول "415 matches → 830 files, ~1.2 GB". ده قديم. الحقيقي 1,517 ماتش و4.3 GB. (ماتعدلش، بس خدي بالك لو حد سأل.)

### 2.2 `src/config.py` — الإعدادات

- **الغرض:** مكان واحد لكل المسارات والدوريات والثوابت.
- **Input/Output:** مفيش داتا. بيتعمله import من كل الملفات.
- **أهم محتوياته:**
  - المسارات: `RAW`، `BRONZE`، `SILVER`، `GOLD`، `REPORTS`، `SCHEMAS`. ممكن تغيري مكان الداتا بالـ environment variable `FSA_DATA_DIR`.
  - `League` (dataclass) و`LEAGUES` (سطر 34–37): الكود والاسم وcompetition_id وseason_id.
  - `DEFAULT_LEAGUES = ["PL"]`.
  - أبعاد الملعب (سطر 42–44): StatsBomb بيستخدم ملعب 120×80.
  - `resolve_leagues`: بتحوّل الأكواد لـ objects، وبترمي `ValueError` لو الكود غلط.
- **الربط:** كل الملفات بتستخدمه.

### 2.3 `src/utils.py` — أدوات مشتركة

| الدالة | السطر | بتعمل إيه |
|---|---|---|
| `get_spark` | 15 | بتعمل SparkSession بإعدادات المشروع |
| `load_schema` | 39 | بتقرأ schema من `src/schemas/*.json` وتحوّلها `StructType` |
| `setup_logging` | 45 | logging موحّد |

**إعدادات `get_spark` (احفظيها):**
- `master = local[*]`
- `spark.sql.shuffle.partitions = 8`: الافتراضي 200، وده كتير على جهاز واحد.
- `partitionOverwriteMode = dynamic`: لو كتبتي دوري واحد، مش هيمسح باقي الدوريات.
- `session.timeZone = UTC`
- Arrow enabled: تحويل أسرع لـ pandas في الداشبورد.
- driver memory 4g

### 2.4 `src/schemas/*.json` — الـ Schemas

`events_schema.json` و`lineups_schema.json` و`matches_schema.json`. دي schemas محفوظة، فـ Spark مش بيعمل inference. ده أسرع وثابت، وبيخلّينا نكتشف schema drift.

### 2.5 `src/bronze.py` — Bronze layer

- **الغرض:** يحوّل الـ JSON الخام لـ Parquet منظم.
- **Input:** `data/raw/` (JSON).
- **Output:** `data/processed/bronze/{events, lineups, matches}`، مقسومة `partitionBy(competition_id, season_id)`.

| الدالة | السطر | بتعمل إيه |
|---|---|---|
| `match_id_from_path` | 43 | بتستخرج match_id من اسم الملف بـ `input_file_name()` + `regexp_extract` |
| `_paths` | 48 | بتجهّز لستة الملفات المطلوبة للدوريات المختارة |
| `read_matches` | 52 | بتقرأ ملفات الماتشات بالـ schema |
| `read_per_match` | 64 | بتقرأ events أو lineups وتضيف match_id، وتعمل join مع جدول keys صغير (1,517 صف) بـ `F.broadcast` |
| `schema_drift` | 81 | بتقارن الأعمدة الموجودة في الملفات بالـ schema المحفوظة وتطلع الفرق |
| `write` | 102 | بتكتب Parquet مقسوم partitions |
| `run` | 110 | بتشغّل الخطوات كلها |

- **كود مهم تفتكريه:** `F.broadcast(keys)`. الجدول الصغير بيتبعت لكل executor فمفيش shuffle.
- **الربط:** بتاخد من download، وبتسلّم Bronze لـ `clean.py`.

### 2.6 `src/clean.py` — Silver layer (ده قلب دورك)

- **الغرض:** تنظيف الداتا وتوحيدها وبناء جداول Silver، وكتابة تقرير جودة.
- **Input:** Bronze.
- **Output:** `silver/{events, shots, passes, matches, player_minutes}` + `reports/data_quality_PL_LL_SA_L1.md`.

**قواعد التنظيف R1–R10** (docstring سطر 12–24، والأرقام من تقرير الجودة):

| القاعدة | بتعمل إيه | الرقم الحقيقي |
|---|---|---|
| R1 | حذف الـ events المكررة بنفس الـ id (Window + `row_number`) | 0 مكرر |
| R2 | قص الإحداثيات اللي برّه ملعب 120×80 (`_clip`) | 15 |
| R3 | المدد السالبة تتحول null | 5 |
| R4 | تمريرة من غير outcome تبقى Complete (قاعدة StatsBomb) | 1,136,687 |
| R5 | تمريرة نتيجتها "Unknown" بتفضل موجودة، بس مابتدخلش في نسبة الدقة | 9,620 |
| R6 | `under_pressure` / `counterpress` الناقص يبقى false | 1,124,389 |
| R7 | events من غير لاعب (system events) بتتعلّم `is_system_event` وبتتشال من جداول اللاعبين | 20,393 |
| R8 | التسديدات من غير freeze frame | 354، وكلها penalties |
| R9 | التأكد إن النتيجة من الـ events بتطابق النتيجة الرسمية | 0 اختلاف |
| R10 | توحيد أسماء الفرق | 33,947 صف (كلها في L1) |

ملاحظة R10: قبل الإصلاح، اختلاف الأسماء كان عامل 14 mismatch في R9. بعد التوحيد بقى 0.

**أهم الدوال:**

| الدالة | السطر | بتعمل إيه |
|---|---|---|
| `_clip` | 51 | بتحصر القيمة بين min وmax، ومع null guard |
| `clock_to_minutes` | 59 | بتحوّل "MM:SS" لدقايق |
| `dedupe_events` | 71 | R1: بتحذف التكرار بـ Window `row_number` |
| `canonical_team_names` / `standardise_team_names` | 84 / 107 | R10: اسم واحد لكل فريق |
| `clean_events` | 123 | بتطبق R2–R7 على الـ events |
| `_in_cone_expr` | 148 | معادلة عدد المدافعين في المثلث بين الكورة والمرمى |
| `build_shots` | 160 | جدول التسديدات + features الـ freeze frame بـ higher-order functions (`filter`، `transform`، `size`) |
| `build_passes` | 204 | جدول التمريرات |
| `build_matches` | 235 | جدول الماتشات |
| `build_player_minutes` | 249 | دقايق كل لاعب في كل ماتش، من lineups بـ `explode` |
| `score_mismatches` | 299 | R9 |
| `quality_report` | 315 | 21 check في aggregation واحد لكل دوري (`_by_league`) |
| `missing_values` | 392 | عدد الـ nulls في الأعمدة المهمة |
| `write_report` / `run` | 408 / 443 | كتابة التقرير وتشغيل كل حاجة |

- **Spark features هنا:** Window functions، `withField` لتعديل struct، `explode` و`explode_outer`، higher-order functions، وconditional aggregation في pass واحد.
- **الربط:** بتاخد Bronze، وبتسلّم Silver لـ `analytics.py` و`xg_model.py`.

### 2.7 `src/analytics.py` — Gold layer

- **الغرض:** يحوّل Silver لجداول تحليل جاهزة للعرض والموديلات.
- **Input:** Silver (events، shots، passes، matches، player_minutes).
- **Output:** 11 جدول في `gold/`، مكتوبة `partitionBy(competition_id)`، + `reports/spark_plans/`.

| الدالة | السطر | بتطلع إيه |
|---|---|---|
| `_sum_if` | 34 | helper: `sum(when(cond,1))` |
| `team_match_rows` | 39 | كل ماتش بيتحول لصفين (home وaway) |
| `league_table` | 55 | جدول الترتيب بـ **Spark SQL** + `RANK() OVER` |
| `team_match_stats` | 76 | إحصائيات كل فريق في كل ماتش (joins بين shots وpasses وevents) |
| `team_form` | 103 | الفورمة في آخر 5 ماتشات بـ Window `rowsBetween(-4, 0)` |
| `team_season` | 119 | ملخص الموسم لكل فريق |
| `home_away` | 133 | مقارنة الأداء في البيت وبرّه |
| `league_comparison` | 154 | مقارنة الدوريات |
| `player_season` | 187 | إحصائيات اللاعب per-90 (لكل 90 دقيقة) |
| `goal_timing` | 226 | الأهداف حسب الدقيقة |
| `shot_zones` / `shots_map` | 239 / 249 | مناطق التسديد وخريطتها |
| `pass_network` | 257 | شبكة التمريرات |
| `write_gold` / `run` | 273 / 279 | الكتابة والتشغيل؛ `run` بتعمل `cache()` للـ events وstats وبتحفظ الـ executed plan |

- **الربط:** بتاخد Silver، وبتسلّم Gold للـ `player_roles.py` والداشبورد.

### 2.8 الموديلات (مش دورك، بس اعرفي العلاقة)

- `src/xg_model.py`: بيقرأ `silver/shots` (سطر 142)، يدرّب Spark ML، ويكتب الموديل في `models/xg_*` والـ predictions والـ calibration في gold.
- `src/player_roles.py`: بيقرأ `gold/player_season` (سطر 84)، يعمل clustering، ويكتب `gold/player_roles_*`.

### 2.9 الداشبورد

`dashboard/gold_data.py` (`read_gold` سطر 26) بيقرأ Gold بس، و`dashboard/app.py` بيعرضها بـ cache.

### 2.10 ملفات Legacy (مش جزء من التشغيل النهائي)

`src/ingestion.py` و`transformations.py` و`streaming.py` و`ml_pipeline.py` دي من الـ baseline الأول (statsbombpy → pandas → Spark). **مش موجودة في `run_windows.ps1`**، وعليها unit tests بس. لو اتسألتي: "دي النسخة الأولى، والـ pipeline النهائي هو Bronze/Silver/Gold."

---

## 3. جدول المصطلحات

**الحالة:** ✅ مستخدم فعلًا في الكود • 🔶 موجود ضمنيًا أو بشكل غير مباشر • ❌ مش مستخدم (للشرح بس)

| المصطلح | الاختصار | المعنى ببساطة | الحالة في المشروع |
|---|---|---|---|
| API | Application Programming Interface | طريقة برنامج يكلّم برنامج تاني | 🔶 بنستخدم HTTP على GitHub raw files، مش API رسمي |
| JSON | JavaScript Object Notation | نص فيه key/value، وهو شكل الداتا الخام | ✅ Raw |
| CSV | Comma-Separated Values | جدول نصي مفصول بفواصل | ❌ مش في المسار النهائي (مذكور بس في `ingestion.py` الـ legacy) |
| Parquet | — | تخزين columnar مضغوط، بيقرأ الأعمدة المطلوبة بس | ✅ Bronze/Silver/Gold |
| DataFrame (DF) | — | جدول موزّع ليه schema في Spark | ✅ في كل مكان |
| SQL | Structured Query Language | لغة الاستعلام عن الجداول | ✅ `league_table` |
| Spark | Apache Spark | محرك معالجة بيانات موزعة | ✅ |
| PySpark | — | واجهة Python لـ Spark | ✅ (4.0.5) |
| JVM | Java Virtual Machine | Spark نفسه شغال على Java، وPython بيكلّمه | 🔶 تحت الغطا (`_jdf` في analytics) |
| ETL | Extract, Transform, Load | سحب ثم تحويل ثم تحميل | 🔶 الكلمة مش مكتوبة، بس الـ pipeline كله ETL |
| EDA | Exploratory Data Analysis | استكشاف الداتا قبل التحليل | 🔶 دور نور، والـ Gold والداشبورد بيخدموه |
| ML | Machine Learning | تعلم آلي | ✅ xG + clustering (دور سيف) |
| RDD | Resilient Distributed Dataset | الطبقة الأقدم تحت DataFrame | ❌ مش مستخدم مباشرة |
| HDFS | Hadoop Distributed File System | نظام ملفات موزع | ❌ بنستخدم الـ local filesystem |
| UDF | User-Defined Function | دالة Python جوه Spark (بطيئة) | ❌ مش مستخدم، وده **مقصود**: استخدمنا built-in وhigher-order functions |
| DAG | Directed Acyclic Graph | خطة التنفيذ اللي Spark بيبنيها | 🔶 بيبان في `reports/spark_plans/` |
| Shuffle | — | نقل الداتا بين partitions (مكلّف) | 🔶 قللناه بـ broadcast وshuffle.partitions=8 |
| Partition | — | جزء من الداتا بيتعالج لوحده | ✅ `partitionBy` في الكتابة |
| Transformation | — | عملية بتبني خطة بس (filter, select, join) | ✅ |
| Action | — | عملية بتشغّل فعلًا (write, count, collect) | ✅ |
| Lazy Evaluation | — | Spark مابيشتغلش غير لما ييجي Action | ✅ سلوك Spark الأساسي |

---

## 4. أسئلة المناقشة (Defense Points)

**1. Data Collection**
> We download StatsBomb open data (JSON) for 4 leagues, 2015/16: 1,517 matches, 3,039 files, 4.3 GB. The downloader uses 8 threads, retries, and atomic `.part` writes, so it is resumable.

نزّلنا الداتا من GitHub بتاع StatsBomb بسكريبت بيكمّل لو اتقطع، وبيعمل retry، ومابيسيبش ملفات بايظة.

**2. Data Cleaning**
> Cleaning happens in `clean.py` with 10 documented rules (R1–R10). Every rule is counted in a data quality report.

عندنا 10 قواعد مكتوبة، وكل قاعدة ليها رقم في تقرير الجودة. يعني التنظيف متوثّق ومش مخفي.

**3. Missing Values**
> We handle nulls by meaning, not by dropping: a missing pass outcome becomes Complete (StatsBomb convention, 1,136,687 rows), "Unknown" outcomes (9,620) are kept but excluded from completion rate, and missing under_pressure becomes false. Null locations (37,460) are kept and reported.

مابنمسحش الصفوف. كل null ليه معنى وبنعوّضه حسب قاعدة StatsBomb، والباقي بنسيبه ونوثّقه في التقرير.

**4. Duplicates**
> R1 removes duplicate event ids with a Window + `row_number`. The report found 0 duplicate events, 0 duplicate matches, and 0 duplicate lineups.

عملنا check على التكرار، والنتيجة كانت صفر. بس الكود موجود عشان يحمينا لو الداتا اتغيرت.

**5. Data Quality**
> `quality_report` runs 21 checks per league in one aggregation pass. Key result: 0 score mismatches between events and official results after team-name standardisation.

أهم دليل على الجودة إن الأهداف المحسوبة من الـ events طابقت النتيجة الرسمية في كل الماتشات (0 اختلاف).

**6. Spark DataFrames**
> All processing uses the DataFrame API with fixed schemas. There are no UDFs and no direct RDDs, so Spark's Catalyst optimizer can optimize everything.

استخدمنا DataFrames بس، من غير UDF، عشان Spark يقدر يحسّن الخطة لوحده.

**7. Filtering**
> We filter by `competition_id` early, and because data is partitioned by it, Spark reads only the needed folders (partition pruning). The saved plan shows `PartitionFilters` and `PushedFilters`.

الفلترة بتحصل بدري، وSpark بيقرأ بس الفولدرات المطلوبة. ده باين في الـ plan المحفوظ.

**8. Aggregations**
> Gold tables are aggregations: league table, team stats, per-90 player stats, and goal timing. Window functions are used for rank and 5-match form.

Gold كله aggregations، وفيه Window functions للترتيب والفورمة.

**9. Joins**
> Bronze joins events to a small keys table with a broadcast join. Benchmark on PL: broadcast 0.44 s vs sort-merge 0.60 s.

لما جدول صغير يتعمله join مع جدول كبير، بنبعت الصغير لكل الأجهزة (broadcast) فمفيش shuffle.

**10. Spark SQL**
> `league_table` is written in Spark SQL with `RANK() OVER (PARTITION BY competition_id ORDER BY points …)`.

جدول الترتيب مكتوب SQL عشان يوضح إن Spark بيدعم الاتنين: DataFrame API وSQL.

**11. Parquet**
> Parquet is columnar and compressed. Benchmark on PL: reading JSON took 3.16 s vs Parquet 0.43 s. Size dropped from 4.3 GB raw to 592 MB bronze.

Parquet أسرع بحوالي 7 مرات وأصغر بكتير، لأنه بيقرأ الأعمدة المطلوبة بس.

**12. Partitioning**
> Bronze and Silver are written with `partitionBy(competition_id, season_id)`, and Gold with `partitionBy(competition_id)`. `shuffle.partitions = 8` suits a local machine, and dynamic overwrite lets us rewrite one league safely.

التقسيم على الدوري بيخلّي القراءة أسرع، والكتابة ما بتمسحش الدوريات التانية.

ملاحظة على الـ benchmarks: كلها على PL بس (380 ماتش)، best of 3، من `reports/benchmarks.md`.

---

## 5. إيه اللي اتأكدنا إنه اتشغّل فعلًا

| الدليل | المصدر |
|---|---|
| 3,039 ملف خام (4.3 GB) | `data/raw/` |
| Bronze اتكتب 2026-12-12 13:48، Silver 13:52، Gold 13:53 | تواريخ ملفات Parquet |
| تقرير الجودة "Generated by src/clean.py on 2026-12-12 13:52 UTC" | `reports/data_quality_PL_LL_SA_L1.md` |
| Executed plan حقيقي فيه BroadcastHashJoin وPartitionFilters | `reports/spark_plans/shots_x_matches_join.txt` |
| Benchmarks (JSON مقابل Parquet، broadcast، cache) | `reports/benchmarks.md` |
| الموديلات اتدربت وطلعت نتايج | `reports/xg_metrics_*`، `player_roles_*`، `data/processed/models/` |
| Tests: 118 passed و1 skipped | pytest + CI على PR 4 |

---

## 6. حاجات ناقصة أو مش متأكدين منها (قوليها بصراحة لو اتسألتي)

1. **Streaming** (`streaming.py`): عليه unit test بس، **مش متشغّل** في الـ pipeline النهائي.
2. **مفيش HDFS ولا cluster:** كله `local[*]` على جهاز واحد.
3. **Windows:** الـ pipeline النهائي ما اتجربش على Windows من ناحيتي. الـ baseline بس هو اللي اتشغل على Windows (commit أحمد ea49367).
4. **شعارات الأندية:** ناقصة، والـ test الـ skipped هو بتاعها.
5. **تعليق قديم** في `download_statsbomb.py` (415 ماتش / 1.2 GB).
6. **ملفات legacy** (ingestion/transformations/streaming/ml_pipeline): موجودة بس مش جزء من التشغيل النهائي.
7. **الـ benchmarks** على PL بس، مش على الأربع دوريات.

---

## 7. ملاحظة أمانة

حسب Git history، كود `bronze.py` و`clean.py` اتكتب في commits باسم "Claude"، و`utils.py` جه من الـ commit الأول. دورك المُعلن في الفريق هو Data Preprocessing & Spark Data Processing. يعني إنتِ المسؤولة عن شرح الجزء ده والدفاع عنه، ومش لازم تقولي إنك كتبتي كل سطر.
