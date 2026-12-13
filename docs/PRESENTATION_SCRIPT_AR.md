# كيف تستخدمين هذا السكريبت

هذا سكريبت كامل لعرض ملف `Football_Spark_Analytics_Final.pptx` (25 شريحة)، شريحة بشريحة.

* **النص الذي يُقال** مكتوب بالإنجليزية، لأن الشرائح نفسها بالإنجليزية. اقرئيه بصوت مسموع وبهدوء.
* تحت كل نص **ملخّص بالعربي** للفكرة، حتى تفهمي ما تقولينه، وتستطيعي الشرح بكلماتك إذا نسيتِ النص.
* بجانب كل شريحة **المتحدث المقترح** حسب أدوار الفريق في شريحة Team. هذا اقتراح فقط، ويمكنكم تغييره.
* **الوقت المقترح** لكل شريحة مكتوب بجانبها. الإجمالي حوالي 17–19 دقيقة، ويمكن اختصاره إلى 10–12 دقيقة بتخطّي الشرائح المعلَّمة بـ (اختيارية).
* كل الأرقام في السكريبت موثّقة من بيانات المشروع وتقاريره.

**توزيع المتحدثين المقترح:**

| المتحدث | الدور | الشرائح |
|---|---|---|
| Mohamed Yehia | Dashboard, integration, testing, and presentation | 1، 2، 14، 18، 22، 23، 25 |
| Nagham Hassan | Data Preprocessing & Spark Data Processing | 3، 6، 7، 20 |
| Ahmed Hesham | Spark architecture and data pipeline | 4، 5 |
| Nour Mohie | EDA and analytical findings | 8، 9، 10، 15، 16، 21 |
| Seif Adel | Machine Learning and player clustering | 11، 12، 13، 17، 19 |
| الجميع | | 24 (كل عضو يقول جملة واحدة عن دوره) |

**جمل الانتقال:** في نهاية كل جزء، يقول المتحدث جملة قصيرة تسلّم الكلمة للزميل التالي، مثل: *"Now Nagham will explain the data we worked with."* هذه الجمل مكتوبة في نهاية الشرائح المناسبة.

# الجزء الأول: المقدمة

## الشريحة 1: Football Spark Analytics (العنوان)

**المتحدث:** Mohamed Yehia · **الوقت:** 40 ثانية

> "Good morning. We are Nagham Hassan, Ahmed Hesham, Nour Mohie, Seif Adel and Mohamed Yehia, and our project is **Football Spark Analytics**.
> We took the complete public event data of four top European football leagues for the 2015/16 season, about 5.3 million events. We processed it with Apache Spark, trained two machine-learning models with Spark MLlib, and built a seven-page interactive dashboard.
> In the next minutes we will explain the data, the pipeline, the analysis, the models and the dashboard, and then show it live."

**الفكرة بالعربي:** تعريف بالفريق والمشروع في جملتين: بيانات 4 دوريات (5.3 مليون حدث)، معالجتها بـ Spark، نموذجان بـ MLlib، ولوحة تحكم من 7 صفحات.

## الشريحة 2: The problem and the idea

**المتحدث:** Mohamed Yehia · **الوقت:** دقيقة واحدة

> "Our question is simple: **what actually decides football matches?**
> One match produces about 3,500 recorded events: passes, shots, tackles, each with pitch coordinates and nested details. Across four leagues that is more than five million nested records, too big and too nested to handle comfortably in one pandas process.
> So our goal was to build a Spark pipeline that turns raw event files into clean, analysis-ready tables, and then answer three questions: What decides results? How good is each chance, which is our expected-goals model? And what roles do players really play, which is our clustering?
> The output is a set of gold tables, two MLlib models, and a seven-page dashboard.
> Now Nagham will explain the data we worked with."

**الفكرة بالعربي:** المشكلة: بيانات ضخمة ومتداخلة لا تناسب pandas وحده. الهدف: pipeline بـ Spark، ثم ثلاثة أسئلة (ما الذي يحسم النتائج؟ ما جودة كل فرصة؟ ما أدوار اللاعبين الحقيقية؟).

## الشريحة 3: Dataset: StatsBomb Open Data, 2015/16

**المتحدث:** Nagham Hassan · **الوقت:** دقيقة واحدة

> "Our data is **StatsBomb Open Data**, which is free for non-commercial research with attribution.
> We use the 2015/16 season of the Premier League, La Liga, Serie A and Ligue 1: **1,517 matches**. Ligue 1 has 377 instead of 380 matches, because StatsBomb did not publish three of them.
> In total that is **5,321,459 events** in **3,038 JSON files**, about **4.3 gigabytes**. As the chart shows, each league has around 1.3 million events.
> The events are nested: every event has a type, a team, a player, a location and a time, and a shot even contains a freeze frame with the position of every visible player at that moment."

**الفكرة بالعربي:** المصدر StatsBomb Open Data؛ الأرقام الأساسية (1,517 مباراة، 5.3 مليون حدث، 3,038 ملفًا، 4.3 GB)؛ لماذا الدوري الفرنسي 377 مباراة؛ والبيانات متداخلة (nested).

## الشريحة 4: Technologies

**المتحدث:** Ahmed Hesham · **الوقت:** 50 ثانية

> "Everything in our project is written in Python.
> **Apache Spark 4.0 through PySpark** does all the heavy processing: reading JSON, cleaning, joins, aggregations and window functions. **Spark MLlib** trains our models. **Parquet** is the storage format between stages.
> The dashboard is built with **Streamlit and Plotly**, and it only reads the small finished tables with pandas. **pytest** runs 118 automated tests.
> On Windows, Spark also needs Java 17 and the Hadoop winutils helper."

**الفكرة بالعربي:** Spark للمعالجة الثقيلة، MLlib للنماذج، Parquet للتخزين، Streamlit و Plotly للوحة التحكم، و pytest للاختبارات (118 اختبارًا).

## الشريحة 5: Workflow: a medallion pipeline in Spark

**المتحدث:** Ahmed Hesham · **الوقت:** دقيقة و15 ثانية

> "Our pipeline follows the **medallion architecture**: data moves through layers of increasing quality, and each layer is saved to disk.
> **Raw** is the JSON exactly as downloaded. **Bronze**: Spark reads all the files with stored schemas and writes them as Parquet, partitioned by league and season. **Silver**: our ten cleaning rules, R1 to R10, produce clean tables of events, shots, passes, matches and minutes played, together with a data-quality report. **Gold**: analytics tables like the league table, team form and player season statistics.
> Then **MLlib** trains the expected-goals model and the player clustering, and the **dashboard** reads only the gold tables, so it starts fast and never needs to run Spark.
> Each stage is one script, and any stage can be re-run on its own.
> Nagham will now explain how we cleaned the data."

**الفكرة بالعربي:** الطبقات الأربع: Raw ثم Bronze (Parquet) ثم Silver (تنظيف R1–R10) ثم Gold (جداول تحليلية)، وبعدها MLlib ولوحة التحكم التي تقرأ Gold فقط.

# الجزء الثاني: المعالجة و Spark

## الشريحة 6: Data cleaning and preprocessing

**المتحدث:** Nagham Hassan · **الوقت:** دقيقة ونصف

> "Cleaning happens in the silver stage, in `clean.py`. We wrote ten rules, and every rule is counted per league.
> Some examples. **R1** removes duplicate event ids; we checked, and there were none. **R2** clips coordinates outside the 120 by 80 pitch, only 15 events, and missing locations stay missing; we never invent a value.
> **R4 and R5** are about passes. In StatsBomb data a completed pass has no outcome at all, so a null outcome means 'complete'. Passes with an 'Unknown' outcome are kept, but excluded from the completion percentage.
> **R9** is our validation: we count the goals from the events and compare them with the official score of every match. All 1,517 matches matched: zero mismatches.
> And **R10**: in Ligue 1, two clubs were spelled in two different ways, so we gave every team id one name, which fixed 33,947 rows.
> All these counts appear on the Data Quality page of the dashboard."

**الفكرة بالعربي:** أمثلة من القواعد: R1 (لا تكرارات)، R2 (قص 15 موقعًا، والمفقود يبقى null)، R4 و R5 (التمريرات)، R9 (كل النتائج مطابقة)، R10 (توحيد أسماء الفرق في الدوري الفرنسي: 33,947 صفًا).

## الشريحة 7: How we use Apache Spark

**المتحدث:** Nagham Hassan · **الوقت:** دقيقة و15 ثانية

> "This is where Spark really earns its place.
> We read the JSON with **stored schemas**, so Spark does not have to scan 3,038 files to guess the types. We use **broadcast joins** to attach small lookup tables to millions of events without shuffling them. The league table is built with **Spark SQL** and RANK over a window. **Window functions** give cumulative points and form over the last five matches. And **higher-order functions** count defenders inside the nested freeze-frame array without exploding it.
> We also measured our choices, as the chart shows. Reading Parquet took 0.43 seconds against 3.16 for the raw JSON. A broadcast join took 0.44 seconds against 0.60 for a sort-merge join. And caching cut repeated aggregations from 0.90 to 0.43 seconds.
> Now Nour will present what the data tells us."

**الفكرة بالعربي:** تقنيات Spark المستخدمة (stored schemas، broadcast joins، Spark SQL، window functions، higher-order functions) مع نتائج القياس: Parquet أسرع 7 مرات من JSON، والـ broadcast أسرع، والـ cache يقلل الوقت للنصف.

# الجزء الثالث: التحليل (EDA)

## الشريحة 8: EDA: where goals come from

**المتحدث:** Nour Mohie · **الوقت:** دقيقة واحدة

> "Our exploratory analysis started with shots.
> **Distance dominates.** From inside six yards, 44.7 percent of shots are goals. From 25 yards or more, only 2.3 percent, and yet 29 percent of all shots are taken from that far.
> **Pressure matters too.** With no opponent in the shooting cone, 44.1 percent of shots go in; with three or more opponents, only 4.5 percent. And 57.6 percent of all shots are taken inside the box.
> These are exactly the features our expected-goals model learns from."

**الفكرة بالعربي:** المسافة تحسم التهديف (44.7% من داخل 6 ياردات مقابل 2.3% من أبعد من 25 ياردة)، والضغط مهم (44.1% بلا مدافع مقابل 4.5% مع 3 مدافعين أو أكثر).

## الشريحة 9: EDA: timing and home advantage

**المتحدث:** Nour Mohie · **الوقت:** 50 ثانية

> "Two more patterns.
> **Goals come late:** 918 of the 3,997 goals were scored from the 75th minute on, more than in any other 15-minute block, as defences get tired and losing teams push forward.
> **Home advantage is real in every league:** home teams win between 41.3 percent of matches in the Premier League and 48.2 percent in La Liga, while away teams win only 27.6 to 30.5 percent."

**الفكرة بالعربي:** أكثر الأهداف في آخر ربع ساعة (918 هدفًا)، وأفضلية الأرض موجودة في كل الدوريات.

## الشريحة 10: The main finding: chance quality decides the table

**المتحدث:** Nour Mohie · **الوقت:** دقيقة واحدة

> "This is our most important finding.
> Across all 80 team-seasons, final points correlate with **expected-goals difference** at **r = 0.889**, but with **possession** only at **0.639**. Inside each league the correlation with xG difference is between 0.84 and 0.91.
> In simple words: creating better chances than you concede explains the table much better than simply having the ball.
> The champions confirm it: Leicester with 81 points, Barcelona and Juventus with 91, and PSG with 93.
> Now Seif will explain our machine-learning models."

**الفكرة بالعربي:** النتيجة الأهم: النقاط ترتبط بفارق xG (0.889) أكثر بكثير من الاستحواذ (0.639). جودة الفرص أهم من الاستحواذ.

# الجزء الرابع: التعلم الآلي

## الشريحة 11: Machine learning: the expected-goals (xG) model

**المتحدث:** Seif Adel · **الوقت:** دقيقة ونصف

> "Expected goals, or **xG**, is the probability that a shot becomes a goal.
> We used **37,488 non-penalty shots** and built Spark MLlib pipelines with 13 features, such as distance, angle, opponents in the shooting cone, goalkeeper position and body part. We deliberately excluded StatsBomb's own xG from the features, because that would be leakage.
> We compared three models: **Logistic Regression, Random Forest and Gradient-Boosted Trees**, tuned with cross-validation.
> The key design choice: we **split by match, not by shot**, so no match appears in both training and test. That gives 29,980 training shots from 1,215 matches, and 7,508 test shots from 302 unseen matches.
> We selected the model by test log loss, because xG must be a good probability, not only a good ranking. **Logistic Regression** won, with a ROC-AUC of **0.800**, very close to StatsBomb's commercial model at 0.811."

**الفكرة بالعربي:** ما هو xG، والبيانات (37,488 تسديدة)، والخصائص (13)، والنماذج الثلاثة، والتقسيم حسب المباراة لتجنّب الـ leakage، والنتيجة: Logistic Regression بـ ROC-AUC = 0.800.

## الشريحة 12: Can the xG probabilities be trusted?

**المتحدث:** Seif Adel · **الوقت:** دقيقة واحدة

> "A good xG model must also be **calibrated**: when it says 0.25, about a quarter of those shots should really be goals.
> We grouped the test shots into ten bins by predicted probability and compared each bin with the real goal rate. The line follows the diagonal closely in the bins that contain most of the shots; the bins at the top are noisier because each holds only a few dozen shots.
> In the table, lower is better: all three models clearly beat the baseline log loss of 0.3169, and Logistic Regression has the best log loss, 0.2564."

**الفكرة بالعربي:** المعايرة (calibration) تعني أن الاحتمال المتوقع يساوي المعدل الحقيقي؛ المنحنى قريب من القطر، وكل النماذج أفضل من الـ baseline.

## الشريحة 13: Player roles with KMeans clustering

**المتحدث:** Seif Adel · **الوقت:** دقيقة و15 ثانية

> "Our second model groups players by **what they actually do**, not by their listed position.
> For players with enough minutes, we built 11 features per 90 minutes, such as shots, expected goals, key passes, pressures, interceptions, dribbles and clearances. We standardised them and ran **Spark MLlib KMeans** for k from 3 to 8.
> The **silhouette score** was highest at k = 3, with 0.407, so we chose three roles: defenders, like Wes Morgan; midfield ball-winners and wide players, like Darren Fletcher; and attackers, like Harry Kane and Jamie Vardy. The clusters contain 479, 481 and 291 players.
> Now Mohamed will show you the dashboard."

**الفكرة بالعربي:** KMeans على 11 خاصية لكل 90 دقيقة؛ اختيار k = 3 لأنه أعطى أفضل silhouette (0.407)؛ ثلاثة أدوار: مدافعون، لاعبو وسط/أطراف، مهاجمون.

# الجزء الخامس: لوحة التحكم

## الشريحة 14: The dashboard: 7 pages

**المتحدث:** Mohamed Yehia · **الوقت:** 50 ثانية

> "The dashboard is built with Streamlit and Plotly and has seven pages: Overview, Leagues and Teams, Scouting Center, Match Center, xG Analytics, Data Quality and Findings.
> A **league filter** in the sidebar applies to every page.
> The dashboard reads only the gold Parquet files, with caching, so switching pages takes a second or two, and it never needs to run Spark."

**الفكرة بالعربي:** 7 صفحات، وفلتر الدوريات يُطبَّق على الكل، وتقرأ جداول Gold فقط لذلك هي سريعة.

## الشريحة 15: Page 1 · Overview (اختيارية في النسخة القصيرة)

**المتحدث:** Nour Mohie · **الوقت:** 40 ثانية

> "The **Overview** page shows the headline numbers for everything in view: 1,517 matches, 3,997 goals, 2.63 goals per match.
> Below, there is one card per league with its champion, and the league comparison: La Liga scores the most, 2.74 goals per match, Ligue 1 the least, 2.52, and Serie A has the best pass completion, 78 percent."

**الفكرة بالعربي:** الأرقام الرئيسية، وبطاقة لكل دوري، ومقارنة الدوريات.

## الشريحة 16: Page 2 · Leagues & Teams (اختيارية في النسخة القصيرة)

**المتحدث:** Nour Mohie · **الوقت:** 45 ثانية

> "**Leagues and Teams** rebuilds the final table from the events, using Spark SQL and a RANK window function, and it matches the real table: Leicester champions with 81 points.
> The title-race chart can switch between cumulative points, league position, form over the last five matches, and rolling xG difference.
> Further down there are goals against xG, a head-to-head comparison between two teams, and a season-level pass network for any team."

**الفكرة بالعربي:** جدول الترتيب من الأحداث، وسباق اللقب بأربعة مقاييس، ومقارنة فريقين، وشبكة التمريرات على مستوى الموسم.

## الشريحة 17: Page 3 · Scouting Center (اختيارية في النسخة القصيرة)

**المتحدث:** Seif Adel · **الوقت:** 45 ثانية

> "The **Scouting Center** covers 2,681 player-seasons. You can filter by minimum minutes, position group and team, search by name, and rank by any metric. The top scorers were Suárez with 40 goals, and Higuaín and Ibrahimović with 36.
> Each player also has a scouting profile compared with the same position group, the role found by KMeans, and a shot map where every shot is sized by its xG."

**الفكرة بالعربي:** البحث عن اللاعبين بالفلاتر، وأفضل الهدافين، وملف اللاعب، ودوره من KMeans، وخريطة تسديداته.

## الشريحة 18: Page 4 · Match Center (اختيارية في النسخة القصيرة)

**المتحدث:** Mohamed Yehia · **الوقت:** 40 ثانية

> "The **Match Center** replays any of the 1,517 matches. You pick a league, a team and a match, and you get the score, the match statistics, the shot map, and the xG race, which is the cumulative expected goals of both teams, minute by minute, with every goal marked."

**الفكرة بالعربي:** اختيار أي مباراة ورؤية النتيجة والإحصائيات وخريطة التسديدات وسباق xG دقيقة بدقيقة.

## الشريحة 19: Page 5 · xG Analytics (اختيارية في النسخة القصيرة)

**المتحدث:** Seif Adel · **الوقت:** 40 ثانية

> "**xG Analytics** shows the model exactly as it was trained: Logistic Regression with ROC-AUC 0.800, log loss 0.256 and Brier score 0.0726, the comparison with Random Forest, GBT and the baseline, the calibration curve, and our xG against StatsBomb's xG, shot by shot. It also shows that zero matches leaked between training and test."

**الفكرة بالعربي:** نتائج النموذج ومقارنة النماذج والمعايرة ومقارنة xG الخاص بنا بـ StatsBomb، وصفر مباريات مشتركة بين التدريب والاختبار.

## الشريحة 20: Page 6 · Data Quality

**المتحدث:** Nagham Hassan · **الوقت:** 50 ثانية

> "**Data Quality** makes the cleaning transparent. At the top: 5,321,459 events checked, 1,517 matches, zero duplicate events, zero score mismatches, 33,947 team names standardised, and 354 shots without a freeze frame, all of them penalties.
> Below, it shows how many rows each cleaning rule touched in each league, and the missing values per column.
> These numbers are written by the pipeline itself, not typed by us, so they are fully reproducible."

**الفكرة بالعربي:** صفحة الجودة تعرض أرقام التنظيف (صفر تكرار، صفر عدم تطابق، 33,947 اسمًا موحّدًا، 354 ركلة جزاء بلا freeze frame)، وكلها مولّدة من الـ pipeline نفسه.

## الشريحة 21: Page 7 · Findings

**المتحدث:** Nour Mohie · **الوقت:** 40 ثانية

> "**Findings** summarises the season in plain language, with the evidence next to each statement: chance quality explains the table, distance and pressure decide conversion, home advantage is real everywhere, many goals come late, and the limits of what we can claim.
> Every statement is computed live from the gold tables for the leagues selected."

**الفكرة بالعربي:** ملخص النتائج بلغة بسيطة، مع الدليل بجانب كل نتيجة، ويتغيّر حسب الدوريات المختارة.

# الجزء السادس: الختام

## الشريحة 22: Results

**المتحدث:** Mohamed Yehia · **الوقت:** 50 ثانية

> "To sum up our results.
> Technically, we built a reproducible Spark pipeline that turns **5.3 million** raw events into clean, tested tables.
> Analytically, **xG difference explains points far better than possession**: 0.889 against 0.639.
> In machine learning, our xG model reaches a ROC-AUC of **0.800** on unseen matches, close to StatsBomb's 0.811, and KMeans found **three player roles**.
> Everything is explorable in a **seven-page** dashboard, and **118 automated tests** pass."

**الفكرة بالعربي:** ملخص النتائج بالأرقام: 5.3 مليون حدث، 0.889، ‏0.800، ثلاثة أدوار، 7 صفحات، 118 اختبارًا.

## الشريحة 23: Limitations and future work

**المتحدث:** Mohamed Yehia · **الوقت:** 50 ثانية

> "We also want to be honest about the limits.
> It is **one season only**, so we cannot study trends over time. The data is open data: Ligue 1 is missing three matches, and there is **no tracking data**, so our xG only knows the players visible in the freeze frame. Spark ran in local mode on one machine, and club crests are not included yet because of licensing.
> In the future we would add more seasons, use tracking data, run on a real Spark cluster, and model passes and defensive actions too."

**الفكرة بالعربي:** القيود (موسم واحد، بيانات مفتوحة، لا tracking data، Spark على جهاز واحد، لا شعارات للأندية)، والتطوير المستقبلي.

## الشريحة 24: Team and responsibilities

**المتحدث:** كل عضو يقول جملته · **الوقت:** 50 ثانية

> **Nagham:** "I handled data preprocessing and Spark data processing: from the raw files to clean, validated tables."
> **Ahmed:** "I worked on the Spark architecture and the data pipeline."
> **Nour:** "I did the exploratory analysis and the findings."
> **Seif:** "I built the machine-learning models: the xG model and the player clustering."
> **Mohamed:** "I built the dashboard, integrated the parts, handled testing, and prepared this presentation."

**الفكرة بالعربي:** كل عضو يعرّف بدوره في جملة واحدة. (عدّلوا الجمل إذا تغيّرت الأدوار.)

## الشريحة 25: Thank you · Questions?

**المتحدث:** Mohamed Yehia · **الوقت:** 20 ثانية

> "Thank you for listening. We are happy to take your questions, and we can show any page of the dashboard live. Our data comes from StatsBomb Open Data."

**الفكرة بالعربي:** شكر، ودعوة للأسئلة، وعرض مباشر للوحة التحكم عند الطلب.

# نصائح سريعة للعرض

* لا تقرئي من الشاشة؛ انظري إلى الدكتور، وارجعي للورقة فقط عند الأرقام.
* قولي الأرقام ببطء: "five point three million events"، "zero point eight eight nine".
* إذا سُئلتِ سؤالًا لا تعرفين إجابته، قولي: *"That part was handled by my colleague, Seif will answer that."* أو *"We did not measure that, but we could."* ولا تخترعي رقمًا.
* جرّبوا العرض كاملًا مرة واحدة على الأقل مع ساعة، حتى تعرفوا الوقت الحقيقي.
* افتحوا لوحة التحكم قبل بدء العرض وزوروا كل الصفحات مرة، حتى يكون العرض المباشر سريعًا.
