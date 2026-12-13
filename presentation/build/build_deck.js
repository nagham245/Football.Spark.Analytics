const pptxgen = require('/tmp/pdf/node_modules/pptxgenjs');
const { applyTheme } = require('/root/.claude/skills/synced/1176d4e6-ac1d-42a7-829d-160ce4304d57_9a05c2d6-f59e-4342-aa97-04cf26c70e2f/pptx/scripts/apply_theme.js');

const NAVY = '0B1426', PANEL = '13203A', PANEL2 = '1A2A4A', LINE = '23314D', LIME = 'C4E538', WHITE = 'F2F5FA', MUTED = '9FB0C8', PITCH = '1F7A4A';
const LG = { PL: '2B9BE0', LL: 'D9701F', SA: '22A876', L1: 'A173EC' };
const IMG = '/tmp/deck/img/';
const THEME = { name: 'Football Spark', headFontFace: 'Calibri', bodyFontFace: 'Calibri',
  colors: { dk1: NAVY, lt1: 'FFFFFF', dk2: PANEL, lt2: WHITE, accent1: LIME, accent2: LG.PL, accent3: LG.LL, accent4: LG.SA, accent5: LG.L1, accent6: PITCH, hlink: LIME, folHlink: MUTED } };

const pres = new pptxgen();
pres.layout = 'LAYOUT_WIDE';
pres.title = 'Football Spark Analytics: final presentation';
pres.author = 'Football Spark Analytics team';
pres.theme = { headFontFace: 'Calibri', bodyFontFace: 'Calibri' };

pres.defineSlideMaster({ title: 'CONTENT', background: { color: NAVY },
  objects: [
    { text: { text: 'Football Spark Analytics', options: { x: 0.6, y: 7.05, w: 6, h: 0.3, fontSize: 10, color: MUTED, margin: 0 } } },
    { placeholder: { options: { name: 'title', type: 'title', x: 0.6, y: 0.35, w: 12.1, h: 0.85, fontSize: 32, bold: true, color: WHITE, margin: 0, valign: 'middle' }, text: '' } },
  ],
  slideNumber: { x: 12.2, y: 7.02, w: 0.5, h: 0.3, fontSize: 10, color: MUTED, align: 'right' } });
pres.defineSlideMaster({ title: 'SECTION', background: { color: PANEL },
  objects: [{ placeholder: { options: { name: 'title', type: 'title', x: 0.9, y: 2.9, w: 11.5, h: 1.2, fontSize: 44, bold: true, color: WHITE, margin: 0 }, text: '' } }],
  slideNumber: { x: 12.2, y: 7.02, w: 0.5, h: 0.3, fontSize: 10, color: MUTED, align: 'right' } });

pres.defineSlideMaster({ title: 'BLANKDARK', background: { color: NAVY } });
let sec = '';
const section = (t) => { sec = t; pres.addSection({ title: t }); };
const slide = (title, notes, master = 'CONTENT') => {
  const s = pres.addSlide({ masterName: master, sectionTitle: sec });
  s.addText(title, { placeholder: 'title' });
  s.addNotes(notes);
  return s;
};
const T = (s, text, o) => s.addText(text, Object.assign({ isTextBox: true, fontSize: 16, color: WHITE, margin: 0, valign: 'top' }, o));
const card = (s, x, y, w, h, fill = PANEL) => s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x, y, w, h, rectRadius: 0.12, fill: { color: fill }, line: { color: LINE, width: 0.75 } });
const stat = (s, x, y, w, big, label, col = LIME) => {
  card(s, x, y, w, 1.55);
  T(s, big, { x: x + 0.25, y: y + 0.18, w: w - 0.5, h: 0.75, fontSize: 36, bold: true, color: col });
  T(s, label, { x: x + 0.25, y: y + 0.95, w: w - 0.5, h: 0.5, fontSize: 13, color: MUTED });
};
const bullets = (s, items, o) => s.addText(items.map((t, i) => ({ text: t, options: { bullet: { indent: 18 }, breakLine: i < items.length - 1 } })),
  Object.assign({ isTextBox: true, fontSize: 16, color: WHITE, margin: 0, valign: 'top', paraSpaceAfter: 8 }, o));
const shot = (s, file, x, y, w) => {
  const h = w * 9 / 16;
  s.addShape(pres.shapes.ROUNDED_RECTANGLE, { x: x - 0.06, y: y - 0.06, w: w + 0.12, h: h + 0.12, rectRadius: 0.08, fill: { color: LINE }, line: { color: LINE } });
  s.addImage({ path: IMG + file + '.jpg', x, y, w, h, altText: 'Dashboard screenshot: ' + file });
};
const chartBase = () => ({ catAxisLabelColor: MUTED, valAxisLabelColor: MUTED, catAxisLabelFontSize: 12, valAxisLabelFontSize: 11,
  catAxisLabelFontFace: 'Calibri', valAxisLabelFontFace: 'Calibri', valGridLine: { color: LINE, size: 0.5 }, catGridLine: { style: 'none' },
  catAxisLineShow: false, valAxisLineShow: false, dataLabelColor: WHITE, dataLabelFontSize: 12, dataLabelFontFace: 'Calibri',
  titleColor: WHITE, titleFontSize: 14, titleFontFace: 'Calibri', showTitle: true, legendColor: MUTED, legendFontFace: 'Calibri', legendFontSize: 12 });

// ---------------- 1. Title ----------------
section('Introduction');
{
  const s = pres.addSlide({ masterName: 'BLANKDARK', sectionTitle: sec });
  s.background = { color: NAVY };
  T(s, 'BIG DATA PROJECT · 2015/16 SEASON', { x: 0.9, y: 1.3, w: 8, h: 0.4, fontSize: 14, bold: true, color: LIME, charSpacing: 3 });
  T(s, 'Football Spark Analytics', { x: 0.9, y: 1.8, w: 6.3, h: 1.2, fontSize: 44, bold: true, color: WHITE });
  T(s, 'Four European leagues, 5.32 million match events, processed with Apache Spark, modelled with Spark MLlib and explored in an interactive dashboard', { x: 0.9, y: 3.15, w: 6.2, h: 1.3, fontSize: 18, color: MUTED });
  T(s, 'Team: Nagham Hassan · Ahmed Hesham · Nour Mohie · Seif Adel · Mohamed Yehia', { x: 0.9, y: 6.2, w: 7, h: 0.4, fontSize: 14, color: MUTED });
  shot(s, 'dashboard_overview', 7.4, 2.0, 5.3);
  s.addNotes('Welcome. Our project is Football Spark Analytics. We took the complete public event data of four top European leagues for the 2015/16 season, about 5.3 million events, processed it with Apache Spark, trained two Spark MLlib models, and built a seven-page dashboard. In the next 15 minutes we explain the data, the pipeline, the analysis, the models and the dashboard, and then show it live.');
}

// ---------------- 2. Idea ----------------
{
  const s = slide('The problem and the idea', 'The question is simple: what actually decides football matches? A match produces about 3,500 recorded events, each with pitch coordinates and nested details. Across four leagues that is over five million rows of nested JSON, too much to handle comfortably in a single pandas process. So we built a Spark pipeline that turns raw events into clean, analysis-ready tables, then answered three questions: which teams create the best chances, how good is each chance, which is the expected goals model, and what roles do players really play, which is the clustering.');
  const items = [['Problem', '~3,500 nested events per match, 5.3 M in total: too big and too nested for one pandas process'],
    ['Goal', 'Turn raw event JSON into clean, analysis-ready tables with Apache Spark'],
    ['Questions', 'What decides results? How good is each chance (xG)? Which roles do players really play?'],
    ['Output', 'Gold tables, two MLlib models and a 7-page interactive dashboard']];
  items.forEach(([h, b], i) => {
    const y = 1.6 + i * 1.3;
    s.addShape(pres.shapes.OVAL, { x: 0.7, y: y + 0.1, w: 0.6, h: 0.6, fill: { color: LIME }, line: { color: LIME } });
    T(s, String(i + 1), { x: 0.7, y: y + 0.1, w: 0.6, h: 0.6, fontSize: 18, bold: true, color: NAVY, align: 'center', valign: 'middle' });
    T(s, h, { x: 1.55, y: y, w: 4.5, h: 0.4, fontSize: 18, bold: true, color: LIME });
    T(s, b, { x: 1.55, y: y + 0.42, w: 5.2, h: 0.75, fontSize: 15, color: WHITE });
  });
  shot(s, 'dashboard_findings', 7.1, 1.75, 5.6);
  T(s, 'Findings page: every statement is computed from the gold tables', { x: 7.1, y: 5.1, w: 5.6, h: 0.4, fontSize: 12, color: MUTED });
}

// ---------------- 3. Dataset ----------------
{
  const s = slide('Dataset: StatsBomb Open Data, 2015/16', 'Our data is StatsBomb Open Data, which is free for non-commercial research with attribution. We use the 2015/16 season of the Premier League, La Liga, Serie A and Ligue 1. That is 1,517 matches; Ligue 1 has 377 of 380 matches because StatsBomb did not publish three. In total 5,321,459 events in 3,038 JSON files, about 4.3 gigabytes. Each league has around 1.3 million events, as the chart shows. Events are nested: a shot carries its location, end location, body part, technique and a freeze frame of every visible player.');
  stat(s, 0.6, 1.5, 2.9, '1,517', 'matches (L1: 377 of 380)');
  stat(s, 3.7, 1.5, 2.9, '5.32 M', 'events in 3,038 JSON files (4.3 GB)');
  stat(s, 0.6, 3.25, 2.9, '37,888', 'shots · 3,997 goals');
  stat(s, 3.7, 3.25, 2.9, '2,681', 'player-seasons · 80 teams');
  T(s, 'Nested JSON: each event has type, team, player, x/y location, timestamp and type-specific details (shots include a freeze frame of visible players). Licence: free for non-commercial research, with attribution.', { x: 0.6, y: 5.1, w: 6.0, h: 1.4, fontSize: 14, color: MUTED });
  s.addChart(pres.charts.BAR, [{ name: 'Events', labels: ['Premier League', 'La Liga', 'Serie A', 'Ligue 1'], values: [1313773, 1295354, 1353739, 1358593] }],
    Object.assign(chartBase(), { x: 7.0, y: 1.5, w: 5.7, h: 5.0, barDir: 'bar', title: 'Events per league', chartColors: [LG.PL, LG.LL, LG.SA, LG.L1], invertedColors: [LG.PL, LG.LL, LG.SA, LG.L1],
      showValue: true, dataLabelPosition: 'inEnd', dataLabelFormatCode: '#,##0', valAxisLabelFormatCode: '#,##0,"k"', showLegend: false, barGapWidthPct: 45, valAxisHidden: true, catAxisOrientation: 'maxMin' }));
}

// ---------------- 4. Technologies ----------------
{
  const s = slide('Technologies', 'Everything is Python. Apache Spark 4.0 through PySpark does all the heavy lifting: reading JSON, cleaning, joins, aggregations and window functions. Spark MLlib trains the models. Parquet is our storage format between stages. The dashboard is Streamlit with Plotly charts, and it only reads the finished gold tables with pandas. pytest runs 118 automated tests. On Windows, Spark needs Java 17 and the Hadoop winutils helper.');
  const tech = [['Apache Spark 4.0 · PySpark', 'Distributed processing: read, clean, join, aggregate, window functions, Spark SQL'],
    ['Spark MLlib', 'Pipelines, Logistic Regression, Random Forest, GBT, KMeans, CrossValidator'],
    ['Parquet', 'Columnar storage for bronze, silver and gold; partitioned by competition'],
    ['Streamlit + Plotly', '7-page interactive dashboard over the gold tables'],
    ['pandas', 'Reads the small gold tables inside the dashboard (cached)'],
    ['pytest', '118 automated tests on cleaning, analytics, models and dashboard'],
    ['Java 17 + Hadoop winutils', 'Runtime that Spark needs on Windows'],
    ['StatsBomb Open Data', 'Source events, downloaded by our own script']];
  tech.forEach(([h, b], i) => {
    const col = i % 2, row = Math.floor(i / 2), x = 0.6 + col * 6.15, y = 1.5 + row * 1.33;
    card(s, x, y, 5.95, 1.15);
    T(s, h, { x: x + 0.25, y: y + 0.13, w: 5.5, h: 0.4, fontSize: 17, bold: true, color: LIME });
    T(s, b, { x: x + 0.25, y: y + 0.53, w: 5.5, h: 0.55, fontSize: 14, color: WHITE });
  });
}

// ---------------- 5. Workflow ----------------
section('Pipeline');
{
  const s = slide('Workflow: a medallion pipeline in Spark', 'The pipeline follows the medallion pattern. Raw: the JSON files exactly as downloaded. Bronze: Spark reads them with stored schemas and writes Parquet, adding the source file name. Silver: our cleaning rules R1 to R10 produce clean events, shots, passes, matches and player minutes, plus a data-quality report. Gold: analytics tables such as the league table, team form and player season stats. The ML stage reads silver shots for the xG model and gold player stats for clustering. The dashboard reads only gold, so it starts fast and never runs Spark.');
  const steps = [['Raw', 'StatsBomb JSON\n3,038 files, 4.3 GB'], ['Bronze', 'Parquet with\nstored schemas'], ['Silver', 'Cleaned tables\nrules R1–R10'], ['Gold', 'Analytics tables\nSpark SQL, windows'], ['MLlib', 'xG model +\nKMeans roles'], ['Dashboard', 'Streamlit\n7 pages']];
  steps.forEach(([h, b], i) => {
    const x = 0.6 + i * 2.1;
    card(s, x, 2.0, 1.8, 1.9, i === 5 ? PITCH : PANEL);
    T(s, h, { x: x + 0.15, y: 2.2, w: 1.5, h: 0.45, fontSize: 19, bold: true, color: LIME, align: 'center' });
    T(s, b, { x: x + 0.1, y: 2.8, w: 1.6, h: 0.9, fontSize: 13, color: WHITE, align: 'center' });
    if (i < 5) s.addShape(pres.shapes.RIGHT_TRIANGLE, { x: x + 1.86, y: 2.8, w: 0.18, h: 0.3, rotate: 90, fill: { color: LIME }, line: { color: LIME } });
  });
  bullets(s, ['Each stage is one script: download → bronze → clean → analytics → xg_model / player_roles',
    'Every stage reads the previous layer from disk, so any stage can be re-run alone',
    'Spark runs in local[*] mode: all CPU cores of one machine',
    'The dashboard never runs Spark: it reads finished gold Parquet with pandas'], { x: 0.6, y: 4.5, w: 12, h: 2.2, fontSize: 16 });
}

// ---------------- 6. Cleaning ----------------
{
  const s = slide('Data cleaning and preprocessing', 'Cleaning happens in the silver stage, in clean.py. We wrote ten rules, R1 to R10. R1 removes duplicate event ids; none were found. R2 clips coordinates outside the 120 by 80 pitch, and missing locations stay null rather than being invented. R4 and R5 handle pass outcomes: null means complete, by StatsBomb convention, and unknown outcomes are excluded from completion percentage. R9 is a validation: goals counted from the events must equal the final score, and there were zero mismatches. R10 gives each team id one canonical name, which fixed 33,947 Ligue 1 rows. Missing values are counted per key column of every silver table. The quality report counts what each rule changed, per league, and the Data Quality page shows it.');
  const rows = [['R1', 'Duplicate event id: keep the first (0 found)'], ['R2', 'Location outside 120×80: clip to pitch; missing stays null'],
    ['R3', 'Negative duration: set to null'], ['R4–R5', 'Pass outcome null = Complete; Unknown excluded from completion %'],
    ['R6–R8', 'Null flags = false; system events and shots without freeze frame kept, flagged'],
    ['R9', 'Goals in events vs final score: 0 mismatches'], ['R10', 'One name per team id (33,947 Ligue 1 rows fixed)']];
  s.addTable([[{ text: 'Rule', options: { bold: true, color: NAVY, fill: { color: LIME } } }, { text: 'What it does', options: { bold: true, color: NAVY, fill: { color: LIME } } }],
    ...rows.map(r => [{ text: r[0], options: { bold: true, color: LIME } }, { text: r[1] }])],
    { x: 0.6, y: 1.5, w: 6.6, colW: [1.2, 5.4], fontSize: 14, color: WHITE, fill: { color: PANEL }, border: { type: 'solid', color: LINE, pt: 0.75 }, rowH: 0.5, fontFace: 'Calibri', margin: 0.06 });
  T(s, 'Counts per league and code line numbers are in the project guide, section 5.3.', { x: 0.6, y: 6.15, w: 6.6, h: 0.4, fontSize: 12, color: MUTED });
  shot(s, 'quality_1', 7.6, 1.5, 5.1);
  T(s, 'Data Quality page: rule counts per league', { x: 7.6, y: 4.5, w: 5.1, h: 0.35, fontSize: 12, color: MUTED });
}

// ---------------- 7. Spark ----------------
{
  const s = slide('How we use Apache Spark', 'This is where Spark earns its place. We read JSON with stored schemas instead of inference. We use broadcast joins for small lookup tables, Spark SQL with RANK OVER for the league table, window functions for form and cumulative points, and higher-order functions on the nested freeze frame array to count defenders in the shooting cone without exploding it. We measured the choices: reading Parquet took 0.43 seconds against 3.16 for JSON; a broadcast join 0.44 against 0.60 for sort-merge; and a cached table 0.43 against 0.90 uncached.');
  const items = [['Stored schemas', 'No schema inference on 3,038 JSON files'], ['Broadcast joins', 'Small lookup tables sent to every executor'],
    ['Spark SQL', 'League table with RANK() OVER (PARTITION BY league)'], ['Window functions', 'Cumulative points, form over the last 5 matches'],
    ['Higher-order functions', 'Count opponents in the shot cone inside the freeze-frame array'], ['Partitioned Parquet', 'Partitioned by competition and season; cache for reused tables']];
  items.forEach(([h, b], i) => {
    const y = 1.5 + i * 0.86;
    T(s, h, { x: 0.6, y, w: 2.7, h: 0.75, fontSize: 16, bold: true, color: LIME });
    T(s, b, { x: 3.3, y, w: 3.6, h: 0.75, fontSize: 14, color: WHITE });
  });
  s.addChart(pres.charts.BAR, [{ name: 'Slower option', labels: ['Read JSON vs Parquet', 'Sort-merge vs broadcast join', 'No cache vs cache'], values: [3.16, 0.60, 0.90] },
    { name: 'Faster option', labels: ['Read JSON vs Parquet', 'Sort-merge vs broadcast join', 'No cache vs cache'], values: [0.43, 0.44, 0.43] }],
    Object.assign(chartBase(), { x: 7.2, y: 1.5, w: 5.5, h: 5.0, barDir: 'col', title: 'Measured run time (seconds)', chartColors: ['5B6B86', LIME],
      showValue: true, dataLabelPosition: 'outEnd', dataLabelFormatCode: '0.00', showLegend: true, legendPos: 'b', valAxisHidden: true, barGapWidthPct: 60 }));
}

// ---------------- 8. EDA distance ----------------
section('Analysis');
{
  const s = slide('EDA: where goals come from', 'Our exploratory analysis started with shots. Distance dominates: from 0 to 6 yards 44.7 percent of shots are goals; from 25 yards or more only 2.3 percent, yet 29 percent of all shots are taken from there. Pressure matters too: with no opponent in the shooting cone, 44.1 percent go in; with three or more, only 4.5 percent. These are exactly the features the xG model learns from.');
  s.addChart(pres.charts.BAR, [{ name: 'Conversion %', labels: ['0–6 yd', '6–12 yd', '12–18 yd', '18–25 yd', '25+ yd'], values: [44.7, 17.7, 12.0, 5.2, 2.3] }],
    Object.assign(chartBase(), { x: 0.6, y: 1.5, w: 7.2, h: 5.0, barDir: 'col', title: 'Shot conversion by distance (%)', chartColors: [LIME],
      showValue: true, dataLabelPosition: 'outEnd', dataLabelFormatCode: '0.0', showLegend: false, valAxisHidden: true, barGapWidthPct: 50 }));
  stat(s, 8.3, 1.5, 4.4, '44.1%', 'conversion with no opponent in the shooting cone');
  stat(s, 8.3, 3.25, 4.4, '4.5%', 'conversion with 3+ opponents in the cone', LG.LL);
  stat(s, 8.3, 5.0, 4.4, '57.6%', 'of all shots are taken inside the box', WHITE);
}

// ---------------- 9. EDA timing + home ----------------
{
  const s = slide('EDA: timing and home advantage', 'Two more patterns. Goals come late: 918 of the 3,997 goals were scored from the 75th minute on, the most of any 15-minute block, as tired defences open up and trailing teams push. And home advantage is real in every league: home teams win between 41.3 percent of matches in the Premier League and 48.2 percent in La Liga, while away teams win only 27.6 to 30.5 percent.');
  s.addChart(pres.charts.BAR, [{ name: 'Goals', labels: ['0–15', '15–30', '30–45+', '45–60', '60–75', '75–90+'], values: [518, 579, 671, 658, 653, 918] }],
    Object.assign(chartBase(), { x: 0.6, y: 1.5, w: 6.0, h: 5.0, barDir: 'col', title: 'Goals by match minute (all four leagues)', chartColors: [LIME],
      showValue: true, dataLabelPosition: 'outEnd', dataLabelFormatCode: '0', showLegend: false, valAxisHidden: true, barGapWidthPct: 40 }));
  s.addChart(pres.charts.BAR, [{ name: 'Home win %', labels: ['Premier League', 'La Liga', 'Serie A', 'Ligue 1'], values: [41.3, 48.2, 46.1, 42.4] }],
    Object.assign(chartBase(), { x: 6.9, y: 1.5, w: 5.8, h: 5.0, barDir: 'col', title: 'Home win rate (%)', chartColors: [LG.PL, LG.LL, LG.SA, LG.L1], invertedColors: [LG.PL, LG.LL, LG.SA, LG.L1],
      showValue: true, dataLabelPosition: 'outEnd', dataLabelFormatCode: '0.0', showLegend: false, valAxisHidden: true, barGapWidthPct: 50, valAxisMinVal: 0 }));
}

// ---------------- 10. Correlation ----------------
{
  const s = slide('The main finding: chance quality decides the table', 'Our most important finding. Across all 80 team-seasons, final points correlate with expected-goals difference at r equals 0.889, and with possession only at 0.639. Within each league the correlation with xG difference is between 0.84 and 0.91. In other words: creating better chances than you concede explains the table far better than having the ball. The champions confirm it: Leicester 81 points, Barcelona 91, Juventus 91, and PSG 93.');
  s.addChart(pres.charts.BAR, [{ name: 'r', labels: ['xG difference', 'Possession'], values: [0.889, 0.639] }],
    Object.assign(chartBase(), { x: 0.6, y: 1.5, w: 5.4, h: 5.0, barDir: 'bar', title: 'Correlation with final points (80 team-seasons)', chartColors: [LIME, '5B6B86'], invertedColors: [LIME, '5B6B86'],
      showValue: true, dataLabelPosition: 'outEnd', dataLabelFormatCode: '0.000', showLegend: false, valAxisHidden: true, valAxisMaxVal: 1, valAxisMinVal: 0, barGapWidthPct: 50, catAxisOrientation: 'maxMin' }));
  shot(s, 'findings_1', 6.5, 1.5, 6.2);
  T(s, 'Per league, r(points, xG difference) = 0.84–0.91. Champions: Leicester 81 · Barcelona 91 · Juventus 91 · PSG 93 pts.', { x: 6.5, y: 5.2, w: 6.2, h: 0.8, fontSize: 14, color: MUTED });
}

// ---------------- 11. xG model ----------------
section('Machine learning');
{
  const s = slide('Machine learning: the expected-goals (xG) model', 'Expected goals is the probability that a shot becomes a goal. We used 37,488 non-penalty shots and Spark MLlib pipelines: 13 features such as distance, angle and opponents in the shooting cone, with StatsBomb’s own xG deliberately excluded to avoid leakage, then three classifiers, Logistic Regression, Random Forest and Gradient-Boosted Trees, tuned with cross-validation. The key design choice: we split by match, not by shot, so no match appears in both train and test. That is 29,980 training shots from 1,215 matches and 7,508 test shots from 302 matches. We selected by test log loss because we need good probabilities, not only ranking. Logistic Regression won: ROC-AUC 0.800, log loss 0.2564, Brier 0.0726, close to StatsBomb’s commercial model at 0.811.');
  bullets(s, ['37,488 non-penalty shots; 13 features: distance, angle, opponents in cone, GK position, body part, technique, pressure…',
    'Split by match (no leakage): train 29,980 shots / 1,215 matches · test 7,508 / 302',
    'Logistic Regression, Random Forest, GBT; CrossValidator with match-based folds',
    'Selected on test log loss → Logistic Regression'], { x: 0.6, y: 1.5, w: 5.6, h: 3.4, fontSize: 15 });
  stat(s, 0.6, 5.0, 2.7, '0.800', 'ROC-AUC (LR, test)');
  stat(s, 3.5, 5.0, 2.7, '0.2564', 'log loss (LR, test)', WHITE);
  s.addChart(pres.charts.BAR, [{ name: 'ROC-AUC (test)', labels: ['Baseline', 'Random Forest', 'Logistic Reg.', 'GBT', 'StatsBomb xG'], values: [0.500, 0.790, 0.800, 0.801, 0.811] }],
    Object.assign(chartBase(), { x: 6.6, y: 1.5, w: 6.1, h: 5.0, barDir: 'col', title: 'ROC-AUC on 7,508 test shots (higher is better)', chartColors: ['5B6B86', LG.PL, LIME, LG.SA, MUTED], invertedColors: ['5B6B86', LG.PL, LIME, LG.SA, MUTED],
      showValue: true, dataLabelPosition: 'outEnd', dataLabelFormatCode: '0.000', showLegend: false, valAxisHidden: true, valAxisMinVal: 0, valAxisMaxVal: 1, barGapWidthPct: 45 }));
}

// ---------------- 12. Calibration ----------------
{
  const s = slide('Can the xG probabilities be trusted?', 'A good xG model must be calibrated: when it says 0.25, about a quarter of those shots should be goals. We grouped the test shots into ten bins of predicted probability and compared with the actual goal rate. The line follows the diagonal closely in the bins that hold most shots; the noisier bins at the top hold only a few dozen shots each. All three models beat the baseline log loss of 0.3169, and Logistic Regression had the best log loss, 0.2564.');
  const labels = ['0.04', '0.14', '0.24', '0.34', '0.45', '0.54', '0.65', '0.75', '0.87', '0.94'];
  s.addChart(pres.charts.LINE, [{ name: 'Logistic Regression (observed goal rate)', labels, values: [0.0398, 0.1551, 0.2657, 0.3645, 0.4423, 0.3404, 0.6512, 0.6765, 0.9091, 1.0] },
    { name: 'Perfect calibration', labels, values: [0.0418, 0.1402, 0.2443, 0.3414, 0.4451, 0.5378, 0.6498, 0.7494, 0.8651, 0.9379] }],
    Object.assign(chartBase(), { x: 0.6, y: 1.5, w: 7.4, h: 5.0, title: 'Observed goal rate vs mean predicted xG (10 bins, test set)', chartColors: [LIME, '5B6B86'], lineSize: 2, lineDataSymbolSize: 8,
      showLegend: true, legendPos: 'b', valAxisMinVal: 0, valAxisMaxVal: 1, valAxisLabelFormatCode: '0.0', showCatAxisTitle: true, catAxisTitle: 'Mean predicted xG', catAxisTitleColor: MUTED, catAxisTitleFontSize: 12 }));
  s.addTable([[{ text: 'Test set', options: { bold: true, color: NAVY, fill: { color: LIME } } }, { text: 'Log loss', options: { bold: true, color: NAVY, fill: { color: LIME } } }, { text: 'Brier', options: { bold: true, color: NAVY, fill: { color: LIME } } }],
    ['Logistic Regression', '0.2564', '0.0726'], ['GBT', '0.2571', '0.0725'], ['Random Forest', '0.2658', '0.0747'], ['Baseline', '0.3169', '0.0870'], ['StatsBomb xG', '0.2503', '0.0706']],
    { x: 8.4, y: 1.6, w: 4.3, colW: [2.1, 1.1, 1.1], fontSize: 14, color: WHITE, fill: { color: PANEL }, border: { type: 'solid', color: LINE, pt: 0.75 }, rowH: 0.48, fontFace: 'Calibri', margin: 0.08 });
  T(s, 'Lower is better for both. Bins above 0.5 hold fewer than 50 shots each, so they are noisier.', { x: 8.4, y: 4.75, w: 4.3, h: 0.9, fontSize: 13, color: MUTED });
}

// ---------------- 13. KMeans ----------------
{
  const s = slide('Player roles with KMeans clustering', 'The second model groups players by what they do, not by their listed position. We took players with enough minutes, built 11 per-90 features such as shots, npxG, key passes, pressures, interceptions, dribbles and clearances, standardised them, and ran Spark MLlib KMeans for k from 3 to 8. The silhouette score was highest at k equals 3, 0.407, so we chose three roles: defenders, for example Wes Morgan; midfield ball-winners and wide players, for example Darren Fletcher; and attackers, for example Harry Kane and Jamie Vardy. The cluster sizes are 479, 481 and 291 players.');
  s.addChart(pres.charts.LINE, [{ name: 'Silhouette', labels: ['k=3', 'k=4', 'k=5', 'k=6', 'k=7', 'k=8'], values: [0.407, 0.380, 0.358, 0.350, 0.317, 0.294] }],
    Object.assign(chartBase(), { x: 0.6, y: 1.5, w: 6.0, h: 5.0, title: 'Silhouette score by k (higher is better)', chartColors: [LIME], lineSize: 2, lineDataSymbolSize: 9,
      showValue: true, dataLabelPosition: 't', dataLabelFormatCode: '0.000', showLegend: false, valAxisMinVal: 0.25, valAxisMaxVal: 0.45, valAxisLabelFormatCode: '0.00' }));
  [['479', 'defenders (e.g. Wes Morgan)'], ['481', 'ball-winners and wide players'], ['291', 'attackers (e.g. Kane, Vardy)']].forEach(([n, l], i) => stat(s, 7.0, 1.5 + i * 1.75, 2.6, n, l, [LG.PL, LG.SA, LG.LL][i]));
  T(s, 'k = 3 chosen by best silhouette (0.407). 11 per-90 features, standardised (StandardScaler), players with enough minutes only.', { x: 9.85, y: 1.6, w: 2.85, h: 4.8, fontSize: 15, color: MUTED });
}

// ---------------- 14. Dashboard overview ----------------
section('Dashboard');
{
  const s = slide('The dashboard: 7 pages', 'The dashboard is built with Streamlit and Plotly and has seven pages. Overview gives the headline numbers; Leagues and Teams the tables and title race; Scouting Center finds and compares players; Match Center replays any match; xG Analytics shows the model; Data Quality shows what cleaning did; Findings summarises the season. A global league filter in the sidebar applies to every page. The dashboard reads only gold Parquet files, cached, so pages switch in a second or two.');
  const pages = [['Overview', 'KPIs and league comparison'], ['Leagues & Teams', 'Table, title race, home/away'], ['Scouting Center', 'Filter, rank and compare players'],
    ['Match Center', 'Score, xG race, shot map, pass network'], ['xG Analytics', 'Model metrics and calibration'], ['Data Quality', 'Cleaning rules and missing values'], ['Findings', 'What the season tells us']];
  pages.forEach(([h, b], i) => {
    const y = 1.45 + i * 0.75;
    s.addShape(pres.shapes.OVAL, { x: 0.6, y: y + 0.08, w: 0.45, h: 0.45, fill: { color: LIME }, line: { color: LIME } });
    T(s, String(i + 1), { x: 0.6, y: y + 0.08, w: 0.45, h: 0.45, fontSize: 14, bold: true, color: NAVY, align: 'center', valign: 'middle' });
    T(s, h, { x: 1.25, y: y + 0.02, w: 2.4, h: 0.6, fontSize: 16, bold: true, color: WHITE, valign: 'middle' });
    T(s, b, { x: 3.6, y: y + 0.02, w: 2.9, h: 0.6, fontSize: 13, color: MUTED, valign: 'middle' });
  });
  shot(s, 'dashboard_overview', 6.8, 1.6, 5.9);
  T(s, 'Global league filter in the sidebar applies to every page', { x: 6.8, y: 5.0, w: 5.9, h: 0.4, fontSize: 12, color: MUTED });
}

const pageSlide = (title, img, img2, points, notes) => {
  const s = slide(title, notes);
  shot(s, img, 0.6, 1.45, 8.4);
  if (img2) shot(s, img2, 9.35, 1.45, 3.35);
  bullets(s, points, { x: 9.35, y: img2 ? 3.55 : 1.45, w: 3.35, h: img2 ? 3.2 : 5.2, fontSize: 14 });
};
pageSlide('Page 1 · Overview', 'dashboard_overview', 'overview_1', ['1,517 matches, 3,997 goals, 2.63 goals per match', 'One card per league with its champion', 'League comparison: goals, shots, conversion, passing'],
  'The Overview page. Along the top are the headline KPIs for everything in view: 1,517 matches, 3,997 goals, 2.63 goals per match. Below, one card per league, and the league comparison: La Liga scores the most at 2.74 goals per match and Ligue 1 the least at 2.52, while Serie A has the best pass completion at 78 percent.');
pageSlide('Page 2 · Leagues & Teams', 'dashboard_teams', 'teams_1', ['League table rebuilt from events (Spark SQL, RANK)', 'Title race: points, position, form, xG difference', 'Home vs away and xG for/against per team'],
  'Leagues and Teams. The table here is rebuilt from the events with Spark SQL and a RANK window function, and it matches the real final table: Leicester champions with 81 points. The title race chart can switch between cumulative points, league position, form over the last five matches, and rolling xG difference.');
pageSlide('Page 3 · Scouting Center', 'dashboard_players', 'players_2', ['Filters: minimum minutes, position, team, search', 'Top 15 by any metric; Suárez 40 goals', 'KMeans role of each player; shot map'],
  'The Scouting Center covers 2,681 player-seasons. You can filter by minimum minutes, position group and team, search by name, and rank by any metric. Top scorers were Suárez with 40, Higuaín and Ibrahimović with 36. Further down, each player gets the KMeans role, and a shot map shows every shot with its xG.');
pageSlide('Page 4 · Match Center', 'dashboard_match', 'match_1', ['Pick league, team and any of 1,517 matches', 'xG race minute by minute', 'Shot map and pass network'],
  'The Match Center replays any of the 1,517 matches. Pick a league, a team and a match; you get the score, the match stats, the xG race, which is cumulative expected goals minute by minute, the shot map, and the pass network built from average positions and pass links.');
pageSlide('Page 5 · xG Analytics', 'dashboard_model', 'model_1', ['Model metrics: AUC 0.800, log loss 0.2564', 'Comparison of LR, RF, GBT and baseline', 'Calibration and comparison with StatsBomb xG'],
  'xG Analytics shows the model exactly as trained: the selected Logistic Regression with ROC-AUC 0.800, log loss 0.2564 and Brier score 0.0726, the comparison with Random Forest, GBT and the baseline, the calibration curve, and our xG against StatsBomb’s xG shot by shot.');
pageSlide('Page 6 · Data Quality', 'dashboard_quality', 'quality_2', ['5,321,459 events checked', 'What each cleaning rule changed, per league', 'Missing values per column; score check'],
  'Data Quality makes the cleaning transparent. It shows how many rows each rule touched, per league, the missing values per column, and the score check that compares reported scores with goals counted from events. These numbers are written by the pipeline itself, so they are reproducible.');
pageSlide('Page 7 · Findings', 'dashboard_findings', 'findings_2', ['Points vs xG difference: r = 0.889', 'Distance and pressure decide conversion', 'Home advantage; late goals; limitations'],
  'Findings summarises the season in plain language, with the evidence chart beside each statement: chance quality explains the table, distance and pressure decide conversion, home advantage is real everywhere, many goals come late, and the limitations of what we can claim.');

// ---------------- Results ----------------
section('Conclusion');
{
  const s = slide('Results', 'To sum up the results. Technically: a reproducible Spark pipeline that turns 5.3 million raw events into clean, tested tables, with measured performance choices. Analytically: xG difference explains points far better than possession. For machine learning: an xG model with ROC-AUC 0.800, close to a commercial model, and three data-driven player roles. And the dashboard puts all of it in seven interactive pages. 118 automated tests pass.');
  stat(s, 0.6, 1.5, 3.9, '5.32 M', 'events processed end to end with PySpark');
  stat(s, 4.7, 1.5, 3.9, 'r = 0.889', 'points vs xG difference (possession: 0.639)');
  stat(s, 8.8, 1.5, 3.9, '0.800', 'xG ROC-AUC on unseen matches (StatsBomb 0.811)');
  stat(s, 0.6, 3.3, 3.9, '3 roles', 'KMeans, silhouette 0.407');
  stat(s, 4.7, 3.3, 3.9, '7 pages', 'interactive Streamlit dashboard');
  stat(s, 8.8, 3.3, 3.9, '118', 'automated tests passed (1 skipped)', WHITE);
  T(s, 'Test run: python -m pytest -q → 118 passed, 1 skipped (the skipped test checks all 80 crest images, which are not in the repository yet).', { x: 0.6, y: 5.3, w: 12.1, h: 0.8, fontSize: 14, color: MUTED });
}
{
  const s = slide('Limitations and future work', 'We are honest about the limits. It is one season only, so we cannot study trends over time. The data is free open data: Ligue 1 is missing three matches, and there is no tracking data, so our xG does not know where every player was, only those in the freeze frame. Spark ran on one machine in local mode; on a real cluster the same code would scale out. Future work: more seasons, tracking data, a cluster deployment, and models for passes and defensive actions.');
  card(s, 0.6, 1.5, 5.9, 4.9);
  T(s, 'Limitations', { x: 0.9, y: 1.7, w: 5.3, h: 0.5, fontSize: 22, bold: true, color: LG.LL });
  bullets(s, ['One season (2015/16) only: no trends over time', 'Open data: Ligue 1 has 377 of 380 matches', 'No tracking data: xG sees only the freeze frame', 'Spark ran in local mode on one machine', 'Club crests not yet included (licensing)'], { x: 0.9, y: 2.35, w: 5.3, h: 3.9, fontSize: 16 });
  card(s, 6.8, 1.5, 5.9, 4.9);
  T(s, 'Future work', { x: 7.1, y: 1.7, w: 5.3, h: 0.5, fontSize: 22, bold: true, color: LIME });
  bullets(s, ['Add more seasons and leagues', 'Use tracking data for richer xG features', 'Run on a real Spark cluster', 'Models for passes and defensive actions (xT, OBV-style)', 'Add licensed club crests'], { x: 7.1, y: 2.35, w: 5.3, h: 3.9, fontSize: 16 });
}
{
  const s = slide('Team and responsibilities', 'Our team of five split the work by pipeline stage. Member 1 handled dataset collection and preprocessing. Member 2 the Spark architecture and data pipeline. Member 3 the exploratory analysis and findings. Member 4 machine learning and player clustering. Member 5 the dashboard, integration, testing and this presentation. Each of us can explain our own part in detail, and each part connects to the next.');
  const team = [['Member 1', 'Dataset collection and preprocessing'], ['Member 2', 'Spark architecture and data pipeline'], ['Member 3', 'EDA and analytical findings'],
    ['Member 4', 'Machine Learning and player clustering'], ['Member 5', 'Dashboard, integration, testing, and presentation']];
  const cols = [LG.PL, LG.LL, LG.SA, LG.L1, LIME];
  team.forEach(([n, r], i) => {
    const x = 0.6 + i * 2.45;
    card(s, x, 1.8, 2.25, 3.6);
    s.addShape(pres.shapes.OVAL, { x: x + 0.62, y: 2.1, w: 1.0, h: 1.0, fill: { color: cols[i] }, line: { color: cols[i] } });
    T(s, String(i + 1), { x: x + 0.62, y: 2.1, w: 1.0, h: 1.0, fontSize: 28, bold: true, color: NAVY, align: 'center', valign: 'middle' });
    T(s, n, { x: x + 0.15, y: 3.35, w: 1.95, h: 0.45, fontSize: 18, bold: true, color: WHITE, align: 'center' });
    T(s, r, { x: x + 0.15, y: 3.9, w: 1.95, h: 1.3, fontSize: 14, color: MUTED, align: 'center' });
  });
  T(s, 'Replace “Member 1–5” with your names before presenting.', { x: 0.6, y: 5.8, w: 12, h: 0.4, fontSize: 12, color: MUTED });
}
{
  const s = pres.addSlide({ masterName: 'BLANKDARK', sectionTitle: sec });
  s.background = { color: NAVY };
  T(s, 'Thank you · Questions?', { x: 0.9, y: 2.4, w: 11.5, h: 1.1, fontSize: 44, bold: true, color: WHITE });
  T(s, 'Live demo: streamlit run dashboard/app.py → http://localhost:8501', { x: 0.9, y: 3.75, w: 11, h: 0.5, fontSize: 18, color: LIME });
  T(s, 'Data: StatsBomb Open Data (free for non-commercial research, with attribution).', { x: 0.9, y: 4.4, w: 11, h: 0.5, fontSize: 14, color: MUTED });
  s.addNotes('Thank you for listening. We are happy to take questions, and we can show any page of the dashboard live. Data credit goes to StatsBomb Open Data.');
}

(async () => {
  const out = '/tmp/deck/Football_Spark_Analytics_Final.pptx';
  await pres.writeFile({ fileName: out });
  await applyTheme(out, THEME);
  console.log('written', out);
})();
