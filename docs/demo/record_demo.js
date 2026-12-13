const { chromium } = require('playwright');
const fs = require('fs');
const URL = 'http://localhost:8501';
const log = []; let t0 = 0;
const now = () => (Date.now() - t0) / 1000;

const OVERLAY = `
window.addEventListener('DOMContentLoaded', () => {
  const s = document.createElement('style');
  s.textContent = \`
  #cap{position:fixed;left:50%;bottom:26px;transform:translateX(-50%);max-width:1180px;z-index:2147483647;
    background:rgba(5,10,22,.92);color:#fff;font:600 21px/1.4 Inter,Segoe UI,Arial,sans-serif;padding:14px 24px;
    border-radius:12px;border:1px solid rgba(196,229,56,.55);box-shadow:0 8px 30px rgba(0,0,0,.5);pointer-events:none;
    transition:opacity .25s}
  #cap b{color:#C4E538}
  #stp{position:fixed;right:22px;top:16px;z-index:2147483647;background:#C4E538;color:#0B1426;
    font:700 14px Inter,Arial,sans-serif;padding:6px 12px;border-radius:999px;pointer-events:none}
  #cur{position:fixed;width:26px;height:26px;margin:-13px 0 0 -13px;border-radius:50%;border:3px solid #C4E538;
    background:rgba(196,229,56,.25);z-index:2147483647;pointer-events:none;left:-50px;top:-50px;
    transition:left .6s ease,top .6s ease,transform .15s}\`;
  document.head.appendChild(s);
  for (const id of ['cap','stp','cur']) { const d = document.createElement('div'); d.id = id; if (id!=='cur') d.style.opacity = 0; document.body.appendChild(d); }
});`;

(async () => {
  const b = await chromium.launch();
  const ctx = await b.newContext({ viewport: { width: 1600, height: 900 },
    recordVideo: { dir: '/tmp/video/raw', size: { width: 1600, height: 900 } } });
  await ctx.addInitScript(OVERLAY);
  const p = await ctx.newPage(); p.setDefaultTimeout(8000);
  t0 = Date.now();

  const cap = async (html, secs, step) => {
    await p.evaluate(([h, st]) => { const c = document.getElementById('cap'); if (!c) return;
      c.innerHTML = h; c.style.opacity = h ? 1 : 0;
      const s = document.getElementById('stp'); if (st) { s.textContent = st; s.style.opacity = 1; } }, [html, step || null]);
    log.push({ start: now(), dur: secs, text: html.replace(/<[^>]+>/g, ''), step: step || '' });
    await p.waitForTimeout(secs * 1000);
  };
  const point = async (loc) => {
    const bb = await loc.boundingBox(); if (!bb) return;
    await p.evaluate(([x, y]) => { const c = document.getElementById('cur'); c.style.left = x + 'px'; c.style.top = y + 'px'; },
      [bb.x + bb.width / 2, bb.y + bb.height / 2]);
    await p.waitForTimeout(800);
  };
  const click = async (loc) => { await point(loc); await loc.click(); };
  const scrollTo = async (y, ms = 2500) => {
    await p.evaluate(async ([y, ms]) => { const el = document.querySelector('[data-testid="stMain"]');
      const s = el.scrollTop, n = Math.max(1, Math.round(ms / 30));
      for (let i = 1; i <= n; i++) { el.scrollTop = s + (y - s) * (i / n); await new Promise(r => setTimeout(r, 30)); } }, [y, ms]);
  };
  const nav = async (name) => { await click(p.locator('section[data-testid="stSidebar"] label').filter({ hasText: name }).first()); await p.waitForTimeout(4500); await scrollTo(0, 300); };
  const pick = async (label, opt, typed) => {
    const box = p.locator('[data-testid="stSelectbox"]').filter({ hasText: label }).first();
    await click(box); await p.waitForTimeout(700);
    if (typed) { await p.keyboard.type(typed, { delay: 90 }); await p.waitForTimeout(700); }
    const o = typeof opt === 'number' ? p.locator('[role="option"]').nth(opt) : p.locator('[role="option"]').filter({ hasText: opt }).first();
    await click(o); await p.waitForTimeout(3500);
  };
  const mainRadio = async (text) => { await click(p.locator('[data-testid="stMain"] [role="radiogroup"] label').filter({ hasText: text }).first()); await p.waitForTimeout(3500); };
  const safe = async (what, fn) => { try { await fn(); } catch (e) { console.log('WARN', what, e.message.split('\n')[0]); } };

  // ---------- 0. intro card ----------
  const logTxt = fs.readFileSync('/tmp/st.log', 'utf8').split('\n').filter(l => /Uvicorn|view your|Local URL/.test(l)).join('\n');
  await p.setContent(`<html><body style="margin:0;background:#0B1426;color:#E8EEF7;font-family:Inter,Arial,sans-serif;height:100vh;display:flex;flex-direction:column;justify-content:center;padding:0 120px">
  <div style="color:#C4E538;letter-spacing:.2em;font-weight:700">FOOTBALL SPARK ANALYTICS · DEMO</div>
  <h1 style="font-size:54px;margin:14px 0 6px">Big-data football analytics with Apache Spark</h1>
  <div style="font-size:22px;color:#9FB0C8">4 leagues · 2015/16 · 1,517 matches · 5.32 M events · PySpark medallion pipeline · Spark MLlib · Streamlit</div>
  <div style="margin-top:40px;font-size:18px;color:#9FB0C8">Start the dashboard (Windows PowerShell, from the project folder):</div>
  <pre style="background:#050A16;border:1px solid #23314d;border-radius:10px;padding:18px 22px;font-size:19px;color:#C4E538">.\\.venv\\Scripts\\python.exe -m streamlit run dashboard/app.py</pre>
  <div style="font-size:18px;color:#9FB0C8">Real output of this recording's server:</div>
  <pre style="background:#050A16;border:1px solid #23314d;border-radius:10px;padding:18px 22px;font-size:16px;color:#E8EEF7">${logTxt}</pre></body></html>`);
  await p.evaluate(OVERLAY.replace("window.addEventListener('DOMContentLoaded', () => {", '(() => {').replace(/\}\);\s*$/, '})()'));
  await cap('This demo walks through the <b>Football Spark Analytics</b> dashboard: 7 pages built on gold tables produced by a PySpark pipeline.', 9, 'Intro');
  await cap('The pipeline: <b>raw</b> StatsBomb JSON → <b>bronze</b> Parquet → <b>silver</b> (cleaned, rules R1–R10) → <b>gold</b> analytics tables, all in Spark (local[*]).', 10);
  await cap('Spark MLlib trains an <b>expected-goals (xG)</b> model and a <b>KMeans</b> player-role clustering. The dashboard only reads the gold Parquet with pandas.', 10);
  await cap('The dashboard is started with <b>streamlit run dashboard/app.py</b> and opens at <b>http://localhost:8501</b>.', 7);

  // ---------- 1. Overview ----------
  await p.goto(URL, { waitUntil: 'networkidle' }); await p.waitForTimeout(6000);
  await cap('<b>Overview</b>: headline KPIs for everything in view: matches, goals, goals per match, shots, conversion and pass completion.', 10, '1/7 · Overview');
  await cap('The sidebar holds <b>navigation</b> for the 7 pages and a global <b>league filter</b> that every page respects.', 8);
  await scrollTo(650, 3000);
  await cap('Per-league cards and the <b>league comparison</b>: La Liga scores most (2.74 goals per match), Ligue 1 least (2.52).', 10);
  await scrollTo(1400, 3000);
  await cap('Further down: the season summary charts, all computed by Spark in the gold layer.', 8);
  await scrollTo(0, 2000);
  await safe('remove ligue1', async () => {
    await cap('Interaction: remove <b>Ligue 1</b> from the league filter and the KPIs recompute instantly.', 3);
    await click(p.getByRole('button', { name: 'Remove Ligue 1' })); await p.waitForTimeout(4000);
  });
  await cap('Now the numbers cover only Premier League, La Liga and Serie A.', 7);
  await safe('restore ligue1', async () => {
    await click(p.locator('[data-testid="stMultiSelect"] input').first()); await p.waitForTimeout(800);
    await click(p.locator('[role="option"]').filter({ hasText: 'Ligue 1' }).first()); await p.waitForTimeout(800);
    await p.keyboard.press('Escape'); await p.waitForTimeout(3500);
  });
  await cap('Ligue 1 is added back, so all four leagues are in view again.', 6);

  // ---------- 2. Leagues & Teams ----------
  await nav('Leagues & Teams');
  await cap('<b>Leagues & Teams</b>: the league table rebuilt from events with Spark SQL (<b>RANK() OVER</b>), plus the title race.', 10, '2/7 · Leagues & Teams');
  await cap('Premier League 2015/16: <b>Leicester City</b> champions with 81 points.', 7);
  await scrollTo(700, 3000);
  await cap('The title-race chart uses window functions over matchdays. Its metric can be switched: cumulative points, position, form, xG difference.', 10);
  await safe('metric', async () => { await mainRadio('League position'); });
  await cap('Switched to <b>league position</b> by matchday.', 6);
  await safe('metric2', async () => { await mainRadio('xG difference'); });
  await cap('And <b>rolling xG difference</b> over the last 5 matches, a measure of chance quality, not just results.', 8);
  await scrollTo(0, 1500);
  await safe('laliga', async () => { await mainRadio('La Liga'); });
  await cap('Switch league to <b>La Liga</b>: Barcelona champions with 91 points.', 8);
  await scrollTo(1500, 4000);
  await cap('Team-level stats: home vs away, xG for and against. Home win rate ranges from 41.3% (Premier League) to 48.2% (La Liga).', 10);
  await scrollTo(2600, 3500);
  await cap('Points correlate with <b>xG difference</b> at r = 0.889, far more than with possession (r = 0.639).', 9);

  // ---------- 3. Scouting Center ----------
  await nav('Scouting Center');
  await cap('<b>Scouting Center</b>: 2,681 player-seasons, aggregated in Spark from events and minutes played.', 9, '3/7 · Scouting Center');
  await safe('slider', async () => {
    const s = p.getByRole('slider').first(); await point(s); await s.focus();
    await cap('Filter: raise <b>minimum minutes</b> so small samples drop out.', 3);
    for (let i = 0; i < 6; i++) { await p.keyboard.press('ArrowRight'); await p.waitForTimeout(250); }
    await p.waitForTimeout(3000);
  });
  await cap('The player count updates with the filter.', 5);
  await safe('group', async () => { await pick('Position group', 'Forward'); });
  await cap('Filter: <b>Position group = Forward</b>. The top-15 chart ranks forwards by the chosen metric.', 8);
  await scrollTo(550, 2500);
  await cap('Top scorers 2015/16: Suárez 40, Higuaín 36, Ibrahimović 36. The chart and table follow every filter.', 10);
  await scrollTo(0, 1500);
  await safe('search', async () => {
    const i = p.locator('[data-testid="stTextInput"] input').first(); await click(i);
    await p.keyboard.type('Vardy', { delay: 120 }); await p.keyboard.press('Enter'); await p.waitForTimeout(3500);
  });
  await cap('Search: typing <b>Vardy</b> narrows the list to one player.', 7);
  await safe('clear', async () => { const i = p.locator('[data-testid="stTextInput"] input').first(); await i.fill(''); await p.keyboard.press('Enter'); await p.waitForTimeout(3000); });
  await scrollTo(1300, 3500);
  await cap('<b>Player roles</b>: KMeans (Spark MLlib) on per-90 features. k = 3 was chosen by silhouette (0.407): clusters of 479, 481 and 291 players.', 11);
  await scrollTo(2300, 3500);
  await cap('Shot map for one player: every shot with its xG and outcome.', 6);
  await safe('player', async () => { await pick('Player', 'Su', 'Suárez'); });
  await cap('Pick a player from the list to see that player’s shots on the pitch.', 8);

  // ---------- 4. Match Center ----------
  await nav('Match Center');
  await cap('<b>Match Center</b>: relive any of the 1,517 matches: score, xG race, shot map and pass network.', 9, '4/7 · Match Center');
  await safe('team', async () => { await pick('Team', 'Leicester'); });
  await cap('Filter by team: <b>Leicester City</b>.', 5);
  await safe('match', async () => { await pick('Match', 3); });
  await cap('Choose a match from the list. Everything below is recalculated for that match.', 7);
  await scrollTo(600, 3000);
  await cap('<b>xG race</b>: cumulative expected goals minute by minute, with goals marked.', 9);
  await scrollTo(1300, 3000);
  await cap('<b>Shot map</b>: shot size shows xG. Shots come from the silver shots table (37,888 shots in total).', 9);
  await scrollTo(2100, 3000);
  await cap('<b>Pass network</b>: average positions and pass links between team-mates, from 1.48 M passes.', 9);

  // ---------- 5. xG Analytics ----------
  await nav('xG Analytics');
  await cap('<b>xG Analytics</b>: the Spark MLlib expected-goals model. Logistic Regression, Random Forest and GBT were compared.', 10, '5/7 · xG Analytics');
  await cap('Train/test split by <b>match</b> (no leakage): 29,980 training shots from 1,215 matches, 7,508 test shots from 302 matches.', 10);
  await cap('Selected by test log loss: <b>Logistic Regression</b>, ROC-AUC 0.800, log loss 0.2564, Brier 0.0726. StatsBomb’s own xG: AUC 0.811.', 11);
  await scrollTo(650, 3000);
  await cap('Model comparison chart: all three models beat the baseline (AUC 0.500, log loss 0.3169).', 9);
  await scrollTo(1400, 3000);
  await cap('<b>Calibration</b>: predicted probability vs actual goal rate. Close to the diagonal means probabilities can be trusted.', 10);
  await scrollTo(2200, 3000);
  await cap('Feature effects: distance, angle, opponents in the shooting cone, body part, and shot type.', 9);
  await scrollTo(0, 2000);
  await safe('xgtag', async () => { const l = p.locator('[data-testid="stMain"] [role="radiogroup"] label'); if (await l.count() > 1) await click(l.nth(1)); await p.waitForTimeout(3500); });
  await cap('The <b>model run</b> selector switches between saved model reports.', 7);

  // ---------- 6. Data Quality ----------
  await nav('Data Quality');
  await cap('<b>Data Quality</b>: what the cleaning stage did, counted per league: 5,321,459 events in, 1,517 matches checked.', 10, '6/7 · Data Quality');
  await scrollTo(600, 3000);
  await cap('Cleaning rules <b>R1–R10</b>: clipping off-pitch coordinates, de-duplicating events, standardising team names, checking scores against goals.', 11);
  await scrollTo(1300, 3000);
  await cap('Missing-value report per column and league, and the score-mismatch check that compares each reported score with the goals counted from events.', 10);
  await scrollTo(2100, 3000);
  await cap('These reports are written by the pipeline, not by the dashboard, so they are reproducible.', 8);
  await scrollTo(0, 1500);
  await safe('dqtag', async () => { const l = p.locator('[data-testid="stMain"] [role="radiogroup"] label'); if (await l.count() > 1) await click(l.nth(1)); await p.waitForTimeout(3500); });
  await cap('The <b>report</b> selector switches between quality reports of different pipeline runs.', 7);

  // ---------- 7. Findings ----------
  await nav('Findings');
  await cap('<b>Findings</b>: what the 2015/16 season tells us, every statement computed from the gold tables.', 9, '7/7 · Findings');
  await cap('1. Chance quality explains the table: points vs xG difference r = 0.889.', 8);
  await scrollTo(600, 3000);
  await cap('2. Distance decides goals: conversion 44.7% from 0–6 yd vs 2.3% from 25+ yd. 3. 44.1% conversion with no opponent in the cone vs 4.5% with 3+.', 12);
  await scrollTo(1300, 3000);
  await cap('4. Home advantage is real in all four leagues. 5. Late goals: 918 goals came in minutes 75–90+.', 10);
  await scrollTo(2100, 3000);
  await cap('Limitations: one season, free open data (Ligue 1 has 377 of 380 matches), and xG without tracking data.', 9);

  // ---------- outro ----------
  await nav('Overview');
  await cap('Summary: <b>Spark</b> for heavy processing (5.3 M events), <b>MLlib</b> for xG and roles, <b>Streamlit</b> for exploration. 118 automated tests pass.', 11, 'Summary');
  await cap('Thank you. Questions?', 5);
  await cap('', 1);

  const v = p.video(); await ctx.close(); await b.close();
  fs.renameSync(await v.path(), '/tmp/video/raw.webm');
  fs.writeFileSync('/tmp/video/captions.json', JSON.stringify(log, null, 1));
  console.log('duration', now().toFixed(1));
})();
