const { chromium } = require('playwright');
const fs = require('fs');
const URL = 'http://localhost:8501';
const seg = JSON.parse(fs.readFileSync('/tmp/v2/segments_d.json', 'utf8'));
const FONT = fs.readFileSync('/tmp/v2/font.b64', 'utf8');
const CODE = fs.readFileSync('/tmp/v2/code.txt', 'utf8').replace(/&/g,'&amp;').replace(/</g,'&lt;');
const log = []; let t0 = 0; const now = () => (Date.now() - t0) / 1000;
const OVERLAY_BODY = `
  const s = document.createElement('style');
  s.textContent = "@font-face{font-family:NSA;src:url(data:font/woff2;base64,${FONT}) format('woff2');font-weight:600}" +
  "#sub{position:fixed;left:50%;bottom:30px;transform:translateX(-50%);max-width:1250px;z-index:2147483647;direction:rtl;text-align:center;" +
  "background:rgba(5,10,22,.90);color:#fff;font:600 27px/1.6 NSA,'Noto Sans Arabic',sans-serif;padding:12px 28px;border-radius:12px;" +
  "border:1px solid rgba(196,229,56,.5);box-shadow:0 8px 30px rgba(0,0,0,.5);pointer-events:none;unicode-bidi:plaintext}" +
  "#stp{position:fixed;right:22px;top:16px;z-index:2147483647;background:#C4E538;color:#0B1426;font:700 14px Arial,sans-serif;padding:6px 12px;border-radius:999px;pointer-events:none}" +
  "#cur{position:fixed;width:26px;height:26px;margin:-13px 0 0 -13px;border-radius:50%;border:3px solid #C4E538;background:rgba(196,229,56,.25);z-index:2147483647;pointer-events:none;left:-50px;top:-50px;transition:left .6s ease,top .6s ease}";
  document.head.appendChild(s);
  for (const id of ['sub','stp','cur']) { const d = document.createElement('div'); d.id = id; if (id !== 'cur') d.style.opacity = 0; document.body.appendChild(d); }`;
const card = (inner) => `<html><body style="margin:0;background:#0B1426;color:#E8EEF7;font-family:Inter,Arial,sans-serif;height:100vh;display:flex;flex-direction:column;justify-content:center;padding:0 110px;box-sizing:border-box">${inner}</body></html>`;
const logTxt = fs.readFileSync('/tmp/st.log', 'utf8').split('\n').filter(l => /Uvicorn|view your|Local URL/.test(l)).join('\n');
const CARDS = {
  intro: card(`<div style="color:#C4E538;letter-spacing:.2em;font-weight:700">FOOTBALL SPARK ANALYTICS · DEMO</div>
  <h1 style="font-size:54px;margin:14px 0 6px">Big-data football analytics with Apache Spark</h1>
  <div style="font-size:22px;color:#9FB0C8">StatsBomb Open Data · 2015/16 · PL · La Liga · Serie A · Ligue 1 · 1,517 matches · 5,321,459 events · 3,038 JSON files (4.3 GB)</div>
  <div style="margin-top:34px;font-size:18px;color:#9FB0C8">Start the dashboard (Windows PowerShell, project folder):</div>
  <pre style="background:#050A16;border:1px solid #23314d;border-radius:10px;padding:16px 22px;font-size:19px;color:#C4E538">.\\.venv\\Scripts\\python.exe -m streamlit run dashboard/app.py</pre>
  <div style="font-size:18px;color:#9FB0C8">Real output of this recording's server:</div>
  <pre style="background:#050A16;border:1px solid #23314d;border-radius:10px;padding:16px 22px;font-size:16px">${logTxt}</pre>`),
  pipeline: card(`<div style="color:#C4E538;letter-spacing:.2em;font-weight:700">THE SPARK PIPELINE (src/)</div>
  <div style="display:flex;gap:18px;margin-top:30px">${[['Raw','3,038 JSON files','download_statsbomb.py'],['Bronze','Parquet, stored schemas','bronze.py'],['Silver','rules R1–R10','clean.py'],['Gold','Spark SQL, windows','analytics.py'],['MLlib','xG + KMeans','xg_model.py · player_roles.py'],['Dashboard','Streamlit, 7 pages','dashboard/app.py']].map(([a,b,c],i)=>`<div style="flex:1;background:${i==5?'#1F7A4A':'#13203A'};border:1px solid #23314d;border-radius:14px;padding:22px 14px;text-align:center"><div style="font-size:28px;font-weight:800;color:#C4E538">${a}</div><div style="font-size:18px;margin-top:10px">${b}</div><div style="font-size:14px;margin-top:10px;color:#9FB0C8;font-family:monospace">${c}</div></div>`).join('')}</div>
  <div style="font-size:20px;color:#9FB0C8;margin-top:34px">Spark in local[*] mode · Parquet partitioned by competition and season · broadcast joins · window functions · higher-order functions on the freeze-frame array</div>`),
  code: card(`<div style="color:#C4E538;letter-spacing:.2em;font-weight:700">REAL CODE · src/analytics.py, league_table (line 55)</div>
  <pre style="background:#050A16;border:1px solid #23314d;border-radius:10px;padding:16px 22px;font-size:15.5px;line-height:1.35;color:#E8EEF7;margin-top:16px">${CODE}</pre>
  <div style="display:flex;gap:16px;margin-top:6px">${[['Read JSON','3.16 s'],['Read Parquet','0.43 s'],['Sort-merge join','0.60 s'],['Broadcast join','0.44 s']].map(([a,b])=>`<div style="flex:1;background:#13203A;border:1px solid #23314d;border-radius:12px;padding:12px 16px"><div style="font-size:15px;color:#9FB0C8">${a}</div><div style="font-size:28px;font-weight:800;color:#C4E538">${b}</div></div>`).join('')}</div>
  <div style="font-size:14px;color:#9FB0C8;margin-top:8px">Measured with scripts/benchmarks.py on Premier League events (380 match files), best of 3 runs</div>`)
};
(async () => {
  const b = await chromium.launch();
  const ctx = await b.newContext({ viewport: { width: 1600, height: 900 }, recordVideo: { dir: '/tmp/v2/raw', size: { width: 1600, height: 900 } } });
  await ctx.addInitScript(`window.addEventListener('DOMContentLoaded', () => {${OVERLAY_BODY}});`);
  const p = await ctx.newPage(); p.setDefaultTimeout(8000);
  t0 = Date.now();
  const inject = () => p.evaluate(`(() => { if (!document.getElementById('sub')) { ${OVERLAY_BODY} } })()`);
  const sub = (txt, step) => p.evaluate(([t, st]) => { const c = document.getElementById('sub'); if (!c) return; c.textContent = t; c.style.opacity = t ? 1 : 0;
      const s = document.getElementById('stp'); if (st) { s.textContent = st; s.style.opacity = 1; } }, [txt, step || null]);
  const point = async (loc) => { const bb = await loc.boundingBox(); if (!bb) return;
    await p.evaluate(([x, y]) => { const c = document.getElementById('cur'); c.style.left = x + 'px'; c.style.top = y + 'px'; }, [bb.x + bb.width / 2, bb.y + bb.height / 2]); await p.waitForTimeout(700); };
  const click = async (loc) => { await point(loc); await loc.click(); };
  const scrollTo = (y, ms = 2000) => p.evaluate(async ([y, ms]) => { const el = document.querySelector('[data-testid="stMain"]'); if (!el) return;
      const s = el.scrollTop, n = Math.max(1, Math.round(ms / 30)); for (let i = 1; i <= n; i++) { el.scrollTop = s + (y - s) * (i / n); await new Promise(r => setTimeout(r, 30)); } }, [y, ms]);
  const nav = async (name) => { await click(p.locator('section[data-testid="stSidebar"] label').filter({ hasText: name }).first()); await p.waitForTimeout(3800); await scrollTo(0, 200); };
  const pick = async (label, opt) => { await click(p.locator('[data-testid="stSelectbox"]').filter({ hasText: label }).first()); await p.waitForTimeout(600);
    const o = typeof opt === 'number' ? p.locator('[role="option"]').nth(opt) : p.locator('[role="option"]').filter({ hasText: opt }).first(); await click(o); await p.waitForTimeout(2800); };
  const mainRadio = async (t) => { await click(p.locator('[data-testid="stMain"] [role="radiogroup"] label').filter({ hasText: t }).first()); await p.waitForTimeout(2800); };
  const safe = async (w, fn) => { try { await fn(); } catch (e) { console.log('WARN', w, e.message.split('\n')[0]); } };
  const SCENES = {
    intro: async () => { await p.setContent(CARDS.intro); await inject(); await p.waitForTimeout(800); return 'Intro'; },
    pipeline: async () => { await p.setContent(CARDS.pipeline); await inject(); await p.waitForTimeout(600); return 'Pipeline'; },
    code: async () => { await p.setContent(CARDS.code); await inject(); await p.waitForTimeout(600); return 'Spark code'; },
    overview: async () => { await p.goto(URL, { waitUntil: 'networkidle' }); await p.waitForTimeout(5000); return 'Overview'; },
    teams: async () => { await nav('Leagues & Teams'); return 'Leagues & Teams'; },
    players: async () => { await nav('Scouting Center'); return 'Scouting Center'; },
    match: async () => { await nav('Match Center'); return 'Match Center'; },
    model: async () => { await nav('xG Analytics'); return 'xG Analytics'; },
    quality: async () => { await nav('Data Quality'); return 'Data Quality'; },
    findings: async () => { await nav('Findings'); return 'Findings'; },
    end: async () => { await nav('Overview'); return 'Summary'; },
  };
  const ACTIONS = {
    removeL1: async () => { await click(p.getByRole('button', { name: 'Remove Ligue 1' })); await p.waitForTimeout(2500); },
    restoreL1: async () => { await click(p.locator('[data-testid="stMultiSelect"] input').first()); await p.waitForTimeout(600);
      await click(p.locator('[role="option"]').filter({ hasText: 'Ligue 1' }).first()); await p.keyboard.press('Escape'); await p.waitForTimeout(2500); },
    xgdiff: async () => { await scrollTo(700, 1500); await mainRadio('xG difference'); },
    scrollCorr: async () => { await scrollTo(1150, 2000); },
    scoutFilters: async () => { const s = p.getByRole('slider').first(); await point(s); await s.focus();
      for (let i = 0; i < 6; i++) { await p.keyboard.press('ArrowRight'); await p.waitForTimeout(200); } await p.waitForTimeout(2200); await pick('Position group', 'Forward'); },
    scrollRoles: async () => { await scrollTo(1300, 2000); },
    matchPick: async () => { await pick('Team', 'Leicester'); await pick('Match', 3); },
    scrollCalib: async () => { await scrollTo(1400, 2000); },
  };
  const DURING = { 'Match Center': 900, 'Data Quality': 650, 'Findings': 860, 'Overview': 0 };
  let step = '';
  for (let i = 0; i < seg.length; i++) {
    const s = seg[i];
    await sub('', null);
    const pre = s.action === 'restoreL1';
    if (s.action && pre) await safe(s.action, ACTIONS[s.action]);
    if (s.scene) { step = await SCENES[s.scene](); }
    if (s.action && !pre) await safe(s.action, ACTIONS[s.action]);
    const start = now(); await sub(s.ar, step);
    log.push({ i, start, dur: s.dur, en: s.en, ar: s.ar, step });
    const hold = s.dur * 1000 + 600;
    const d = s.scene && DURING[step];
    if (d) await Promise.all([p.waitForTimeout(hold), scrollTo(d, hold * 0.8)]); else await p.waitForTimeout(hold);
  }
  await sub('', null); await p.waitForTimeout(1200);
  const v = p.video(); await ctx.close(); await b.close();
  fs.renameSync(await v.path(), '/tmp/v2/raw.webm');
  fs.writeFileSync('/tmp/v2/timeline.json', JSON.stringify(log, null, 1));
  console.log('duration', now().toFixed(1));
})();
