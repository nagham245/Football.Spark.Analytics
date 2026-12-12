"""Builds notebooks/02_eda.ipynb (source of truth for the notebook's cells).
Run:  python scripts/build_eda_notebook.py   then execute the notebook in VS Code / Jupyter."""
from pathlib import Path

import nbformat as nbf

nb = nbf.v4.new_notebook()
md, code = nbf.v4.new_markdown_cell, nbf.v4.new_code_cell
C = []
C.append(md("""# Exploratory data analysis: StatsBomb 2015/16

This notebook explores the **silver** (cleaned events, shots, passes) and **gold** (aggregated) tables built by the
PySpark pipeline. Heavy work (grouping 1.3M+ events, binning shots and passes) is done in **Spark**; only small
aggregated results are converted to pandas for plotting. Figures are saved to `reports/figures/`.

Run the pipeline first (`bronze → clean → analytics → xg_model`, see README). Data: StatsBomb Open Data."""))
C.append(code("""import sys, os
from pathlib import Path
ROOT = Path.cwd().parent if Path.cwd().name == "notebooks" else Path.cwd()
sys.path.insert(0, str(ROOT / "src"))
import config
from utils import get_spark
import matplotlib
import matplotlib.pyplot as plt
from pyspark.sql import functions as F

FIG = config.REPORTS / "figures"
FIG.mkdir(parents=True, exist_ok=True)
plt.rcParams.update({"figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False})
spark = get_spark("eda")
silver = lambda t: spark.read.parquet(str(config.SILVER / t))
gold = lambda t: spark.read.parquet(str(config.GOLD / t))
events, shots, passes, matches = silver("events"), silver("shots"), silver("passes"), silver("matches")
print("Spark", spark.version, "| silver:", os.path.relpath(config.SILVER, ROOT))"""))
C.append(md("## 1. Data volume by league (Spark aggregation)"))
C.append(code("""volume = (events.groupBy("league").agg(F.countDistinct("match_id").alias("matches"), F.count("*").alias("events"))
          .join(shots.groupBy("league").agg(F.count("*").alias("shots"), F.sum(F.col("is_goal").cast("int")).alias("shot_goals")), "league")
          .join(passes.groupBy("league").agg(F.count("*").alias("passes")), "league")
          .withColumn("events_per_match", F.round(F.col("events") / F.col("matches"), 0)))
volume.toPandas()"""))
C.append(md("## 2. What happens in a match? Event types"))
C.append(code("""player_events = events.where(~F.col("is_system_event"))
n_player_events = player_events.count()
types = (player_events.groupBy("type").count()
         .withColumn("share_pct", F.round(100 * F.col("count") / F.lit(n_player_events), 2))
         .orderBy(F.desc("count")).limit(15).toPandas())
ax = types[::-1].plot.barh(x="type", y="share_pct", legend=False, figsize=(7, 5), color="#1d4e89")
ax.set_xlabel("% of player events"); ax.set_ylabel(""); ax.set_title("Most frequent event types")
plt.tight_layout(); plt.savefig(FIG / "event_types.png"); plt.show()
types.head(8)"""))
C.append(md("## 3. Shot distance and conversion\nNon-penalty shots are bucketed by distance in Spark."))
C.append(code("""np_shots = shots.where(F.col("shot_type") != "Penalty")
dist = (np_shots.withColumn("band", (F.floor(F.col("distance") / 3) * 3).cast("int"))
        .groupBy("band").agg(F.count("*").alias("shots"), F.avg(F.col("is_goal").cast("double")).alias("conversion"),
                             F.avg("statsbomb_xg").alias("avg_xg"))
        .where("shots >= 20").orderBy("band").toPandas())
fig, ax = plt.subplots(figsize=(8, 4))
ax.plot(dist.band + 1.5, dist.conversion * 100, "o-", label="observed conversion", color="#2a9d8f")
ax.plot(dist.band + 1.5, dist.avg_xg * 100, "s--", label="StatsBomb mean xG", color="#e76f51")
ax.set_xlabel("Distance to goal centre (yards)"); ax.set_ylabel("%"); ax.legend(); ax.set_title("Conversion falls steeply with distance")
plt.tight_layout(); plt.savefig(FIG / "shot_distance_conversion.png"); plt.show()
dist"""))
C.append(md("## 4. Where shots come from (2-D binning in Spark)"))
C.append(code("""import numpy as np
bins = (np_shots.where("x >= 60")
        .withColumn("bx", F.floor((F.col("x") - 60) / 4).cast("int")).withColumn("by", F.floor(F.col("y") / 4).cast("int"))
        .groupBy("bx", "by").agg(F.count("*").alias("shots"), F.sum(F.col("is_goal").cast("int")).alias("goals")).toPandas())
grid_s = np.zeros((20, 15)); grid_g = np.zeros((20, 15))
for r in bins.itertuples():
    grid_s[min(r.by, 19), min(r.bx, 14)] = r.shots; grid_g[min(r.by, 19), min(r.bx, 14)] = r.goals
fig, axes = plt.subplots(1, 2, figsize=(11, 4.5))
for ax, g, t in [(axes[0], grid_s, "Shots"), (axes[1], np.divide(grid_g, grid_s, out=np.zeros_like(grid_g), where=grid_s >= 10), "Conversion (cells with 10+ shots)")]:
    im = ax.imshow(g, extent=[60, 120, 80, 0], cmap="Blues", aspect="equal"); ax.set_title(t); fig.colorbar(im, ax=ax, shrink=0.8)
    ax.plot([102, 102, 120, 120, 102], [18, 62, 62, 18, 18], color="grey", lw=1); ax.plot([114, 114], [30, 50], color="grey", lw=1)
plt.tight_layout(); plt.savefig(FIG / "shot_heatmap.png"); plt.show()
print("share of non-penalty shots inside the box:", round(np_shots.where("x >= 102 and y between 18 and 62").count() / np_shots.count() * 100, 1), "%")"""))
C.append(md("## 5. Shot context: body part, pressure, defenders in the way"))
C.append(code("""ctx = []
for col in ["body_part", "under_pressure", "play_pattern"]:
    ctx.append(np_shots.groupBy(F.col(col).cast("string").alias("value")).agg(F.count("*").alias("shots"),
               F.round(100 * F.avg(F.col("is_goal").cast("double")), 1).alias("conversion_pct")).withColumn("feature", F.lit(col)))
ctx.append(np_shots.where("has_freeze_frame").withColumn("value", F.when(F.col("opponents_in_cone") >= 3, "3+").otherwise(F.col("opponents_in_cone").cast("string")))
           .groupBy("value").agg(F.count("*").alias("shots"), F.round(100 * F.avg(F.col("is_goal").cast("double")), 1).alias("conversion_pct")).withColumn("feature", F.lit("opponents_in_cone")))
from functools import reduce
ctx_pd = reduce(lambda a, b: a.unionByName(b), ctx).where("shots >= 30").orderBy("feature", "value").toPandas()
ctx_pd"""))
C.append(code("""cone = ctx_pd[ctx_pd.feature == "opponents_in_cone"]
ax = cone.plot.bar(x="value", y="conversion_pct", legend=False, color="#1d4e89", figsize=(6, 3.5))
ax.set_xlabel("Opponents between shooter and goal (freeze frame)"); ax.set_ylabel("Conversion %"); ax.set_title("Blocked lines of sight cut conversion")
plt.tight_layout(); plt.savefig(FIG / "opponents_in_cone.png"); plt.show()"""))
C.append(md("## 6. Passing by pitch zone"))
C.append(code("""pz = (passes.where("outcome_known")
      .withColumn("zone", F.when(F.col("x") < 40, "1 defensive third").when(F.col("x") < 80, "2 middle third").otherwise("3 final third"))
      .groupBy("league", "zone").agg(F.count("*").alias("passes"), F.round(100 * F.avg(F.col("completed").cast("double")), 1).alias("completion_pct"),
                                       F.round(F.avg("length"), 1).alias("avg_length"),
                                       F.round(100 * F.avg(F.col("under_pressure").cast("double")), 1).alias("under_pressure_pct"))
      .orderBy("league", "zone").toPandas())
pz"""))
C.append(md("## 7. Goal timing and home advantage (gold tables)"))
C.append(code("""gt = gold("goal_timing").orderBy("league", "interval_start").toPandas()
ha = gold("home_away").toPandas()
fig, axes = plt.subplots(1, 2, figsize=(11, 3.8))
for lg, g in gt.groupby("league"):
    axes[0].plot(g.interval, g.goals / g.goals.sum() * 100, "o-", label=lg)
axes[0].set_ylabel("% of goals"); axes[0].set_title("Goals by 15-minute interval"); axes[0].legend(fontsize=8); axes[0].tick_params(axis="x", rotation=30)
x = np.arange(len(ha)); w = 0.25
for i, (c, lab, col) in enumerate([("home_win_pct", "home win", "#1d4e89"), ("draw_pct", "draw", "#adb5bd"), ("away_win_pct", "away win", "#e76f51")]):
    axes[1].bar(x + (i - 1) * w, ha[c], w, label=lab, color=col)
axes[1].set_xticks(x, ha.league); axes[1].set_ylabel("% of matches"); axes[1].legend(); axes[1].set_title("Home advantage")
plt.tight_layout(); plt.savefig(FIG / "goal_timing_home_advantage.png"); plt.show()
ha[["league", "home_goals_per_match", "away_goals_per_match", "home_xg_per_match", "away_xg_per_match", "home_win_pct", "away_win_pct"]]"""))
C.append(md("## 8. What separates good teams? Correlations computed in Spark"))
C.append(code("""ts = gold("team_season")
corr = {m: round(ts.stat.corr("points", m), 3) for m in ["xg_diff", "xg", "xg_against", "avg_possession_pct", "pass_completion_pct", "shots", "goals_minus_xg"]}
print("Pearson correlation with points (all selected teams):", corr)
tsp = ts.toPandas()
fig, axes = plt.subplots(1, 2, figsize=(11, 4.2))
axes[0].scatter(tsp.xg_diff, tsp.points, color="#1d4e89")
for r in tsp.itertuples():
    if r.position <= 3 or r.position >= len(tsp[tsp.league == r.league]) - 2:
        axes[0].annotate(r.team, (r.xg_diff, r.points), fontsize=7)
axes[0].set_xlabel("xG difference (for − against)"); axes[0].set_ylabel("Points"); axes[0].set_title(f"xG difference vs points (r = {corr['xg_diff']})")
axes[1].scatter(tsp.avg_possession_pct, tsp.points, color="#e76f51")
axes[1].set_xlabel("Average possession %"); axes[1].set_title(f"Possession vs points (r = {corr['avg_possession_pct']})")
plt.tight_layout(); plt.savefig(FIG / "team_points_correlations.png"); plt.show()
tsp.sort_values("goals_minus_xg", ascending=False)[["league", "team", "position", "points", "goals_for", "xg", "goals_minus_xg", "xg_diff"]].head(6)"""))
C.append(md("## 9. Players: finishing above or below expectation"))
C.append(code("""ps = gold("player_season").where("minutes >= 900")
over = ps.orderBy(F.desc("npg_minus_npxg")).select("league", "player", "team", "minutes", "non_penalty_goals", F.round("npxg", 1).alias("npxg"), F.round("npg_minus_npxg", 1).alias("npg_minus_npxg")).limit(8).toPandas()
under = ps.orderBy("npg_minus_npxg").select("league", "player", "team", "minutes", "non_penalty_goals", F.round("npxg", 1).alias("npxg"), F.round("npg_minus_npxg", 1).alias("npg_minus_npxg")).limit(5).toPandas()
display(over); display(under)"""))
C.append(md("## 9b. Where does our xG model go wrong?\nTest-set predictions of the best model (held-out matches), joined in Spark with the shot features."))
C.append(code("""import glob
tags = sorted(Path(p).name.replace("xg_test_predictions_", "") for p in glob.glob(str(config.GOLD / "xg_test_predictions_*")))
tag = max(tags, key=len)  # the run with the most leagues
pred = gold(f"xg_test_predictions_{tag}").select("event_id", "label", "xg_pred", "statsbomb_xg")
err = (pred.join(np_shots.select("event_id", "distance", "body_part", "shot_type", "play_pattern", "one_on_one", "opponents_in_cone"), "event_id")
       .withColumn("abs_err", F.abs(F.col("label") - F.col("xg_pred"))))
by_type = (err.groupBy("shot_type", "body_part").agg(F.count("*").alias("shots"), F.round(F.avg("label"), 3).alias("goal_rate"),
           F.round(F.avg("xg_pred"), 3).alias("our_xg"), F.round(F.avg("statsbomb_xg"), 3).alias("statsbomb_xg"),
           F.round(F.avg("abs_err"), 3).alias("mean_abs_err")).where("shots >= 50").orderBy(F.desc("shots")).toPandas())
print("model run:", tag); display(by_type)
surprise = err.where("label = 1").orderBy("xg_pred").select("distance", "body_part", "shot_type", "play_pattern", "opponents_in_cone",
           F.round("xg_pred", 3).alias("our_xg"), F.round("statsbomb_xg", 3).alias("statsbomb_xg")).limit(8).toPandas()
display(surprise)"""))
C.append(md("## 10. Summary of patterns\nPrinted from the numbers above, so it stays correct when more leagues are added."))
C.append(code("""tot = volume.agg(F.sum("matches"), F.sum("events"), F.sum("shots")).first()
inside = np_shots.where("x >= 102 and y between 18 and 62").count() / np_shots.count() * 100
print(f"- {tot[0]} matches, {tot[1]:,} events and {tot[2]:,} shots analysed with Spark.")
d100 = dist[dist.shots >= 100]
print(f"- Non-penalty conversion falls from {d100.conversion.iloc[0]*100:.0f}% at {d100.band.iloc[0]}-{d100.band.iloc[0]+3} yd to {d100.conversion.iloc[-1]*100:.1f}% at {d100.band.iloc[-1]}-{d100.band.iloc[-1]+3} yd (bands with 100+ shots); {inside:.0f}% of shots come from inside the box.")
c0 = cone[cone.value == "0"].conversion_pct.iloc[0]; c3 = cone[cone.value == "3+"].conversion_pct.iloc[0]
print(f"- With no opponent in the shooting cone conversion is {c0}%, with 3+ opponents it is {c3}%.")
for r in ha.itertuples():
    print(f"- {r.league}: home sides win {r.home_win_pct:.1f}% vs away {r.away_win_pct:.1f}%, scoring {r.home_goals_per_match:.2f} vs {r.away_goals_per_match:.2f} goals per match.")
print(f"- Points correlate more with xG difference (r = {corr['xg_diff']}) than with possession (r = {corr['avg_possession_pct']}).")"""))
C.append(code("spark.stop()"))
nb["cells"] = C
nb["metadata"]["kernelspec"] = {"name": "python3", "display_name": "Python 3", "language": "python"}
out = Path(__file__).resolve().parents[1] / "notebooks" / "02_eda.ipynb"
nbf.write(nb, out)
print("wrote", out)
