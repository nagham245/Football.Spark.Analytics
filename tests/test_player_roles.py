"""Tests for src/player_roles.py (KMeans player roles)."""
import player_roles


def _players(spark):
    rows = []
    # two clearly different synthetic groups: "shooters" and "defenders"
    for i in range(12):
        shooter = i < 6
        rows.append((f"p{i}", "Forward" if shooter else "Center Back", 1500.0 + i, 4.0 if shooter else 0.3,
                     0.5 if shooter else 0.02, 1.5 if shooter else 0.2, 2.0, 10.0 if shooter else 15.0,
                     0.5 if shooter else 3.0, 4.0, 2.0 if shooter else 0.1, 3 if shooter else 80, 40,
                     70.0 if shooter else 88.0))
    rows.append(("gk", "Goalkeeper", 3000.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 10, 0, 60.0))
    rows.append(("short", "Forward", 200.0, 4.0, 0.5, 1.0, 2.0, 10.0, 0.5, 4.0, 2.0, 1, 5, 70.0))
    return spark.createDataFrame(rows, "player string, position string, minutes double, shots_p90 double, "
                                       "npxg_p90 double, key_passes_p90 double, progressive_passes_p90 double, "
                                       "pressures_p90 double, interceptions_p90 double, ball_recoveries_p90 double, "
                                       "dribbles_p90 double, clearances long, carries long, pass_completion_pct double")


def test_prepare_drops_goalkeepers_and_low_minutes(spark):
    df = player_roles.prepare(_players(spark), 900)
    names = {r.player for r in df.collect()}
    assert "gk" not in names and "short" not in names and len(names) == 12
    assert set(player_roles.FEATURES) <= set(df.columns)


def test_kmeans_separates_groups_and_labels_from_centroids(spark):
    df = player_roles.prepare(_players(spark), 900)
    k, model, scores = player_roles.fit(df, ks=[2, 3])
    assert k == 2 and scores[2] > 0.5
    pred = {r.player: r.cluster for r in model.transform(df).select("player", "cluster").collect()}
    assert len({pred[f"p{i}"] for i in range(6)}) == 1 and pred["p0"] != pred["p11"]
    labels = {c["cluster"]: c for c in player_roles.describe(model)}
    shooter_high = {"shots_p90", "npxg_p90", "key_passes_p90", "dribbles_p90"}
    defender_high = {"pressures_p90", "interceptions_p90", "clearances_p90", "pass_completion_pct"}
    assert set(labels[pred["p0"]]["highest"]) <= shooter_high
    assert set(labels[pred["p11"]]["highest"]) <= defender_high
