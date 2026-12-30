#!/usr/bin/env python3
"""
Build Dual-Track Hawkeye Ball-Tracking Execution Ratings:
  - Bowlers: Location+ (pitch-location expected run & wicket value) & Beat+ (residual deception / Stuff+)
  - Batters: Control+ (false shots avoided vs pitch physics) & Shot-Making+ (runs above pitch physics)

Methodology (strictly player-blind & zero-leakage):
  1. Reads `cricinfo_unified.deliveries` + `players` from `unified_cricinfo.duckdb` (READ_ONLY)
     filtered to `match_date <= --max-date` (default 2026-12-31 frozen holdout) and valid
     `pitch_line` & `pitch_length` across T20/IT20, ODI, and Test matches.
  2. Computes strictly pre-delivery state (`wickets_in_hand = 10 - clip(wickets_fallen - is_wicket, 0, 9)`).
     Zero post-contact columns (`wagon_x/y/zone`, `shot_type`, `wides/extras`) or player IDs enter Track A.
  3. Fits 5-fold match-grouped OOF LightGBM Track A models for BOTH Context-Only baseline and
     Full Delivery Physics (+ `pitch_line`, `pitch_length`, `pitch_cell`):
       - `xFalseShot`  = P(shot_control == 2 | delivery_physics, context)  [legal non-wide balls]
       - `xRuns_phys`  = E[runs_total | delivery_physics, context]         [all balls]
       - `xRuns_bat`   = E[runs_batter | delivery_physics, context]        [legal non-wide balls]
       - `xWkt_phys`   = P(is_bowler_wicket | delivery_physics, context)   [all balls]
  4. Decomposes per-delivery skills with leave-one-player-out match-environment centering:
       - Bowler Location+: `(xRuns_ctx - xRuns_phys) + 0.20 * lam_fmt * (xWkt_phys - xWkt_ctx)` (LOO pn=60)
       - Bowler Beat+:     `is_false_shot - xFS_phys` (LOO pn=150)
       - Batter Control+:  `xFS_phys - is_false_shot` (LOO pn=300)
       - Batter Shot-Making+: `runs_batter - xRuns_bat_phys` (LOO pn=60)
  5. Applies exponential time decay (3y T20 / 4y ODI / 5y Test; active players decay to format max date,
     retired players decay to their last match date) + Empirical Bayes shrinkage toward 0 (centered
     within format x gender x pace/spin for bowlers, format x gender for batters), standardized onto
     a 100-centered `+` index scale (`100 = average`, `+10 = +1 SD`).
  6. Exports SNAPPY-compressed `hawkeye-skill.parquet` with zero NaNs.

Usage:
    python scripts/build_hawkeye_skill.py \
        --unified-db espn_playbyplay/unified_cricinfo.duckdb \
        --out-skill blog/hawkeye-skill.parquet \
        --verify
"""

from __future__ import annotations

import argparse
import re
import time
import warnings
from pathlib import Path

import duckdb
import lightgbm as lgb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from scipy.stats import pearsonr
from sklearn.metrics import log_loss, mean_squared_error, roc_auc_score
from sklearn.model_selection import GroupKFold

warnings.filterwarnings("ignore")

LAMBDA_FMT = {"T20": 10.5, "ODI": 18.0, "Test": 33.0}
DECAY_DAYS_FMT = {"T20": 1095.0, "ODI": 1460.0, "Test": 1825.0}
QUAL_BALLS_FMT = {"T20": 200, "ODI": 250, "Test": 300}
ACTIVE_CUTOFF = "2024-01-01"

# Empirically calibrated Empirical Bayes prior strengths (effective balls)
K_LOCATION = {"T20": 250.0, "ODI": 200.0, "Test": 150.0}
K_BEAT = {"T20": 650.0, "ODI": 450.0, "Test": 800.0}
K_CONTROL = {"T20": 200.0, "ODI": 350.0, "Test": 350.0}
K_SHOT = {"T20": 180.0, "ODI": 180.0, "Test": 220.0}

# Leave-one-player-out match-environment shrinkage priors (balls from other players in match)
LOO_PN_LOC = 60.0
LOO_PN_BEAT = 150.0
LOO_PN_CTRL = 300.0
LOO_PN_SHOT = 60.0

WKT_BLEND_LOC = 0.20

CTX_COLS = [
    "fmt", "is_female", "is_club_t20", "is_spin_cat", "bowl_arm_cat", "bat_hand_cat",
    "same_hand", "innings_num", "over_num", "ball_age_test", "ball_clipped",
    "phase", "wickets_in_hand", "free_hit_i",
]
PHYS_COLS = CTX_COLS + ["pitch_line", "pitch_length", "pitch_cell"]


def classify_spin(style: str | None) -> int:
    if not isinstance(style, str) or not style.strip():
        return -1
    return 1 if re.search(r"spin|break|orthodox|chinaman|slow|googly", style, re.I) else 0


def classify_arm(style: str | None) -> int:
    if not isinstance(style, str) or not style.strip():
        return 0
    if re.search(r"left", style, re.I):
        return 2
    if re.search(r"right", style, re.I):
        return 1
    return 0


def load_hawkeye_deliveries(unified_db: Path, max_date: str = "2026-12-31") -> pd.DataFrame:
    """Load Hawkeye deliveries with pitch_line & pitch_length (READ_ONLY, <= max_date)."""
    if not unified_db.exists():
        raise FileNotFoundError(f"unified_cricinfo.duckdb not found: {unified_db}")
    con = duckdb.connect(str(unified_db), read_only=True)
    try:
        df = con.execute(
            """
            SELECT
                d.delivery_id,
                CAST(d.match_id AS VARCHAR) AS match_id,
                d.match_type,
                d.match_date,
                d.gender,
                d.innings,
                d.over,
                d.ball,
                CAST(d.batter_id AS VARCHAR) AS batter_id,
                CAST(d.bowler_id AS VARCHAR) AS bowler_id,
                COALESCE(d.runs_batter, 0) AS runs_batter,
                COALESCE(d.runs_total, 0) AS runs_total,
                COALESCE(d.wides, 0) AS wides,
                COALESCE(d.noballs, 0) AS noballs,
                COALESCE(d.is_wicket, FALSE) AS is_wicket,
                COALESCE(d.wicket_kind, '') AS wicket_kind,
                COALESCE(d.wickets_fallen, 0) AS wickets_fallen,
                COALESCE(d.is_free_hit, FALSE) AS is_free_hit,
                d.pitch_line,
                d.pitch_length,
                d.shot_control,
                COALESCE(pb.player_name, pb.full_name, CAST(d.bowler_id AS VARCHAR)) AS bowler_name,
                COALESCE(pb.full_name, pb.player_name, CAST(d.bowler_id AS VARCHAR)) AS bowler_full_name,
                COALESCE(pb.country, '') AS bowler_country,
                pb.bowling_style,
                COALESCE(pt.player_name, pt.full_name, CAST(d.batter_id AS VARCHAR)) AS batter_name,
                COALESCE(pt.full_name, pt.player_name, CAST(d.batter_id AS VARCHAR)) AS batter_full_name,
                COALESCE(pt.country, '') AS batter_country,
                pt.batting_style
            FROM cricinfo_unified.deliveries d
            LEFT JOIN cricinfo_unified.players pb ON d.bowler_id = pb.player_id
            LEFT JOIN cricinfo_unified.players pt ON d.batter_id = pt.player_id
            WHERE d.match_date <= CAST(? AS DATE)
              AND d.pitch_line IS NOT NULL
              AND d.pitch_length IS NOT NULL
              AND d.match_type IN ('T20', 'IT20', 'ODI', 'Test')
            """,
            [max_date],
        ).df()
    finally:
        con.close()
    return df


def engineer_precontact_features(df: pd.DataFrame) -> pd.DataFrame:
    """Build strictly player-blind, zero-leakage pre-contact features and targets."""
    d = df.copy()
    d["fmt_str"] = d["match_type"].replace({"IT20": "T20"}).astype(str)
    d["is_club_t20"] = (d["match_type"] == "T20").astype(np.int8)
    d["match_dt"] = pd.to_datetime(d["match_date"])
    d["match_date_str"] = d["match_dt"].dt.strftime("%Y-%m-%d")

    d["is_spin_int"] = d["bowling_style"].map(classify_spin).astype(np.int8)
    b_arm = d["bowling_style"].map(classify_arm).astype(np.int8)
    t_arm = d["batting_style"].map(classify_arm).astype(np.int8)
    d["same_hand"] = ((b_arm > 0) & (b_arm == t_arm)).astype(np.int8)

    # Strictly pre-delivery wickets in hand (deliveries.wickets_fallen is post-delivery!)
    pre_wf = (d["wickets_fallen"].astype(int) - d["is_wicket"].astype(int)).clip(lower=0, upper=9)
    d["wickets_in_hand"] = (10 - pre_wf).astype(np.int8)

    ov = d["over"].astype(float)
    d["over_num"] = ov.astype(np.float32)
    d["ball_clipped"] = d["ball"].clip(1, 6).astype(np.int8)
    d["innings_num"] = d["innings"].clip(1, 4).astype(np.int8)
    d["is_female"] = (d["gender"] == "female").astype(np.int8)
    d["free_hit_i"] = d["is_free_hit"].astype(np.int8)

    phase = np.zeros(len(d), dtype=np.int8)
    m_t20, m_odi, m_test = d["fmt_str"] == "T20", d["fmt_str"] == "ODI", d["fmt_str"] == "Test"
    phase[m_t20 & (ov < 6)] = 1
    phase[m_t20 & (ov >= 6) & (ov < 15)] = 2
    phase[m_t20 & (ov >= 15)] = 3
    phase[m_odi & (ov < 10)] = 4
    phase[m_odi & (ov >= 10) & (ov < 40)] = 5
    phase[m_odi & (ov >= 40)] = 6
    test_mod = ov % 80
    phase[m_test & (test_mod < 20)] = 7
    phase[m_test & (test_mod >= 20) & (test_mod < 60)] = 8
    phase[m_test & (test_mod >= 60)] = 9

    d["phase"] = pd.Categorical(phase)
    d["ball_age_test"] = np.where(m_test, test_mod, ov).astype(np.float32)

    # Targets
    d["is_wide"] = d["wides"] > 0
    d["is_bowler_wkt"] = (
        d["is_wicket"] & (~d["wicket_kind"].isin(["run out", "retired out", "obstructing the field"]))
    ).astype(np.int8)
    sc_num = pd.to_numeric(d["shot_control"], errors="coerce").to_numpy(dtype=np.float64)
    d["is_false_shot"] = np.where(sc_num == 2.0, 1.0, np.where(sc_num == 1.0, 0.0, np.nan))
    d["runs_total_c"] = d["runs_total"].clip(0, 7).astype(np.float32)
    d["runs_batter_c"] = d["runs_batter"].clip(0, 6).astype(np.float32)

    # Categoricals
    d["fmt"] = d["fmt_str"].astype("category")
    d["is_spin_cat"] = d["is_spin_int"].astype("category")
    d["bowl_arm_cat"] = b_arm.astype("category")
    d["bat_hand_cat"] = t_arm.astype("category")
    d["pitch_line"] = d["pitch_line"].astype("category")
    d["pitch_length"] = d["pitch_length"].astype("category")
    d["pitch_cell"] = (d["pitch_line"].astype(str) + "|" + d["pitch_length"].astype(str)).astype("category")
    return d


def fit_oof_lgb(sub_df: pd.DataFrame, target_col: str, task: str, cols: list[str], n_splits: int = 5) -> np.ndarray:
    """5-fold match-grouped out-of-fold LightGBM predictions."""
    y = sub_df[target_col].to_numpy(dtype=np.float64)
    groups = sub_df["match_id"].to_numpy()
    gkf = GroupKFold(n_splits=n_splits)
    oof = np.zeros(len(sub_df), dtype=np.float64)
    X = sub_df[cols]
    params = dict(
        n_estimators=400,
        learning_rate=0.04,
        num_leaves=31,
        min_child_samples=100,
        subsample=0.8,
        colsample_bytree=0.8,
        reg_lambda=5.0,
        random_state=42,
        n_jobs=-1,
        verbose=-1,
    )
    for tr, te in gkf.split(X, y, groups):
        if task == "binary":
            model = lgb.LGBMClassifier(**params)
            model.fit(X.iloc[tr], y[tr])
            oof[te] = model.predict_proba(X.iloc[te])[:, 1]
        else:
            model = lgb.LGBMRegressor(**params)
            model.fit(X.iloc[tr], y[tr])
            oof[te] = model.predict(X.iloc[te])
    return oof


def fit_track_a_oof(df: pd.DataFrame, verbose: bool = True) -> tuple[pd.DataFrame, dict]:
    """Fit Track A player-blind Context-Only and Full Delivery Physics OOF models."""
    d = df.copy()
    metrics = {}

    # 1. All-ball runs & bowler-wicket models
    d["xRuns_ctx"] = fit_oof_lgb(d, "runs_total_c", "reg", CTX_COLS)
    d["xRuns_phys"] = fit_oof_lgb(d, "runs_total_c", "reg", PHYS_COLS)
    d["xWkt_ctx"] = fit_oof_lgb(d, "is_bowler_wkt", "binary", CTX_COLS)
    d["xWkt_phys"] = fit_oof_lgb(d, "is_bowler_wkt", "binary", PHYS_COLS)

    # 2. Legal-ball false-shot & batter-runs models
    m_fs = (~d["is_wide"]) & (d["is_false_shot"].notna())
    d["xFS_ctx"] = np.nan
    d["xFS_phys"] = np.nan
    d.loc[m_fs, "xFS_ctx"] = fit_oof_lgb(d.loc[m_fs], "is_false_shot", "binary", CTX_COLS)
    d.loc[m_fs, "xFS_phys"] = fit_oof_lgb(d.loc[m_fs], "is_false_shot", "binary", PHYS_COLS)

    m_leg = ~d["is_wide"]
    d["xRuns_bat_ctx"] = np.nan
    d["xRuns_bat_phys"] = np.nan
    d.loc[m_leg, "xRuns_bat_ctx"] = fit_oof_lgb(d.loc[m_leg], "runs_batter_c", "reg", CTX_COLS)
    d.loc[m_leg, "xRuns_bat_phys"] = fit_oof_lgb(d.loc[m_leg], "runs_batter_c", "reg", PHYS_COLS)

    # OOS summary metrics
    y_fs = d.loc[m_fs, "is_false_shot"].to_numpy()
    fs_ll0 = log_loss(y_fs, np.clip(d.loc[m_fs, "xFS_ctx"], 1e-6, 1 - 1e-6))
    fs_ll1 = log_loss(y_fs, np.clip(d.loc[m_fs, "xFS_phys"], 1e-6, 1 - 1e-6))
    fs_a0 = roc_auc_score(y_fs, d.loc[m_fs, "xFS_ctx"])
    fs_a1 = roc_auc_score(y_fs, d.loc[m_fs, "xFS_phys"])
    metrics["xFalseShot"] = dict(n=int(m_fs.sum()), ctx_ll=fs_ll0, phys_ll=fs_ll1, ctx_auc=fs_a0, phys_auc=fs_a1)

    y_rt = d["runs_total_c"].to_numpy()
    rt_r0 = float(np.sqrt(mean_squared_error(y_rt, d["xRuns_ctx"])))
    rt_r1 = float(np.sqrt(mean_squared_error(y_rt, d["xRuns_phys"])))
    metrics["xRuns_total"] = dict(n=len(d), ctx_rmse=rt_r0, phys_rmse=rt_r1)

    y_rb = d.loc[m_leg, "runs_batter_c"].to_numpy()
    rb_r0 = float(np.sqrt(mean_squared_error(y_rb, d.loc[m_leg, "xRuns_bat_ctx"])))
    rb_r1 = float(np.sqrt(mean_squared_error(y_rb, d.loc[m_leg, "xRuns_bat_phys"])))
    metrics["xRuns_bat"] = dict(n=int(m_leg.sum()), ctx_rmse=rb_r0, phys_rmse=rb_r1)

    y_wk = d["is_bowler_wkt"].to_numpy()
    wk_ll0 = log_loss(y_wk, np.clip(d["xWkt_ctx"], 1e-6, 1 - 1e-6))
    wk_ll1 = log_loss(y_wk, np.clip(d["xWkt_phys"], 1e-6, 1 - 1e-6))
    wk_a0 = roc_auc_score(y_wk, d["xWkt_ctx"])
    wk_a1 = roc_auc_score(y_wk, d["xWkt_phys"])
    metrics["xWkt_bowler"] = dict(n=len(d), ctx_ll=wk_ll0, phys_ll=wk_ll1, ctx_auc=wk_a0, phys_auc=wk_a1)

    if verbose:
        print("=== Track A 5-Fold Match-Grouped OOS Gains (Physics vs Context-Only) ===")
        print(f"  xFalseShot  (n={metrics['xFalseShot']['n']:,}): LL {fs_ll0:.5f} -> {fs_ll1:.5f} ({fs_ll1-fs_ll0:+.5f}) | AUC {fs_a0:.4f} -> {fs_a1:.4f} ({fs_a1-fs_a0:+.4f})")
        print(f"  xRuns_total (n={metrics['xRuns_total']['n']:,}): RMSE {rt_r0:.5f} -> {rt_r1:.5f} ({rt_r1-rt_r0:+.5f})")
        print(f"  xRuns_bat   (n={metrics['xRuns_bat']['n']:,}): RMSE {rb_r0:.5f} -> {rb_r1:.5f} ({rb_r1-rb_r0:+.5f})")
        print(f"  xWkt_bowler (n={metrics['xWkt_bowler']['n']:,}): LL {wk_ll0:.5f} -> {wk_ll1:.5f} ({wk_ll1-wk_ll0:+.5f}) | AUC {wk_a0:.4f} -> {wk_a1:.4f} ({wk_a1-wk_a0:+.4f})")

    return d, metrics


def add_loo_match_centered(data: pd.DataFrame, val_col: str, player_col: str, prior_n: float) -> pd.Series:
    """Subtract shrunk leave-one-player-out match-level residual to remove venue/surface/operator bias."""
    valid = data[val_col].notna()
    out = pd.Series(np.nan, index=data.index, dtype=np.float64)
    sub = data.loc[valid, ["match_id", player_col, val_col]]
    g_sum = sub.groupby("match_id")[val_col].transform("sum")
    g_cnt = sub.groupby("match_id")[val_col].transform("count")
    p_sum = sub.groupby(["match_id", player_col])[val_col].transform("sum")
    p_cnt = sub.groupby(["match_id", player_col])[val_col].transform("count")
    env = (g_sum - p_sum) / ((g_cnt - p_cnt) + prior_n)
    out.loc[valid] = sub[val_col] - env
    return out


def compute_delivery_signals(df: pd.DataFrame) -> pd.DataFrame:
    """Compute per-delivery Location, Beat, Control, and Shot-Making signals."""
    d = df.copy()
    lam = d["fmt_str"].map(LAMBDA_FMT).to_numpy(dtype=np.float64)
    d["loc_runs_raw"] = d["xRuns_ctx"] - d["xRuns_phys"]
    d["loc_wkt_runs_raw"] = lam * (d["xWkt_phys"] - d["xWkt_ctx"])
    d["loc_raw"] = d["loc_runs_raw"] + WKT_BLEND_LOC * d["loc_wkt_runs_raw"]
    d["beat_raw"] = d["is_false_shot"] - d["xFS_phys"]
    d["ctrl_raw"] = d["xFS_phys"] - d["is_false_shot"]
    d["shot_raw"] = d["runs_batter_c"] - d["xRuns_bat_phys"]

    d["loc_sig"] = add_loo_match_centered(d, "loc_raw", "bowler_id", LOO_PN_LOC)
    d["beat_sig"] = add_loo_match_centered(d, "beat_raw", "bowler_id", LOO_PN_BEAT)
    d["ctrl_sig"] = add_loo_match_centered(d, "ctrl_raw", "batter_id", LOO_PN_CTRL)
    d["shot_sig"] = add_loo_match_centered(d, "shot_raw", "batter_id", LOO_PN_SHOT)
    return d


def run_split_half_validation(df: pd.DataFrame, min_half: int = 200) -> list[dict]:
    """Odd-vs-even chronological match split-half repeatability check."""
    matches = (
        df[["match_id", "fmt_str", "gender", "match_date"]]
        .drop_duplicates()
        .sort_values(["fmt_str", "gender", "match_date", "match_id"])
        .reset_index(drop=True)
    )
    matches["half"] = matches.groupby(["fmt_str", "gender"]).cumcount() % 2
    dm = df.merge(matches[["match_id", "half"]], on="match_id", how="left")

    specs = [
        ("Bowler Location+", "bowler_id", "loc_sig"),
        ("Bowler Beat+", "bowler_id", "beat_sig"),
        ("Batter Control+", "batter_id", "ctrl_sig"),
        ("Batter Shot-Making+", "batter_id", "shot_sig"),
    ]
    rows = []
    print(f"\n=== Odd-vs-Even Match Split-Half Repeatability (min {min_half} balls/half) ===")
    for label, id_col, val_col in specs:
        sub = dm[dm[val_col].notna()]
        parts = []
        for scope, mask in [
            ("ALL", pd.Series(True, index=sub.index)),
            ("T20M", (sub["fmt_str"] == "T20") & (sub["gender"] == "male")),
            ("ODIM", (sub["fmt_str"] == "ODI") & (sub["gender"] == "male")),
            ("TestM", (sub["fmt_str"] == "Test") & (sub["gender"] == "male")),
        ]:
            s = sub[mask]
            g = s.groupby(["fmt_str", "gender", id_col, "half"]).agg(
                n=(val_col, "size"), mu=(val_col, "mean")
            ).reset_index()
            piv = g.pivot(index=["fmt_str", "gender", id_col], columns="half", values=["n", "mu"])
            piv.columns = ["n0", "n1", "mu0", "mu1"]
            qual = piv.dropna()
            qual = qual[(qual["n0"] >= min_half) & (qual["n1"] >= min_half)]
            if len(qual) < 5:
                continue
            r, pval = pearsonr(qual["mu0"], qual["mu1"])
            sb = (2.0 * r) / (1.0 + r) if r > -1 else np.nan
            rows.append(dict(metric=label, scope=scope, n_players=len(qual), r=float(r), sb=float(sb), p=float(pval)))
            parts.append(f"{scope}: r={r:.3f}, SB={sb:.3f} (N={len(qual)})")
        print(f"  {label:20s} | " + " | ".join(parts))
    return rows


def _standardize_plus(shrunk: pd.Series, qual_mask: pd.Series) -> pd.Series:
    """Convert zero-centered shrunk values to 100-mean, 10-SD '+' index."""
    ref = shrunk[qual_mask] if qual_mask.sum() >= 10 else shrunk
    sd = float(ref.std(ddof=0))
    if not np.isfinite(sd) or sd < 1e-8:
        return pd.Series(100.0, index=shrunk.index, dtype=np.float64)
    return 100.0 + 10.0 * (shrunk / sd)


def aggregate_role_ratings(
    df: pd.DataFrame,
    role: str,
    min_balls: int = 60,
) -> pd.DataFrame:
    """Aggregate time-decayed and career Dual-Track ratings for bowlers or batters."""
    is_bowler = role == "bowler"
    id_col = "bowler_id" if is_bowler else "batter_id"
    name_col = "bowler_name" if is_bowler else "batter_name"
    full_col = "bowler_full_name" if is_bowler else "batter_full_name"
    ctry_col = "bowler_country" if is_bowler else "batter_country"

    t1_col = "loc_sig" if is_bowler else "ctrl_sig"
    t2_col = "beat_sig" if is_bowler else "shot_sig"
    t1_name = "Location+" if is_bowler else "Control+"
    t2_name = "Beat+" if is_bowler else "Shot-Making+"
    k1_map = K_LOCATION if is_bowler else K_CONTROL
    k2_map = K_BEAT if is_bowler else K_SHOT
    t1_scale = 100.0  # per 100 balls for Location+ (runs/100b) and Control+ (% pts)
    t2_scale = 100.0  # per 100 balls for Beat+ (% pts) and Shot-Making+ (runs/100b)

    boards = []
    for (fmt, gnd), grp in df.groupby(["fmt_str", "gender"]):
        g = grp.copy()
        if not is_bowler:
            # Batters are evaluated on legal deliveries faced (exclude wides)
            g = g[~g["is_wide"]].copy()
        if g.empty:
            continue

        # Time-decay weights: active players decay to format's latest date; retired decay to own last date
        fmt_max_dt = g["match_dt"].max()
        p_last = g.groupby(id_col)["match_dt"].transform("max")
        ref_dt = pd.Series(np.where(p_last >= pd.Timestamp(ACTIVE_CUTOFF), fmt_max_dt, p_last), index=g.index)
        age_days = (ref_dt - g["match_dt"]).dt.days.fillna(0.0).clip(lower=0.0)
        hl_days = DECAY_DAYS_FMT.get(fmt, 1095.0)
        g["w"] = np.exp(-np.log(2.0) * age_days / hl_days)

        # Mask indicators for valid track 1 & track 2 observations
        m1 = g[t1_col].notna()
        m2 = g[t2_col].notna()
        m_fs = g["is_false_shot"].notna() & g["xFS_phys"].notna()

        g["w_t1"] = np.where(m1, g["w"], 0.0)
        g["wv_t1"] = np.where(m1, g["w"] * g[t1_col].fillna(0.0), 0.0)
        g["n_t1"] = m1.astype(np.int32)
        g["v_t1"] = np.where(m1, g[t1_col].fillna(0.0), 0.0)

        g["w_t2"] = np.where(m2, g["w"], 0.0)
        g["wv_t2"] = np.where(m2, g["w"] * g[t2_col].fillna(0.0), 0.0)
        g["n_t2"] = m2.astype(np.int32)
        g["v_t2"] = np.where(m2, g[t2_col].fillna(0.0), 0.0)

        g["n_fs"] = m_fs.astype(np.int32)
        g["raw_fs_sum"] = np.where(m_fs, g["is_false_shot"].fillna(0.0), 0.0)
        g["exp_fs_sum"] = np.where(m_fs, g["xFS_phys"].fillna(0.0), 0.0)

        r_col = "runs_total_c" if is_bowler else "runs_batter_c"
        xr_col = "xRuns_phys" if is_bowler else "xRuns_bat_phys"
        g["raw_r_sum"] = g[r_col].fillna(0.0)
        g["exp_r_sum"] = g[xr_col].fillna(0.0)
        g["is_legal_i"] = (~g["is_wide"]).astype(np.int32)
        g["is_spin_1"] = (g["is_spin_int"] == 1).astype(np.int32)
        g["is_pace_1"] = (g["is_spin_int"] == 0).astype(np.int32)

        agg = g.groupby(id_col, as_index=False).agg(
            player_name=(name_col, "last"),
            full_name=(full_col, "last"),
            country=(ctry_col, "last"),
            last_match_date=("match_date_str", "max"),
            matches=("match_id", "nunique"),
            balls=("delivery_id", "size"),
            legal_balls=("is_legal_i", "sum"),
            ctrl_balls=("n_fs", "sum"),
            eff_balls=("w", "sum"),
            w_t1=("w_t1", "sum"),
            wv_t1=("wv_t1", "sum"),
            n_t1=("n_t1", "sum"),
            v_t1=("v_t1", "sum"),
            w_t2=("w_t2", "sum"),
            wv_t2=("wv_t2", "sum"),
            n_t2=("n_t2", "sum"),
            v_t2=("v_t2", "sum"),
            raw_fs_sum=("raw_fs_sum", "sum"),
            exp_fs_sum=("exp_fs_sum", "sum"),
            raw_r_sum=("raw_r_sum", "sum"),
            exp_r_sum=("exp_r_sum", "sum"),
            raw_wkt_sum=("is_bowler_wkt", "sum"),
            exp_wkt_sum=("xWkt_phys", "sum"),
            spin_b=("is_spin_1", "sum"),
            pace_b=("is_pace_1", "sum"),
        )
        agg = agg[(agg["balls"] >= min_balls) & (agg["n_t1"] > 0) & (agg["n_t2"] > 0)].copy()
        if agg.empty:
            continue

        if is_bowler:
            agg["bowling_type"] = np.where(
                agg["spin_b"] > agg["pace_b"], "spin",
                np.where(agg["pace_b"] > 0, "pace", "unknown")
            )
            center_grp = agg["bowling_type"]
        else:
            agg["bowling_type"] = "batter"
            center_grp = pd.Series("all", index=agg.index)

        # Raw weighted & career means
        agg["mu_t1_dec"] = agg["wv_t1"] / agg["w_t1"].clip(lower=1e-6)
        agg["mu_t2_dec"] = agg["wv_t2"] / agg["w_t2"].clip(lower=1e-6)
        agg["mu_t1_car"] = agg["v_t1"] / agg["n_t1"].clip(lower=1)
        agg["mu_t2_car"] = agg["v_t2"] / agg["n_t2"].clip(lower=1)

        # Exposure-weighted baseline mean within centering group (pace/spin for bowlers)
        def _w_center(mu_s: pd.Series, w_s: pd.Series, grp_s: pd.Series) -> pd.Series:
            df_tmp = pd.DataFrame({"mu": mu_s, "w": w_s, "g": grp_s, "mw": mu_s * w_s})
            g_mu = df_tmp.groupby("g")["mw"].transform("sum") / df_tmp.groupby("g")["w"].transform("sum").clip(lower=1e-6)
            return mu_s - g_mu

        c1_dec = _w_center(agg["mu_t1_dec"], agg["w_t1"], center_grp)
        c2_dec = _w_center(agg["mu_t2_dec"], agg["w_t2"], center_grp)
        c1_car = _w_center(agg["mu_t1_car"], agg["n_t1"].astype(float), center_grp)
        c2_car = _w_center(agg["mu_t2_car"], agg["n_t2"].astype(float), center_grp)

        k1, k2 = k1_map[fmt], k2_map[fmt]
        sh1_dec = c1_dec * (agg["w_t1"] / (agg["w_t1"] + k1))
        sh2_dec = c2_dec * (agg["w_t2"] / (agg["w_t2"] + k2))
        sh1_car = c1_car * (agg["n_t1"] / (agg["n_t1"] + k1))
        sh2_car = c2_car * (agg["n_t2"] / (agg["n_t2"] + k2))

        qual_b = QUAL_BALLS_FMT.get(fmt, 200)
        is_qual = agg["balls"] >= qual_b

        t1_plus = _standardize_plus(sh1_dec, is_qual)
        t2_plus = _standardize_plus(sh2_dec, is_qual)
        exec_raw_dec = 0.5 * (t1_plus - 100.0) + 0.5 * (t2_plus - 100.0)
        exec_plus = _standardize_plus(exec_raw_dec, is_qual)

        ct1_plus = _standardize_plus(sh1_car, is_qual)
        ct2_plus = _standardize_plus(sh2_car, is_qual)
        exec_raw_car = 0.5 * (ct1_plus - 100.0) + 0.5 * (ct2_plus - 100.0)
        cexec_plus = _standardize_plus(exec_raw_car, is_qual)

        out = pd.DataFrame({
            "player_id": agg[id_col].astype(str),
            "player_name": agg["player_name"].fillna("").astype(str),
            "full_name": agg["full_name"].fillna("").astype(str),
            "country": agg["country"].fillna("").astype(str),
            "format": "TEST" if fmt == "Test" else fmt,
            "gender": gnd,
            "role": role,
            "bowling_type": agg["bowling_type"].astype(str),
            "track1_name": t1_name,
            "track2_name": t2_name,
            "is_active": (agg["last_match_date"] >= ACTIVE_CUTOFF).astype(bool),
            "is_qualified": is_qual.astype(bool),
            "last_match_date": agg["last_match_date"].astype(str),
            "matches": agg["matches"].astype("int32"),
            "balls": agg["balls"].astype("int32"),
            "legal_balls": agg["legal_balls"].astype("int32"),
            "ctrl_balls": agg["ctrl_balls"].astype("int32"),
            "eff_balls": agg["eff_balls"].round(1).astype("float64"),
            "track1_plus": t1_plus.round(1).astype("float64"),
            "track2_plus": t2_plus.round(1).astype("float64"),
            "exec_plus": exec_plus.round(1).astype("float64"),
            "career_track1_plus": ct1_plus.round(1).astype("float64"),
            "career_track2_plus": ct2_plus.round(1).astype("float64"),
            "career_exec_plus": cexec_plus.round(1).astype("float64"),
            "track1_delta": (sh1_dec * t1_scale).round(2).astype("float64"),
            "track2_delta": (sh2_dec * t2_scale).round(2).astype("float64"),
            "career_track1_delta": (sh1_car * t1_scale).round(2).astype("float64"),
            "career_track2_delta": (sh2_car * t2_scale).round(2).astype("float64"),
            "raw_fs_pct": (100.0 * agg["raw_fs_sum"] / agg["ctrl_balls"].clip(lower=1)).round(2).astype("float64"),
            "exp_fs_pct": (100.0 * agg["exp_fs_sum"] / agg["ctrl_balls"].clip(lower=1)).round(2).astype("float64"),
            "raw_rpb": (agg["raw_r_sum"] / agg["balls"].clip(lower=1)).round(3).astype("float64"),
            "exp_rpb": (agg["exp_r_sum"] / agg["balls"].clip(lower=1)).round(3).astype("float64"),
            "raw_wkt_pct": (100.0 * agg["raw_wkt_sum"] / agg["balls"].clip(lower=1)).round(2).astype("float64"),
            "exp_wkt_pct": (100.0 * agg["exp_wkt_sum"] / agg["balls"].clip(lower=1)).round(2).astype("float64"),
        })
        boards.append(out)

    return pd.concat(boards, ignore_index=True) if boards else pd.DataFrame()


def build_hawkeye_skill_table(df: pd.DataFrame, min_balls: int = 60) -> pd.DataFrame:
    """Build combined bowler + batter Dual-Track Hawkeye skill table."""
    bwl = aggregate_role_ratings(df, "bowler", min_balls=min_balls)
    bat = aggregate_role_ratings(df, "batter", min_balls=min_balls)
    final = (
        pd.concat([bwl, bat], ignore_index=True)
        .sort_values(["role", "format", "gender", "exec_plus"], ascending=[True, True, True, False])
        .reset_index(drop=True)
    )
    nan_cnt = int(final.isna().sum().sum())
    if nan_cnt != 0:
        bad = final.isna().sum()
        raise ValueError(f"Output hawkeye-skill table contains {nan_cnt} NaNs: {bad[bad > 0].to_dict()}")
    return final


def print_verification_boards(final: pd.DataFrame, top_n: int = 10) -> None:
    """Print orthogonality diagnostics & Top-N Active and All-Time boards."""
    print(f"\n=== Output Verification: {len(final):,} rows | NaNs: {int(final.isna().sum().sum())} ===")
    for role, t1, t2 in [("bowler", "Location+", "Beat+"), ("batter", "Control+", "Shot-Making+")]:
        q = final[(final["role"] == role) & (final["gender"] == "male") & (final["is_qualified"])]
        r_orth, _ = pearsonr(q["track1_plus"], q["track2_plus"])
        print(f"  [{role.upper():6s}] Qualified Male N={len(q):,} | corr({t1}, {t2}) = {r_orth:+.3f}")

    for mode, active_only, c1, c2 in [
        ("ACTIVE (Time-Decayed, last_match >= 2024-01-01)", True, "track1_plus", "track2_plus"),
        ("ALL-TIME CAREER (Undecayed)", False, "career_track1_plus", "career_track2_plus"),
    ]:
        print(f"\n================ TOP {top_n} {mode} ================")
        for role, l1, l2 in [("bowler", "Location+", "Beat+"), ("batter", "Control+", "Shot-Making+")]:
            sub = final[(final["role"] == role) & (final["gender"] == "male") & (final["is_qualified"])]
            if active_only:
                sub = sub[sub["is_active"]]
            for col, lbl in [(c1, l1), (c2, l2)]:
                print(f"\n--- {role.title()} {lbl} ({'Active' if active_only else 'All-Time'}) ---")
                for fm in ["T20", "ODI", "TEST"]:
                    s = sub[sub["format"] == fm].sort_values(col, ascending=False).head(top_n)
                    items = [f"{r['player_name']} ({r[col]:.1f}, {int(r['balls'])}b)" for _, r in s.iterrows()]
                    print(f"  [{fm:4s}] " + " | ".join(items))


def main() -> None:
    ap = argparse.ArgumentParser(description="Build Dual-Track Hawkeye Execution Ratings (Location+/Beat+, Control+/Shot-Making+)")
    ap.add_argument("--unified-db", default="espn_playbyplay/unified_cricinfo.duckdb", help="Path to unified_cricinfo.duckdb (opened READ_ONLY)")
    ap.add_argument("--out-skill", default="blog/hawkeye-skill.parquet", help="Output SNAPPY parquet path")
    ap.add_argument("--max-date", default="2026-12-31", help="Inclusive upper match_date bound (frozen holdout guardrail)")
    ap.add_argument("--min-balls", type=int, default=60, help="Minimum Hawkeye balls to include in export")
    ap.add_argument("--verify", action="store_true", help="Run split-half validation and print Top-10 verification boards")
    args = ap.parse_args()

    t0 = time.time()
    raw = load_hawkeye_deliveries(Path(args.unified_db), max_date=args.max_date)
    print(f"Loaded {len(raw):,} Hawkeye deliveries across {raw['match_id'].nunique():,} matches (<= {args.max_date}) in {time.time()-t0:.1f}s")

    feat = engineer_precontact_features(raw)
    oof_df, _ = fit_track_a_oof(feat, verbose=True)
    sig_df = compute_delivery_signals(oof_df)

    if args.verify:
        run_split_half_validation(sig_df, min_half=200)

    final = build_hawkeye_skill_table(sig_df, min_balls=args.min_balls)
    out_path = Path(args.out_skill)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(final, preserve_index=False), out_path, compression="snappy")
    print(f"\nWrote {out_path} ({len(final):,} rows, {out_path.stat().st_size / 1024:.1f} KB, SNAPPY) in {time.time()-t0:.1f}s")

    if args.verify:
        print_verification_boards(final, top_n=10)


if __name__ == "__main__":
    main()
