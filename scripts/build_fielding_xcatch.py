#!/usr/bin/env python3
"""
Build Calibrated Cricket Fielding (`xCatch` + Exact Ground Runs) Ratings.

Consumes:
  - ESPN play-by-play bundles (`espn_balls_*.parquet`, `espn_squads.parquet`, `espn_players.parquet`)
  - Cached `gemini-decision-2` scored fielding events (`cricinfo_fielding_d2_scored.parquet`)

Optionally scores brand-new unseen candidate fielding balls incrementally via
`gemini-decision-2` (`--score-new`, requires `GEMINI_API_KEY`, strictly bounded
by `--max-spend-usd`, costing ~$0.01/week on newly finished matches), fits the
monotone logistic `xCatch` probability curve `P(catch | difficulty, format, gender, is_wk)`,
and writes SNAPPY-compressed `fielding-ratings.parquet` ready for Cloudflare R2.

Usage:
    # Rebuild ratings from cached Decision-2 scores + latest ESPN bundles (zero API cost)
    python scripts/build_fielding_xcatch.py \
        --espn-dir espn_playbyplay/combined \
        --d2-cache espn_playbyplay/combined/cricinfo_fielding_d2_scored.parquet \
        --out-ratings blog/fielding-ratings.parquet

    # Incrementally score newly ingested matches with gemini-decision-2, update cache & rebuild
    python scripts/build_fielding_xcatch.py \
        --espn-dir espn_playbyplay/combined \
        --d2-cache espn_playbyplay/combined/cricinfo_fielding_d2_scored.parquet \
        --out-ratings blog/fielding-ratings.parquet \
        --score-new --max-spend-usd 2.00
"""

from __future__ import annotations

import argparse
import hashlib
import html
import math
import os
import re
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from scipy.optimize import minimize
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import GroupKFold
from sklearn.preprocessing import SplineTransformer

BUCKETS = [
    ("espn_balls_t20_club_male.parquet",   "T20",  "male"),
    ("espn_balls_t20i_male.parquet",       "T20",  "male"),
    ("espn_balls_t20_club_female.parquet", "T20",  "female"),
    ("espn_balls_t20i_female.parquet",     "T20",  "female"),
    ("espn_balls_odi_male.parquet",        "ODI",  "male"),
    ("espn_balls_odi_female.parquet",      "ODI",  "female"),
    ("espn_balls_test_male.parquet",       "Test", "male"),
    ("espn_balls_test_female.parquet",     "Test", "female"),
]

LAMBDA_FMT = {"T20": 10.5, "ODI": 18.0, "Test": 33.0}
DECAY_DAYS_FMT = {"T20": 1095.0, "ODI": 1460.0, "Test": 1825.0}
RUNS_MAP = {"r_neg3": -3.0, "r_neg2": -2.0, "r_neg1": -1.0, "r_0": 0.0, "r_pos1": 1.0, "r_pos2": 2.0, "r_pos3": 3.0}

MASK_SUBS = [
    (re.compile(r"\b(?:dropped|drops|drop|put\s+down|puts\s+(?:it\s+|him\s+|her\s+)?down|grassed|grasses|spilled|spills|spilt|shelled|shells|fluffed|fluffs|parried\s+away|couldn't\s+hold\s+on|can't\s+hold\s+on|fails?\s+to\s+hold\s+on|spills?\s+the\s+chance|puts?\s+a\s+chance\s+down|gets?\s+a\s+life|survives?|reprieve|let-?off)\b", re.I), "[OUTCOME]"),
    (re.compile(r"\b(?:caught|catches|holes?\s+out|got\s+him|got\s+her|picked\s+out|picks\s+out|finds?\s+the\s+fielder|taken\s+a\s+(?:very\s+)?(?:good|great|sharp|brilliant|stunning|superb|fine|simple|easy|safe|clean|smart|regulation)?\s*catch|takes?\s+(?:it|the\s+catch|a\s+catch|a\s+simple|a\s+good|a\s+great|a\s+sharp|a\s+brilliant|a\s+stunning|a\s+superb|a\s+blinder|a\s+screamer|a\s+stunner|a\s+fine|a\s+safe|a\s+clean|a\s+smart|a\s+regulation)|holds?\s+(?:on|onto\s+it|the\s+catch)|pouched|pouches|clings?\s+on|snatches?|plucks?|gobbles?\s+up|gobbled|gathers?\s+cleanly|makes?\s+no\s+mistake|safe\s+hands|gone!|out!|depart(?:s|ed)|has\s+to\s+go|walks?\s+back|falls?\s+for|dismissed|wicket!)\b", re.I), "[OUTCOME]"),
    (re.compile(r"\b(?:blinder|screamer|stunner|ripper|corker|worldie|beauty|gem\s+of\s+a\s+catch|sitter|dolly|regulation\s+catch|lollipop)\b", re.I), "[CHANCE]"),
    (re.compile(r"\b(?:what\s+a\s+catch|superb\s+catch|brilliant\s+catch|stunning\s+catch|great\s+catch|fine\s+catch|good\s+catch|smart\s+catch|sharp\s+catch|simple\s+catch|easy\s+catch|safe\s+catch)\b", re.I), "[CHANCE]"),
    (re.compile(r"\b(?:half-?chance|tough\s+chance|difficult\s+chance|sharp\s+chance|simple\s+chance|easy\s+chance|clear\s+chance|clear-?cut\s+chance|chance\s+goes\s+begging)\b", re.I), "[CHANCE]"),
]


def mask_outcome(text: str | None) -> str:
    s = str(text or "")
    for rx, rep in MASK_SUBS:
        s = rx.sub(rep, s)
    s = re.sub(r"(\[(?:OUTCOME|CHANCE)\]\s*){2,}", r"\1", s)
    return re.sub(r"\s+", " ", s).strip()


Q_MASKED = {
    "masked_difficulty": {
        "type": "score",
        "instructions": (
            "Catch outcome is masked as [OUTCOME]/[CHANCE]. Rate physical chance difficulty from 0 (routine) to 3 (extreme) "
            "using ONLY trajectory, ball speed/height, fielding position, movement, and reaction time."
        ),
        "criteria": [
            "Routine straight-to-fielder chance, plenty of time, minimal movement.",
            "Standard chance requiring normal movement, judgment, or routine edge.",
            "Hard chance: fast edge, running catch, sharp reaction, swirling skier, or dive.",
            "Extreme chance: full-stretch dive, fingertips, very fast deflection, or acrobatic boundary effort.",
        ],
    }
}

STOP_SURNAMES = {
    "short", "long", "deep", "wide", "fine", "square", "cover", "point", "slip", "gully",
    "mid", "off", "leg", "on", "man", "third", "extra", "back", "down", "over", "ball",
    "hand", "hands", "head", "foot", "side", "line", "end", "run", "runs", "four", "six",
    "out", "in", "up", "by", "from", "to", "at", "the", "and", "for", "with", "his", "her",
    "king", "singh", "khan", "ali", "sharma", "patel", "kumar", "ahmed", "hasan", "hossain",
    "yadav", "silva", "mendis", "perera", "fernando", "williams", "smith", "taylor", "brown",
    "jones", "wilson", "clark", "white", "green", "black", "young", "allen", "bell", "cook",
    "wood", "root", "best", "west", "east", "north", "south", "price", "marsh", "burns",
    "cross", "stone", "wells", "field", "catch", "drop", "save", "stop", "dive",
}

RE_BOLD_DROP = re.compile(r"<b>\s*(dropped|put down|grassed|spilled|shelled|drop)\s*[!.]*\s*</b>", re.I)
RE_DROP_POS = re.compile(
    r"\b("
    r"dropped\s+(?:by|at|in|a\s+(?:sitter|dolly|catch|chance|skier|sharp|tough|difficult|hard|easy|simple|straightforward|regulation|return|c&b)|him|her|it|one|that)"
    r"|drops\s+(?:a\s+(?:sitter|dolly|catch|chance|skier|sharp|tough|difficult|hard|easy|simple|straightforward|regulation|return|c&b)|him|her|it|one|that)"
    r"|put\s+down\s+(?:by|at|in|a\s+(?:sitter|dolly|catch|chance|skier)|him|her|it|one)?"
    r"|puts\s+(?:down|it\s+down|him\s+down|her\s+down|a\s+(?:catch|chance|sitter)\s+down)"
    r"|(?:catch|chance|sitter|dolly|skier)\s+(?:is\s+|was\s+|has\s+been\s+)?(?:dropped|put\s+down|spilled|grassed|shelled|fluffed)"
    r"|(?:spills|spilled|spilt|grasses|grassed|shells|shelled)\s+(?:a\s+|the\s+|it|one|that|him|her)"
    r"|fluff(?:s|ed)\s+(?:a\s+|the\s+)?(?:catch|chance|sitter|dolly)"
    r"|dropped\s*[!.,]"
    r"|half.?chance|tough\s+chance|fingertips?"
    r")\b", re.I,
)
RE_DROP_NEG = re.compile(
    r"\b("
    r"drop(?:s|ped|ping)?\s+(?:it\s+)?(?:short|into|in\s+front|at\s+his\s+feet|at\s+her\s+feet|out\s+to|down\s+to|anchor|back|behind|on\s+the|dead|softly|gently|safely|just\s+short|well\s+short|yards\s+short|metres\s+short|feet\s+short|inches\s+short|in\s+no\s+man|straight\s+into)"
    r"|(?:not|never|wasn't|isn't|hardly)\s+(?:a\s+)?(?:dropped|put\s+down)"
    r"|dropped\s+from\s+the\s+(?:xi|side|team|squad)"
    r"|(?:rate|speed|pace|temperature|wind|sun|light|ball)\s+(?:has\s+)?dropped"
    r"|put\s+down\s+(?:his|her|the)\s+(?:head|bat|anchor)"
    r")\b", re.I,
)
RE_MISSED_STUMP = re.compile(
    r"\b(missed\s+(?:a\s+|the\s+)?stumping|stumping\s+(?:chance\s+)?missed|misses\s+(?:a\s+|the\s+)?stumping|fumble(?:s|d)\s+(?:a\s+|the\s+)?stumping|botch(?:es|ed)\s+(?:a\s+|the\s+)?stumping|blow(?:s|n)\s+(?:a\s+|the\s+)?stumping|fluff(?:s|ed)\s+(?:a\s+|the\s+)?stumping|stumping\s+goes\s+begging)\b",
    re.I,
)
RE_OVERTHROW = re.compile(r"\boverthrow(?:s|n)?\b", re.I)
RE_OVERTHROW_NEG = re.compile(r"\b(?:prevent(?:s|ed|ing)?|avoid(?:s|ed|ing)?|no|save(?:s|d|ing)?)\s+(?:an?\s+)?overthrow(?:s)?\b", re.I)
RE_MISFIELD = re.compile(
    r"\b("
    r"misfield(?:s|ed|ing)?"
    r"|through\s+(?:his|her|the)\s+legs"
    r"|let(?:s)?\s+(?:it|the\s+ball)\s+(?:through|past|slip\s+through|go\s+through)"
    r"|slips?\s+past\s+the\s+ball"
    r"|cannot\s+gather\s+it\s+cleanly|can't\s+gather\s+it\s+cleanly|fails?\s+to\s+collect"
    r"|fumble(?:s|d)\s+(?:at|in|on|near|the\s+ball|and\s+(?:concedes|allows|gives))"
    r"|sloppy\s+fielding|poor\s+fielding|messy\s+fielding|horrible\s+misfield"
    r")\b", re.I,
)
RE_SAVE = re.compile(
    r"\b("
    r"sav(?:e|es|ed|ing)\s+(?:a\s+)?(?:certain\s+|sure\s+)?(?:boundary|four|two|three|one\s+or\s+two|2|3|4|a\s+couple|runs)"
    r"|(?:diving|brilliant|superb|terrific|great|outstanding|athletic|stunning|acrobatic|fantastic|excellent|wonderful|spectacular|sensational|crucial|exceptional)\s+(?:stop|save|effort|fielding|work)"
    r"|(?:dives|dived|diving|tumbles|tumbled|lunges|lunged|leaps|leapt|flings|throws\s+(?:himself|herself))\s+(?:to\s+(?:his|her)\s+(?:left|right)|full.?length|across)?\s*(?:and\s+|to\s+)?(?:stop|save|keep|cut|parry|flick|pull)"
    r"|pull(?:s|ed|ing)\s+(?:it|the\s+ball)\s+back\s+(?:in|before|just|from)"
    r"|flick(?:s|ed|ing)\s+(?:it|the\s+ball)\s+back\s+(?:in|before|just)"
    r"|keep(?:s|ing)\s+it\s+in\s+play"
    r")\b", re.I,
)
RE_KEEPER_MENTION = re.compile(r"\b(keeper|wicketkeeper|wicket-keeper|wk|gloveman|behind\s+the\s+stumps)\b", re.I)
RE_BOWLER_DROP = re.compile(r"\b(return\s+catch|off\s+his\s+own\s+bowling|off\s+her\s+own\s+bowling|c&b|caught\s+and\s+bowled|follow-?through)\b", re.I)
RE_CAUGHT_B = re.compile(r"\bc\s+(?:&dagger;|†)?\s*(.+?)\s+b\s+", re.I)
RE_CAUGHT_AND_B = re.compile(r"\bc\s*&\s*b\s+([^\d(]+)", re.I)
RE_STUMPED_B = re.compile(r"\bst\s+(?:&dagger;|†)?\s*(.+?)\s+b\s+", re.I)
RE_RUNOUT_PARENS = re.compile(r"\brun\s+out\s*\(([^)]+)\)", re.I)
RE_RUNOUT_CLAUSE = re.compile(r"\b(run\s+out|direct\s+hit|throw(?:s|n)?|whip(?:s|ped)|collect(?:s|ed)|shies|flick(?:s|ed)|underarm|stumps\s+down|bails\s+off|beats\s+the\s+throw)\b", re.I)


def clean_html(s: str | None) -> str:
    if not s:
        return ""
    s = html.unescape(s)
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", s)).strip()


def norm_name(s: str | None) -> str:
    s = re.sub(r"[^a-zA-Z'\-\s]", " ", s or "")
    return re.sub(r"\s+", " ", s).strip().lower()


def extract_clause(text: str, m_start: int, m_end: int) -> str:
    left = max(text.rfind(".", 0, m_start), text.rfind("!", 0, m_start), text.rfind("?", 0, m_start))
    right_cands = [i for i in (text.find(".", m_end), text.find("!", m_end), text.find("?", m_end)) if i >= 0]
    right = min(right_cands) if right_cands else len(text)
    return text[left + 1 : right + 1].strip()


def build_xi_matcher(xi_dict: dict):
    surname_counts = defaultdict(int)
    parsed = []
    keeper_pids = []
    for pid, (nm, snm, isk) in xi_dict.items():
        if isk:
            keeper_pids.append(pid)
        full = norm_name(nm)
        short = norm_name(snm)
        surnames = set()
        for t in (full.split(), short.split()):
            if t:
                surnames.add(t[-1])
                if len(t) >= 2 and t[-2] in ("de", "van", "von", "du", "le", "la", "al", "el", "ul", "st", "mc", "mac"):
                    surnames.add(t[-2] + " " + t[-1])
        for sn in surnames:
            surname_counts[sn] += 1
        parsed.append((pid, nm, full, short, surnames))

    entries = []
    for pid, nm, full, short, surnames in parsed:
        pats = []
        if full and len(full) >= 4:
            pats.append((full, 3))
        if short and short != full and len(short) >= 4:
            pats.append((short, 3))
        ftoks = full.split()
        if len(ftoks) >= 3:
            pats.append((ftoks[0] + " " + ftoks[-1], 3))
        for sn in surnames:
            if len(sn) >= 3 and surname_counts[sn] == 1:
                pats.append((sn, 1 if sn in STOP_SURNAMES else 2))
        entries.append((pid, nm, pats))
    return entries, keeper_pids


def match_fielder_in_text(text_raw: str, entries: list, exclude_pids: set | None = None):
    if not text_raw or not entries:
        return None
    excl = exclude_pids or set()
    text_low = " " + norm_name(text_raw) + " "
    hits = []
    for pid, nm, pats in entries:
        if pid in excl:
            continue
        best_p = None
        for pat, prio in pats:
            idx = text_low.find(" " + pat + " ")
            if idx < 0:
                continue
            if prio == 1:
                m = re.search(r"(?<!^)(?<![.!?]\s)\b" + re.escape(pat.title()) + r"\b", text_raw)
                if not m:
                    continue
                idx = m.start()
            if best_p is None or prio > best_p[0] or (prio == best_p[0] and idx < best_p[1]):
                best_p = (prio, idx, pid, nm)
        if best_p is not None:
            hits.append(best_p)
    if not hits:
        return None
    hits.sort(key=lambda x: (-x[0], x[1]))
    return (hits[0][2], hits[0][3])


def match_dismissal_name(raw_name: str, entries: list):
    if not raw_name or not entries:
        return None
    rn = norm_name(raw_name)
    if not rn:
        return None
    toks = rn.split()
    last = toks[-1]
    cands = []
    for pid, nm, _ in entries:
        full_n = norm_name(nm)
        if rn == full_n:
            return (pid, nm)
        ftoks = full_n.split()
        if not ftoks:
            continue
        if ftoks[-1] == last or full_n.endswith(" " + rn):
            score = 4 if (len(toks) >= 2 and ftoks[0].startswith(toks[0][0])) else (3 if len(toks) == 1 else 2)
            cands.append((score, pid, nm))
    if not cands:
        return None
    cands.sort(key=lambda x: -x[0])
    if len(cands) >= 2 and cands[0][0] == cands[1][0]:
        return None
    return (cands[0][1], cands[0][2])


RUBRIC_VER = "fielding_full_v1"

DIFF_CRITERIA = [
    "Sitter / dolly / routine catch (or not a catch).",
    "Standard catch, normal movement.",
    "Tough, sharp, fast, diving, or running catch.",
    "Screamer, one-handed blinder, full-stretch dive, or half-chance.",
]

EVENT_CRITERIA_T2 = {
    "boundary_save": "Clear diving/athletic stop or boundary pull-back saving runs.",
    "dropped_catch": "Genuine catchable chance dropped/spilled/grassed/put down.",
    "half_chance": "Very tough half-chance or diving fingertip touch, barely a chance.",
    "misfield": "Misfield/fumble/through-legs conceding extra run(s).",
    "missed_stumping": "Keeper misses/fumbles a stumping chance.",
    "none": "Routine ball, bowler dropped short, soft batter dab, or earlier-ball chatter.",
    "overthrow": "Wild throw / poor backup concedes actual overthrow run(s).",
}

RUNS_CRITERIA = {
    "r_0": "No direct ground-run impact.",
    "r_neg1": "Error cost 1 run.",
    "r_neg2": "Error cost 2 runs.",
    "r_neg3": "Error cost 3+ runs.",
    "r_pos1": "Stop saved 1 run.",
    "r_pos2": "Stop saved 2 runs.",
    "r_pos3": "Boundary save saved 3+ runs.",
}

Q_T1 = {
    "catch_difficulty": {
        "type": "score",
        "instructions": "Rate the difficulty of this taken cricket catch from 0 (sitter/routine) to 3 (screamer/blinder).",
        "criteria": DIFF_CRITERIA,
    }
}

Q_T2 = {
    "event_type": {
        "type": "choice",
        "instructions": "Primary fielding event on THIS ball (ignore bowler 'dropped short' & prior-ball mentions).",
        "criteria": EVENT_CRITERIA_T2,
    },
    "catch_difficulty": {
        "type": "score",
        "instructions": "If dropped_catch or half_chance, rate chance difficulty 0 (sitter) to 3 (screamer/half-chance); else 0.",
        "criteria": DIFF_CRITERIA,
    },
    "runs_impact": {
        "type": "choice",
        "instructions": "Direct ground-fielding runs saved (+) or cost (-) on this ball.",
        "criteria": RUNS_CRITERIA,
    },
}


def ball_sha(track: str, mid: str, inn: int, ov: int, bl: int, pid: str, comm: str) -> str:
    key = f"{RUBRIC_VER}|{track}|{mid}|{inn}|{ov}|{bl}|{pid}|{comm[:120]}"
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def extract_from_espn(espn_dir: Path, unified_db: Path | None = None):
    """Extract candidate fielding events, direct stumpings/run-outs, and player exposure from ESPN bundles."""
    con = duckdb.connect()
    player_meta: dict[str, tuple[str, str, str]] = {}  # pid -> (display_name, full_name, country)
    bowler_spin_acc: dict[str, list[float]] = defaultdict(list)

    def _record_spin(nm: str | None, bstyle: str | None):
        if nm and bstyle:
            v = 1.0 if re.search(r"spin|break|orthodox|chinaman|slow|googly", str(bstyle), re.I) else 0.0
            bowler_spin_acc[str(nm)].append(v)

    if unified_db and unified_db.exists():
        con.execute(f"ATTACH '{unified_db.as_posix()}' AS u (READ_ONLY)")
        for pid, pname, fname, country, bstyle in con.execute(
            "SELECT CAST(player_id AS VARCHAR), player_name, full_name, country, bowling_style FROM u.cricinfo_unified.players"
        ).fetchall():
            player_meta[pid] = (pname or fname or pid, fname or pname or pid, country or "")
            _record_spin(pname or fname, bstyle)
        squads_by_mt = defaultdict(dict)
        for mid, tname, pid, pname, sname, isk in con.execute(
            "SELECT CAST(match_id AS VARCHAR), team_name, CAST(player_id AS VARCHAR), player_name, short_name, COALESCE(is_keeper, FALSE) FROM u.cricinfo_unified.squads"
        ).fetchall():
            if mid and tname and pid:
                squads_by_mt[(mid, tname)][pid] = [pname or sname or pid, sname or pname or pid, bool(isk)]
    else:
        sp = espn_dir / "espn_players.parquet"
        if sp.exists():
            for pid, dname, fname, ctry, bstyle in con.execute(
                f"SELECT CAST(player_id AS VARCHAR), display_name, full_name, country_team, bowling_style FROM read_parquet('{sp.as_posix()}')"
            ).fetchall():
                player_meta[pid] = (dname or fname or pid, fname or dname or pid, ctry or "")
                _record_spin(dname or fname, bstyle)
        squads_by_mt = defaultdict(dict)
        sq = espn_dir / "espn_squads.parquet"
        if sq.exists():
            for mid, tname, pid, pname, sname, isk in con.execute(
                f"SELECT CAST(match_id AS VARCHAR), team_name, CAST(player_id AS VARCHAR), player_name, short_name, COALESCE(is_keeper, FALSE) FROM read_parquet('{sq.as_posix()}')"
            ).fetchall():
                if mid and tname and pid:
                    squads_by_mt[(mid, tname)][pid] = [pname or sname or pid, sname or pname or pid, bool(isk)]

    bowler_spin_map = {nm: float(np.mean(vs)) for nm, vs in bowler_spin_acc.items()}
    candidates = []
    direct_events = []
    # Exposure accumulators: (pid, fmt, gnd) -> [name, rich_matches_set, rich_balls, wk_matches_set, wk_balls, wk_byes, last_date]
    exp_acc: dict[tuple[str, str, str], list] = {}
    match_exp_acc: dict[tuple[str, str, str, str], list] = {}  # (mid, pid, fmt, gnd) -> [is_wk, balls, byes, mdate]
    match_verb: dict[str, tuple[int, float]] = {}  # mid -> (n_balls, avg_comm_chars)
    match_dates_all: dict[str, str] = {}

    def add_exp(pid: str, pname: str, fmt: str, gnd: str, mid: str, balls: int, is_wk: bool, byes: int, mdate: str):
        k = (pid, fmt, gnd)
        rec = exp_acc.get(k)
        if rec is None:
            rec = [pname, set(), 0, set(), 0, 0, mdate]
            exp_acc[k] = rec
        rec[1].add(mid)
        rec[2] += balls
        if is_wk:
            rec[3].add(mid)
            rec[4] += balls
            rec[5] += byes
        if mdate > rec[6]:
            rec[6] = mdate
        mk = (mid, pid, fmt, gnd)
        mrec = match_exp_acc.get(mk)
        if mrec is None:
            match_exp_acc[mk] = [bool(is_wk), balls, byes, mdate]
        else:
            mrec[0] = mrec[0] or bool(is_wk)
            mrec[1] += balls
            mrec[2] += byes
            if mdate > mrec[3]:
                mrec[3] = mdate

    for fn, fmt, gnd in BUCKETS:
        bp = espn_dir / fn
        if not bp.exists():
            continue
        p = bp.as_posix()
        cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{p}')").fetchall()}
        fid_sel = "CAST(fielder_player_id AS VARCHAR)" if "fielder_player_id" in cols else "NULL::VARCHAR"
        fnm_sel = "fielder_name" if "fielder_name" in cols else "NULL::VARCHAR"
        fk_sel = "COALESCE(fielder_is_keeper, FALSE)" if "fielder_is_keeper" in cols else "FALSE"

        rich_mids = set()
        b_dates = {}
        for mid, nb, nc, avg_len, bd in con.execute(f"""
            SELECT CAST(match_id AS VARCHAR), COUNT(*),
                   SUM(CASE WHEN commentary_text IS NOT NULL AND LENGTH(TRIM(commentary_text)) > 0 THEN 1 ELSE 0 END),
                   AVG(LENGTH(COALESCE(commentary_text, ''))),
                   CAST(MAX(COALESCE(
                       TRY_CAST(ball_date AS DATE),
                       TRY_STRPTIME(REGEXP_REPLACE(TRIM(CAST(ball_date AS VARCHAR)), '[ T].*', ''), '%Y-%m-%d')::DATE
                   )) AS VARCHAR)
            FROM read_parquet('{p}') GROUP BY 1
        """).fetchall():
            if nb > 0 and nc >= 0.75 * nb:
                rich_mids.add(mid)
                match_verb[mid] = (int(nb), float(avg_len or 0.0))
            if bd:
                m_dt = re.match(r"^(\d{4})-(\d{1,2})-(\d{1,2})", str(bd).strip())
                iso_bd = f"{int(m_dt.group(1)):04d}-{int(m_dt.group(2)):02d}-{int(m_dt.group(3)):02d}" if m_dt else ""
                if iso_bd:
                    b_dates[mid] = iso_bd
                    if mid not in match_dates_all or iso_bd > match_dates_all[mid]:
                        match_dates_all[mid] = iso_bd

        if not rich_mids:
            continue

        con.execute("CREATE OR REPLACE TEMP TABLE rich_m (mid VARCHAR)")
        con.executemany("INSERT INTO rich_m VALUES (?)", [(m,) for m in rich_mids])

        local_xi = defaultdict(dict)
        for mid, team, pid, pname, isk in con.execute(f"""
            SELECT DISTINCT CAST(b.match_id AS VARCHAR), b.batting_team, CAST(b.batsman_player_id AS VARCHAR), b.batsman_name, FALSE
            FROM read_parquet('{p}') b JOIN rich_m r ON CAST(b.match_id AS VARCHAR)=r.mid WHERE b.batsman_player_id IS NOT NULL
            UNION
            SELECT DISTINCT CAST(b.match_id AS VARCHAR), b.batting_team, CAST(b.non_striker_player_id AS VARCHAR), b.non_striker_name, FALSE
            FROM read_parquet('{p}') b JOIN rich_m r ON CAST(b.match_id AS VARCHAR)=r.mid WHERE b.non_striker_player_id IS NOT NULL
            UNION
            SELECT DISTINCT CAST(b.match_id AS VARCHAR), b.bowling_team, CAST(b.bowler_player_id AS VARCHAR), b.bowler_name, FALSE
            FROM read_parquet('{p}') b JOIN rich_m r ON CAST(b.match_id AS VARCHAR)=r.mid WHERE b.bowler_player_id IS NOT NULL
            UNION
            SELECT DISTINCT CAST(b.match_id AS VARCHAR), b.bowling_team, {fid_sel}, {fnm_sel}, {fk_sel}
            FROM read_parquet('{p}') b JOIN rich_m r ON CAST(b.match_id AS VARCHAR)=r.mid WHERE {fid_sel} IS NOT NULL
        """).fetchall():
            if not mid or not team or not pid:
                continue
            dnm = player_meta.get(pid, (pname or pid, pname or pid, ""))[0]
            cur = local_xi[(mid, team)].get(pid)
            if cur is None:
                local_xi[(mid, team)][pid] = [dnm, pname or dnm, bool(isk)]
            elif isk:
                cur[2] = True

        for k in list(local_xi.keys()):
            if k in squads_by_mt:
                for pid, vals in squads_by_mt[k].items():
                    if pid not in local_xi[k]:
                        local_xi[k][pid] = list(vals)
                    elif vals[2]:
                        local_xi[k][pid][2] = True

        matcher_cache = {}

        def get_matcher(mid: str, team: str):
            k = (mid, team)
            if k not in matcher_cache:
                matcher_cache[k] = build_xi_matcher(local_xi.get(k, {}))
            return matcher_cache[k]

        for mid, team, dtxt in con.execute(f"""
            SELECT DISTINCT CAST(b.match_id AS VARCHAR), b.bowling_team, b.dismissal_text
            FROM read_parquet('{p}') b JOIN rich_m r ON CAST(b.match_id AS VARCHAR)=r.mid
            WHERE b.is_wicket AND b.dismissal_text LIKE '%dagger;%'
        """).fetchall():
            m = re.search(r"(?:c|st)\s+&dagger;\s*(.+?)\s+b\s+", dtxt or "", re.I)
            if m:
                entries, _ = get_matcher(mid, team)
                hit = match_dismissal_name(m.group(1).strip(), entries)
                if hit:
                    local_xi[(mid, team)][hit[0]][2] = True
                    matcher_cache.pop((mid, team), None)

        # Accumulate rich-match fielding exposure per (match, bowling_team)
        for mid, bteam, n_balls, tot_byes in con.execute(f"""
            SELECT CAST(b.match_id AS VARCHAR), b.bowling_team, COUNT(*), SUM(COALESCE(b.byes, 0))
            FROM read_parquet('{p}') b JOIN rich_m r ON CAST(b.match_id AS VARCHAR)=r.mid
            GROUP BY 1, 2
        """).fetchall():
            xi = local_xi.get((mid, bteam), {})
            mdate = b_dates.get(mid, "")
            for pid, (nm, _, isk) in xi.items():
                add_exp(pid, nm, fmt, gnd, mid, int(n_balls), bool(isk), int(tot_byes or 0) if isk else 0, mdate)

        # Extract candidate fielding balls + direct stumping/run-out credits
        q_cand = f"""
            SELECT CAST(b.match_id AS VARCHAR), b.innings_number, b.over_number, b.ball_number,
                   b.bowling_team,
                   CAST(b.batsman_player_id AS VARCHAR), b.batsman_name,
                   CAST(b.bowler_player_id AS VARCHAR), b.bowler_name,
                   COALESCE(b.total_runs, 0), COALESCE(b.is_four, FALSE), COALESCE(b.is_six, FALSE),
                   COALESCE(b.is_wicket, FALSE), b.dismissal_type, b.dismissal_text,
                   {fid_sel}, {fnm_sel}, {fk_sel},
                   b.short_text, b.commentary_text
            FROM read_parquet('{p}') b
            JOIN rich_m r ON CAST(b.match_id AS VARCHAR) = r.mid
            WHERE b.is_wicket = TRUE
               OR (b.commentary_text IS NOT NULL AND regexp_matches(b.commentary_text,
                   '(drop|put down|puts down|puts it down|puts him down|puts her down|grass|spill|shell|fluff|half.?chance|tough chance|fingertip|misfield|overthrow|through (his|her|the) legs|slips? past|lets? (it|the ball) (through|past)|cannot gather|can''t gather|fails? to collect|fumble|sav(e|es|ed|ing)|diving|dives|dived|tumbles|lunges|leaps|brilliant (stop|save|effort|fielding)|superb (stop|save|effort|fielding)|terrific (stop|save|effort|fielding)|great (stop|save|effort|fielding)|exceptional (stop|save|effort|fielding)|outstanding (stop|save|effort|fielding)|pull(s|ed|ing) (it|the ball) back|flick(s|ed|ing) (it|the ball) back|keep(s|ing) it in play|stumping|sloppy fielding|poor fielding)',
                   'i'))
        """
        for (mid, inn, ov, bl, bteam, bat_id, bat_nm, bwl_id, bwl_nm, runs, is4, is6, is_wkt, dtype, dtxt, fid, fnm, fk, stxt, comm_raw) in con.execute(q_cand).fetchall():
            entries, k_pids = get_matcher(mid, bteam)
            keeper_pid = k_pids[0] if len(k_pids) == 1 else None
            comm_clean = clean_html(comm_raw or "")

            if is_wkt:
                dt_low = (dtype or "").strip().lower()
                if dt_low in ("caught", "caught and bowled", "stumped", "run out"):
                    f1_pid = f1_nm = f2_pid = f2_nm = None
                    is_k_ev = bool(fk) or ("&dagger;" in (dtxt or ""))
                    if dt_low == "caught and bowled" or (dtxt and RE_CAUGHT_AND_B.search(dtxt)):
                        f1_pid = bwl_id
                        f1_nm = local_xi.get((mid, bteam), {}).get(bwl_id, [bwl_nm or ""])[0]
                        dt_low = "caught"
                    elif fid and fid in local_xi.get((mid, bteam), {}):
                        f1_pid = fid
                        f1_nm = local_xi[(mid, bteam)][fid][0]
                    elif dtxt:
                        if dt_low == "caught":
                            m = RE_CAUGHT_B.search(dtxt)
                            if m:
                                hit = match_dismissal_name(m.group(1).strip(), entries)
                                if hit:
                                    f1_pid, f1_nm = hit
                        elif dt_low == "stumped":
                            is_k_ev = True
                            m = RE_STUMPED_B.search(dtxt)
                            if m:
                                hit = match_dismissal_name(m.group(1).strip(), entries)
                                if hit:
                                    f1_pid, f1_nm = hit
                            elif keeper_pid:
                                f1_pid, f1_nm = keeper_pid, local_xi[(mid, bteam)][keeper_pid][0]
                        elif dt_low == "run out":
                            m = RE_RUNOUT_PARENS.search(dtxt)
                            if m:
                                parts = [x.strip() for x in m.group(1).split("/") if x.strip()]
                                if len(parts) >= 1:
                                    h1 = match_dismissal_name(parts[0], entries)
                                    if h1:
                                        f1_pid, f1_nm = h1
                                if len(parts) >= 2:
                                    h2 = match_dismissal_name(parts[1], entries)
                                    if h2:
                                        f2_pid, f2_nm = h2
                            elif comm_clean:
                                m_ro = RE_RUNOUT_CLAUSE.search(comm_clean)
                                ro_clause = extract_clause(comm_clean, m_ro.start(), m_ro.end()) if m_ro else comm_clean
                                hit = match_fielder_in_text(ro_clause, entries, exclude_pids={bat_id, bwl_id})
                                if hit:
                                    f1_pid, f1_nm = hit
                                elif RE_KEEPER_MENTION.search(ro_clause) and keeper_pid:
                                    f1_pid, f1_nm = keeper_pid, local_xi[(mid, bteam)][keeper_pid][0]

                    if f1_pid:
                        is_k_final = is_k_ev or (f1_pid == keeper_pid)
                        if dt_low == "caught":
                            comm_snippet = comm_clean[:260]
                            sha = ball_sha("T1_catch", mid, int(inn or 0), int(ov or 0), int(bl or 0), f1_pid, comm_snippet)
                            candidates.append({
                                "sha": sha, "track": "T1_catch", "regex_event": "catch",
                                "format": fmt, "gender": gnd, "match_id": mid,
                                "innings": int(inn or 1), "over": int(ov or 0), "ball": int(bl or 1),
                                "player_id": f1_pid, "player_name": f1_nm, "bowler_name": bwl_nm or "", "is_wk": bool(is_k_final),
                                "runs": int(runs), "comm": comm_snippet, "xi_compact": "",
                            })
                        elif dt_low == "stumped":
                            direct_events.append({
                                "format": fmt, "gender": gnd, "match_id": mid,
                                "player_id": f1_pid, "event_type": "stumping",
                                "is_keeper_event": True, "credit_weight": 1.0,
                            })
                        elif dt_low == "run out":
                            w = 0.5 if f2_pid else 1.0
                            direct_events.append({
                                "format": fmt, "gender": gnd, "match_id": mid,
                                "player_id": f1_pid, "event_type": "run_out",
                                "is_keeper_event": bool(is_k_final), "credit_weight": w,
                            })
                            if f2_pid:
                                direct_events.append({
                                    "format": fmt, "gender": gnd, "match_id": mid,
                                    "player_id": f2_pid, "event_type": "run_out",
                                    "is_keeper_event": bool(f2_pid == keeper_pid), "credit_weight": 0.5,
                                })
                continue

            # Non-wicket commentary candidates
            if not comm_clean:
                continue
            ev_type = None
            m_ev = None
            if RE_MISSED_STUMP.search(comm_clean) and not (is4 or is6):
                ev_type, m_ev = "missed_stumping", RE_MISSED_STUMP.search(comm_clean)
            elif (RE_BOLD_DROP.search(comm_raw or "") or RE_DROP_POS.search(comm_clean)) and not RE_DROP_NEG.search(comm_clean):
                ev_type = "drop"
                m_ev = RE_DROP_POS.search(comm_clean) or re.search(r"drop|put down|grass|spill|shell|fluff", comm_clean, re.I)
            elif RE_OVERTHROW.search(comm_clean) and not RE_OVERTHROW_NEG.search(comm_clean) and runs >= 1:
                ev_type, m_ev = "overthrow", RE_OVERTHROW.search(comm_clean)
            elif RE_MISFIELD.search(comm_clean):
                ev_type, m_ev = "misfield", RE_MISFIELD.search(comm_clean)
            elif RE_SAVE.search(comm_clean) and not is4 and not is6:
                ev_type, m_ev = "save", RE_SAVE.search(comm_clean)
            if not ev_type:
                continue

            clause = extract_clause(comm_clean, m_ev.start(), m_ev.end()) if m_ev else comm_clean
            excl = {bat_id} if (ev_type == "drop" and RE_BOWLER_DROP.search(comm_clean)) else {bat_id, bwl_id}
            hit = None
            is_k_ev = False
            if ev_type == "missed_stumping" and keeper_pid:
                hit = (keeper_pid, local_xi[(mid, bteam)][keeper_pid][0])
                is_k_ev = True
            elif ev_type == "drop" and RE_BOWLER_DROP.search(comm_clean) and bwl_id:
                hit = (bwl_id, local_xi.get((mid, bteam), {}).get(bwl_id, [bwl_nm or ""])[0])
            else:
                hit = match_fielder_in_text(clause, entries, exclude_pids=excl) or match_fielder_in_text(comm_clean, entries, exclude_pids=excl)
                if not hit and RE_KEEPER_MENTION.search(clause) and keeper_pid:
                    hit = (keeper_pid, local_xi[(mid, bteam)][keeper_pid][0])
                    is_k_ev = True
            if not hit:
                continue
            f1_pid, f1_nm = hit
            is_k_final = is_k_ev or (f1_pid == keeper_pid)
            track = "T3_overthrow" if ev_type == "overthrow" else "T2_nonwkt"
            xi_compact = ""
            if track == "T3_overthrow":
                xi_list = list(local_xi.get((mid, bteam), {}).items())[:11]
                xi_compact = ";".join(f"{pid}|{nm}|{1 if isk else 0}" for pid, (nm, _, isk) in xi_list)
            comm_snippet = comm_clean[:260]
            sha = ball_sha(track, mid, int(inn or 0), int(ov or 0), int(bl or 0), f1_pid, comm_snippet)
            candidates.append({
                "sha": sha, "track": track, "regex_event": ev_type,
                "format": fmt, "gender": gnd, "match_id": mid,
                "innings": int(inn or 1), "over": int(ov or 0), "ball": int(bl or 1),
                "player_id": f1_pid, "player_name": f1_nm, "bowler_name": bwl_nm or "", "is_wk": bool(is_k_final),
                "runs": int(runs), "comm": comm_snippet, "xi_compact": xi_compact,
            })

    con.close()

    exp_rows = [
        {
            "player_id": pid, "player_name": rec[0], "format": fmt, "gender": gnd,
            "rich_matches": len(rec[1]), "rich_balls": rec[2],
            "keeper_matches": len(rec[3]), "keeper_balls": rec[4],
            "keeper_byes": rec[5], "last_match_date": rec[6],
        }
        for (pid, fmt, gnd), rec in exp_acc.items()
    ]
    match_exp_rows = [
        {
            "match_id": mid, "player_id": pid, "format": fmt, "gender": gnd,
            "is_wk": mrec[0], "balls": mrec[1], "byes": mrec[2], "match_date": mrec[3],
        }
        for (mid, pid, fmt, gnd), mrec in match_exp_acc.items()
    ]
    return pd.DataFrame(candidates), pd.DataFrame(direct_events), pd.DataFrame(exp_rows), pd.DataFrame(match_exp_rows), player_meta, bowler_spin_map, match_verb, match_dates_all


def score_new_with_decision2(new_df: pd.DataFrame, max_spend_usd: float = 2.0, workers: int = 24) -> pd.DataFrame:
    """Incrementally score unseen candidate balls using gemini-decision-2 ($0.10/1M input, $0 output)."""
    if new_df.empty:
        return pd.DataFrame()
    api_key = os.environ.get("GEMINI_API_KEY")
    if not api_key:
        print(f"Skipping {len(new_df):,} unseen candidates (GEMINI_API_KEY not set).")
        return pd.DataFrame()

    # Conservative pre-flight spend estimate (~330 input tokens/call @ $0.10/1M)
    est_usd = len(new_df) * 350 * 0.10 / 1_000_000
    if est_usd > max_spend_usd:
        raise RuntimeError(
            f"Estimated Decision-2 spend (${est_usd:.2f}) exceeds --max-spend-usd (${max_spend_usd:.2f}) "
            f"for {len(new_df):,} new events. Raise cap explicitly to proceed."
        )

    from google import genai
    import threading

    tls = threading.local()

    def get_client():
        c = getattr(tls, "client", None)
        if c is None:
            c = genai.Client(api_key=api_key, http_options={"api_version": "v1beta"})
            tls.client = c
        return c

    print(f"Scoring {len(new_df):,} new fielding events via gemini-decision-2 (est ${est_usd:.3f})...")

    def score_one(row: dict) -> dict:
        tr = row["track"]
        comm = row["comm"]
        slot_map = {}
        if tr == "T1_catch":
            inp = f"{row['format']} caught by {row['player_name']}. Commentary: {comm}"
            qs = Q_T1
        elif tr == "T2_nonwkt":
            inp = f"{row['format']} r={row['runs']} bowler={row.get('bowler_name','')} fielder={row['player_name']}. {comm}"
            qs = Q_T2
        else:
            fcrit = {"unknown": "No specific fielder named or no overthrow occurred."}
            xi_lbls = []
            for i, chunk in enumerate((row.get("xi_compact") or "").split(";")):
                parts = chunk.split("|")
                if len(parts) < 3:
                    continue
                pid, nm, wk = parts[0], parts[1], parts[2] == "1"
                slot = f"p{i:02d}"
                lbl = f"{nm} (WK)" if wk else nm
                xi_lbls.append(f"{slot}:{lbl}")
                fcrit[slot] = lbl
                slot_map[slot] = (pid, nm, wk)
            inp = f"{row['format']} r={row['runs']} bowler={row.get('bowler_name','')}. {comm} | XI: {', '.join(xi_lbls)}"
            qs = {
                "event_type": Q_T2["event_type"],
                "runs_impact": Q_T2["runs_impact"],
                "fielder_slot": {
                    "type": "choice",
                    "instructions": "Which XI player committed the overthrow or fielding error (not the batter)? Pick 'unknown' if unnamed or none.",
                    "criteria": fcrit,
                },
            }

        res = get_client().decisions.create(model="gemini-decision-2", input=inp, questions=qs)
        ans = res.answers or {}
        out = {
            "sha": row["sha"], "track": tr, "regex_event": row["regex_event"],
            "format": row["format"], "gender": row["gender"], "match_id": row["match_id"],
            "player_id": row["player_id"], "player_name": row["player_name"], "is_wk": bool(row["is_wk"]),
        }
        if tr == "T1_catch":
            out["d2_event"] = "catch_taken"
            out["d2_diff"] = round(float(getattr(ans.get("catch_difficulty"), "score", 0.0) or 0.0), 4)
            out["d2_runs"] = "r_0"
        elif tr == "T2_nonwkt":
            out["d2_event"] = str(getattr(ans.get("event_type"), "choice", "none"))
            out["d2_diff"] = round(float(getattr(ans.get("catch_difficulty"), "score", 0.0) or 0.0), 4)
            out["d2_runs"] = str(getattr(ans.get("runs_impact"), "choice", "r_0"))
        else:
            out["d2_event"] = str(getattr(ans.get("event_type"), "choice", "none"))
            out["d2_diff"] = 0.0
            out["d2_runs"] = str(getattr(ans.get("runs_impact"), "choice", "r_0"))
            slot = str(getattr(ans.get("fielder_slot"), "choice", "unknown"))
            if slot in slot_map:
                out["player_id"], out["player_name"], out["is_wk"] = slot_map[slot]
        return out

    scored = []
    recs = new_df.to_dict("records")
    with ThreadPoolExecutor(max_workers=workers) as ex_pool:
        futs = [ex_pool.submit(score_one, r) for r in recs]
        for f in as_completed(futs):
            scored.append(f.result())
    return pd.DataFrame(scored)


def score_new_masked_with_decision2(unmasked_df: pd.DataFrame, max_spend_usd: float = 1.0, workers: int = 24) -> pd.DataFrame:
    """Incrementally score unseen catching chances with outcome-masked commentary via gemini-decision-2."""
    if unmasked_df.empty:
        return pd.DataFrame()
    api_key = os.environ.get("GEMINI_API_KEY")
    if not api_key:
        print(f"Skipping {len(unmasked_df):,} unmasked catching chances (GEMINI_API_KEY not set).")
        return pd.DataFrame()

    # Conservative pre-flight spend estimate (~270 input tokens/call @ $0.10/1M)
    est_usd = len(unmasked_df) * 270 * 0.10 / 1_000_000
    if est_usd > max_spend_usd:
        raise RuntimeError(
            f"Estimated masked Decision-2 spend (${est_usd:.2f}) exceeds --max-spend-usd (${max_spend_usd:.2f}) "
            f"for {len(unmasked_df):,} new chances. Raise cap explicitly to proceed."
        )

    from google import genai
    import threading

    tls = threading.local()

    def get_client():
        c = getattr(tls, "client", None)
        if c is None:
            c = genai.Client(api_key=api_key, http_options={"api_version": "v1beta"})
            tls.client = c
        return c

    print(f"Scoring {len(unmasked_df):,} new catching chances (outcome-masked) via gemini-decision-2 (est ${est_usd:.4f})...")

    def score_one(row: dict) -> dict:
        masked_comm = mask_outcome(row.get("comm", ""))[:260]
        inp = f"{row['format']} wk={int(bool(row.get('is_wk', False)))}. {masked_comm}"
        res = get_client().decisions.create(model="gemini-decision-2", input=inp, questions=Q_MASKED)
        ans = res.answers or {}
        sc = round(float(getattr(ans.get("masked_difficulty"), "score", 0.0) or 0.0), 4)
        return {"sha": row["sha"], "d2_diff_masked": sc}

    scored = []
    recs = unmasked_df[["sha", "format", "is_wk", "comm"]].to_dict("records")
    with ThreadPoolExecutor(max_workers=workers) as ex_pool:
        futs = [ex_pool.submit(score_one, r) for r in recs]
        for f in as_completed(futs):
            scored.append(f.result())
    return pd.DataFrame(scored)


def fit_monotone_logistic(x, y):
    x = np.asarray(x, dtype=float)
    y = np.asarray(y, dtype=float)

    def nll(p):
        a, lb = p
        z = np.clip(a - np.exp(lb) * x, -20, 20)
        pr = 1.0 / (1.0 + np.exp(-z))
        return -np.sum(y * np.log(pr + 1e-12) + (1 - y) * np.log(1 - pr + 1e-12)) + 1e-4 * (a * a + lb * lb)

    res = minimize(nll, [2.5, -0.2], method="BFGS")
    return res.x


def load_hawkeye_physics(unified_db: Path | None, hawkeye_dir: Path | None = None) -> pd.DataFrame:
    """Load Hawkeye pre-catch physics (wagon_x/y/zone, shot_type, shot_control, pitch_line/length) read-only."""
    con = duckdb.connect()
    try:
        if unified_db and unified_db.exists():
            con.execute(f"ATTACH '{unified_db.as_posix()}' AS u (READ_ONLY)")
            hw = con.execute("""
                SELECT CAST(match_id AS VARCHAR) AS match_id,
                       CAST(innings AS INTEGER) AS innings,
                       CAST(over + 1 AS INTEGER) AS over_num,
                       CAST(ball AS INTEGER) AS ball_num,
                       wagon_x, wagon_y, wagon_zone,
                       pitch_line, pitch_length, shot_type, shot_control
                FROM u.cricinfo_unified.deliveries
                WHERE wagon_x IS NOT NULL OR shot_type IS NOT NULL OR pitch_length IS NOT NULL
            """).df()
        elif hawkeye_dir and hawkeye_dir.exists() and list(hawkeye_dir.glob("cricinfo_balls_*.parquet")):
            glob_p = (hawkeye_dir / "cricinfo_balls_*.parquet").as_posix()
            hw = con.execute(f"""
                SELECT CAST(match_id AS VARCHAR) AS match_id,
                       CAST(innings_number AS INTEGER) AS innings,
                       CAST(over_number AS INTEGER) AS over_num,
                       CAST(ball_number AS INTEGER) AS ball_num,
                       TRY_CAST(wagon_x AS DOUBLE) AS wagon_x,
                       TRY_CAST(wagon_y AS DOUBLE) AS wagon_y,
                       TRY_CAST(wagon_zone AS INTEGER) AS wagon_zone,
                       CAST(pitch_line AS VARCHAR) AS pitch_line,
                       CAST(pitch_length AS VARCHAR) AS pitch_length,
                       CAST(shot_type AS VARCHAR) AS shot_type,
                       TRY_CAST(shot_control AS INTEGER) AS shot_control
                FROM read_parquet('{glob_p}', union_by_name=true)
                WHERE wagon_x IS NOT NULL OR shot_type IS NOT NULL OR pitch_length IS NOT NULL
            """).df()
        else:
            return pd.DataFrame()
    finally:
        con.close()
    return hw.drop_duplicates(subset=["match_id", "innings", "over_num", "ball_num"], keep="first")


def fit_xcatch_v3(
    chances: pd.DataFrame,
    comm_map: dict[str, str],
    bowler_spin_map: dict[str, float],
    hw_df: pd.DataFrame | None = None,
) -> tuple[np.ndarray, np.ndarray]:
    """Strictly outcome-blind, 5-fold match-grouped OOF xCatch v3:
    outcome-masked difficulty + Hawkeye pre-catch physics + structural position + pace/spin + phase,
    with strict monotone (-1) constraint on difficulty so harder chances never get higher xCatch.
    """
    ch = chances.copy().reset_index(drop=True)
    comm = ch["sha"].map(comm_map).fillna("").astype(str)

    # Blend outcome-masked d2_diff_masked with linearly calibrated unmasked d2_diff on any unmasked tail
    if "d2_diff_masked" in ch.columns and ch["d2_diff_masked"].notna().sum() >= 500:
        ov_m = ch["d2_diff_masked"].notna() & ch["d2_diff"].notna()
        b_cal, a_cal = np.polyfit(ch.loc[ov_m, "d2_diff"].astype(float), ch.loc[ov_m, "d2_diff_masked"].astype(float), 1)
        diff_v3 = ch["d2_diff_masked"].fillna((a_cal + b_cal * ch["d2_diff"].astype(float)).clip(0.0, 3.0)).astype(float).values
        n_masked = int(ch["d2_diff_masked"].notna().sum())
    else:
        diff_v3 = ch["d2_diff"].fillna(0.0).clip(0.0, 3.0).astype(float).values
        n_masked = 0

    # Strictly structural fielding positions (zero outcome-biased adjectives)
    pos_slip = comm.str.contains(r"\b(?:first|second|third|fourth|leg)?\s*slip\b|\bgully\b", case=False, regex=True).astype(float).values
    pos_close = comm.str.contains(r"\b(?:short\s+leg|silly\s+point|silly\s+mid|forward\s+short\s+leg|bat.?pad)\b", case=False, regex=True).astype(float).values
    pos_deep = comm.str.contains(r"\b(?:deep|long.?on|long.?off|boundary|rope|cow\s+corner|sweeper|third\s+man|fine\s+leg)\b", case=False, regex=True).astype(float).values
    pos_ring = comm.str.contains(r"\b(?:cover|point|mid.?off|mid.?on|midwicket|mid.?wicket|square\s+leg|extra\s+cover)\b", case=False, regex=True).astype(float).values
    is_spin = ch["bowler_name"].map(bowler_spin_map).fillna(0.35).astype(float).values if "bowler_name" in ch.columns else np.full(len(ch), 0.35)
    ov = ch["over"].fillna(10.0).astype(float).values if "over" in ch.columns else np.full(len(ch), 10.0)
    fmt_s = ch["format"].astype(str)
    is_pp = (((fmt_s == "T20") & (ov <= 6)) | ((fmt_s == "ODI") & (ov <= 10))).astype(float).values
    is_death = (((fmt_s == "T20") & (ov >= 16)) | ((fmt_s == "ODI") & (ov >= 41))).astype(float).values
    is_new_ball = ((fmt_s == "Test") & ((ov % 80) <= 20)).astype(float).values
    is_odi = (fmt_s == "ODI").astype(float).values
    is_test = (fmt_s == "Test").astype(float).values
    is_fem = (ch["gender"].astype(str) == "female").astype(float).values
    is_wk = ch["is_wk"].astype(bool).astype(float).values

    # Hawkeye pre-catch physics (NaN where unavailable — handled natively by HistGradientBoosting)
    n = len(ch)
    hw_wx = np.full(n, np.nan)
    hw_wy = np.full(n, np.nan)
    hw_dist = np.full(n, np.nan)
    hw_angle = np.full(n, np.nan)
    hw_zone = np.full(n, np.nan)
    hw_sc = np.full(n, np.nan)
    hw_st = np.full(n, np.nan)
    hw_pl = np.full(n, np.nan)
    hw_plen = np.full(n, np.nan)
    n_hw = 0
    if hw_df is not None and not hw_df.empty and {"innings", "over", "ball"}.issubset(ch.columns):
        j = ch[["match_id", "innings", "over", "ball"]].copy()
        j["match_id"] = j["match_id"].astype(str)
        j["innings"] = j["innings"].fillna(1).astype(int)
        j["over_num"] = j["over"].fillna(1).astype(int)
        j["ball_num"] = j["ball"].fillna(1).astype(int)
        jm = j.merge(hw_df, on=["match_id", "innings", "over_num", "ball_num"], how="left")
        wx = pd.to_numeric(jm["wagon_x"], errors="coerce")
        wy = pd.to_numeric(jm["wagon_y"], errors="coerce")
        vw = (wx > 0) & (wy > 0)
        hw_wx = np.where(vw, wx, np.nan)
        hw_wy = np.where(vw, wy, np.nan)
        hw_dist = np.where(vw, np.sqrt((wx - 180.0) ** 2 + (wy - 165.0) ** 2), np.nan)
        hw_angle = np.where(vw, np.arctan2(wy - 165.0, wx - 180.0), np.nan)
        hw_zone = np.where(vw, pd.to_numeric(jm["wagon_zone"], errors="coerce"), np.nan)
        hw_sc = pd.to_numeric(jm["shot_control"], errors="coerce").to_numpy(dtype=np.float64)
        for arr_name, col in (("st", "shot_type"), ("pl", "pitch_line"), ("plen", "pitch_length")):
            codes = jm[col].astype("category").cat.codes.astype(float).to_numpy()
            vals = np.where(jm[col].notna(), codes, np.nan)
            if arr_name == "st":
                hw_st = vals
            elif arr_name == "pl":
                hw_pl = vals
            else:
                hw_plen = vals
        n_hw = int((np.isfinite(hw_wx) | np.isfinite(hw_st)).sum())

    X = np.column_stack([
        diff_v3,
        is_odi, is_test, is_fem, is_wk,
        pos_slip, pos_close, pos_deep, pos_ring,
        is_spin, is_pp, is_death, is_new_ball,
        hw_wx, hw_wy, hw_dist, hw_angle, hw_zone, hw_sc, hw_st, hw_pl, hw_plen,
    ])
    y = ch["caught"].values.astype(int)
    groups = ch["match_id"].astype(str).values
    mono = [-1] + [0] * (X.shape[1] - 1)

    oof = np.zeros(n, dtype=np.float64)
    gkf = GroupKFold(n_splits=5)
    for tr, te in gkf.split(X, y, groups):
        gb = HistGradientBoostingClassifier(
            max_depth=4, learning_rate=0.05, max_iter=220, min_samples_leaf=60,
            monotonic_cst=mono, random_state=42,
        )
        gb.fit(X[tr], y[tr])
        oof[te] = gb.predict_proba(X[te])[:, 1]

    print(f"xCatch v3 5-fold OOF fitted across {n:,} chances (masked={n_masked:,}, hawkeye={n_hw:,}, mean C - xC = {(y - oof).mean():+.6f})")
    return oof, diff_v3


def compute_verbosity_multipliers(df: pd.DataFrame, match_verb: dict[str, tuple[int, float]]) -> tuple[dict[str, float], dict[str, float]]:
    """Compute clipped [0.65, 1.50] per-match commentary verbosity multipliers for ground saves & errors."""
    if not match_verb:
        return {}, {}
    vm = pd.DataFrame(
        [{"match_id": k, "n_balls": v[0], "avg_comm_chars": v[1]} for k, v in match_verb.items()]
    )
    med_chars = float(vm["avg_comm_chars"].median())
    ev_m = df.groupby("match_id", as_index=False).agg(
        sv_r=("exact_ground_runs", lambda s: s[df.loc[s.index, "d2_event"] == "boundary_save"].sum()),
        er_r=("exact_ground_runs", lambda s: (-s[df.loc[s.index, "d2_event"].isin(["misfield", "overthrow"])]).sum()),
    )
    vm = vm.merge(ev_m, on="match_id", how="left").fillna(0.0)
    vm["sv_rate"] = 1000.0 * vm["sv_r"] / vm["n_balls"].clip(lower=1)
    vm["er_rate"] = 1000.0 * vm["er_r"] / vm["n_balls"].clip(lower=1)
    x_log = np.log(vm["avg_comm_chars"].clip(lower=30.0) / max(30.0, med_chars))

    out_maps = {}
    for col, key in (("sv_rate", "save"), ("er_rate", "err")):
        a = float(vm[col].mean())
        b = float(np.cov(x_log, vm[col])[0, 1] / max(1e-9, np.var(x_log))) if len(vm) > 5 else 0.0
        mult = np.clip((a + b * x_log) / max(1e-6, a), 0.65, 1.50)
        out_maps[key] = dict(zip(vm["match_id"].astype(str), mult.astype(float)))
    return out_maps["save"], out_maps["err"]


def fit_and_export_ratings(
    df: pd.DataFrame,
    direct: pd.DataFrame,
    ex: pd.DataFrame,
    player_meta: dict,
    out_path: Path,
    comm_map: dict[str, str] | None = None,
    bowler_spin_map: dict[str, float] | None = None,
    match_exp_df: pd.DataFrame | None = None,
    out_match_raa: Path | None = None,
    hw_df: pd.DataFrame | None = None,
    match_verb: dict[str, tuple[int, float]] | None = None,
):
    """Fit xCatch v3 (OOF Hawkeye + Outcome-Masked + Verbosity Normalization + 3-Year Time Decay) and export SNAPPY parquets."""
    df = df.drop_duplicates(subset=["sha"], keep="last").reset_index(drop=True)
    df["match_id"] = df["match_id"].astype(str)
    chances = df[df["d2_event"].isin(["catch_taken", "dropped_catch", "half_chance"])].copy()
    chances["caught"] = (chances["d2_event"] == "catch_taken").astype(float)
    xc_oof, diff_v3 = fit_xcatch_v3(chances, comm_map or {}, bowler_spin_map or {}, hw_df=hw_df)
    chances["xcatch"] = xc_oof
    chances["diff_v3"] = diff_v3
    chances["c_minus_xc"] = chances["caught"] - chances["xcatch"]

    df["exact_ground_runs"] = 0.0
    m_save = df["d2_event"] == "boundary_save"
    m_err = df["d2_event"].isin(["misfield", "overthrow"])
    df.loc[m_save, "exact_ground_runs"] = df.loc[m_save, "d2_runs"].map(RUNS_MAP).fillna(1.5).clip(lower=0.5)
    df.loc[m_err, "exact_ground_runs"] = df.loc[m_err, "d2_runs"].map(RUNS_MAP).fillna(-1.0).clip(upper=-0.5)

    # Commentary-verbosity normalization on ground fielding runs (removes 2.2x IPL/WC verbosity inflation)
    sv_mult, er_mult = compute_verbosity_multipliers(df, match_verb or {})
    df["ground_runs_norm"] = df["exact_ground_runs"].copy()
    if sv_mult:
        df.loc[m_save, "ground_runs_norm"] = df.loc[m_save, "exact_ground_runs"] / df.loc[m_save, "match_id"].map(sv_mult).fillna(1.0)
    if er_mult:
        df.loc[m_err, "ground_runs_norm"] = df.loc[m_err, "exact_ground_runs"] / df.loc[m_err, "match_id"].map(er_mult).fillna(1.0)

    df = df.merge(chances[["sha", "caught", "xcatch", "c_minus_xc", "diff_v3"]], on="sha", how="left")

    # Build per-match player fielding RAA (used BOTH for bouncer v3 field_rating AND 3-year time-decayed standalone ratings!)
    m_final = None
    if match_exp_df is not None and not match_exp_df.empty:
        dm = df.copy()
        dm["lam"] = dm["format"].map(LAMBDA_FMT).fillna(15.0)
        dm["xcatch_raa"] = dm["c_minus_xc"].fillna(0.0) * 0.70 * dm["lam"]
        dm["mst_raa"] = np.where(dm["d2_event"] == "missed_stumping", -0.60 * dm["lam"], 0.0)
        dm["is_c"] = (dm["d2_event"] == "catch_taken").astype(int)
        m_ev = dm.groupby(["match_id", "player_id", "format", "gender"], as_index=False).agg(
            catches=("is_c", "sum"),
            xcatch_raa=("xcatch_raa", "sum"),
            mst_raa=("mst_raa", "sum"),
            ground_runs=("ground_runs_norm", "sum"),
        )
        if not direct.empty:
            dd = direct.copy()
            dd["match_id"] = dd["match_id"].astype(str)
            dd["lam"] = dd["format"].map(LAMBDA_FMT).fillna(15.0)
            dd["st_raa"] = np.where(dd["event_type"] == "stumping", 0.30 * dd["lam"], 0.0)
            dd["ro_raa"] = np.where(dd["event_type"] == "run_out", 0.50 * dd["lam"] * dd["credit_weight"], 0.0)
            m_dir = dd.groupby(["match_id", "player_id", "format", "gender"], as_index=False).agg(
                st_raa=("st_raa", "sum"), ro_raa=("ro_raa", "sum")
            )
        else:
            m_dir = pd.DataFrame(columns=["match_id", "player_id", "format", "gender", "st_raa", "ro_raa"])

        m_out = match_exp_df.copy()
        m_out["match_id"] = m_out["match_id"].astype(str)
        m_out = m_out.merge(m_ev, on=["match_id", "player_id", "format", "gender"], how="left").merge(
            m_dir, on=["match_id", "player_id", "format", "gender"], how="left"
        )
        for c in ("catches", "xcatch_raa", "mst_raa", "ground_runs", "st_raa", "ro_raa"):
            m_out[c] = m_out[c].fillna(0.0)

        m_parts = []
        for (fmt, gnd, wk), grp in m_out.groupby(["format", "gender", "is_wk"]):
            g = grp.copy()
            lam = LAMBDA_FMT.get(fmt, 15.0)
            tb = max(1.0, float(g["balls"].sum()))
            raw_g = g["ground_runs"] + g["ro_raa"]
            g_ctr = raw_g - g["balls"] * (float(raw_g.sum()) / tb)
            if wk:
                byes_ctr = (g["balls"] * (float(g["byes"].sum()) / tb)) - g["byes"]
                raw_c = g["xcatch_raa"] + g["st_raa"] + g["mst_raa"]
                c_ctr = raw_c - g["balls"] * (float(raw_c.sum()) / tb)
            else:
                byes_ctr = 0.0
                avg_c = float(g["catches"].sum()) / tb
                range_raa = (g["catches"] - g["balls"] * avg_c) * (0.12 * lam)
                c_ctr = g["xcatch_raa"] + range_raa
            g["xcatch_raa_m"] = g["xcatch_raa"]
            g["ground_raa_m"] = g_ctr
            g["field_raa_xcatch"] = (c_ctr + g_ctr + byes_ctr).round(4)
            m_parts.append(g)

        m_final = pd.concat(m_parts, ignore_index=True)
        if out_match_raa is not None:
            m_export = m_final[["match_id", "player_id", "format", "gender", "is_wk", "field_raa_xcatch"]].copy()
            m_export["format"] = m_export["format"].replace({"Test": "TEST"})
            out_match_raa.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.Table.from_pandas(m_export, preserve_index=False), out_match_raa, compression="snappy")
            print(f"Wrote {out_match_raa} ({len(m_export):,} player-matches, {out_match_raa.stat().st_size/1024:.1f} KB, SNAPPY)")

    boards = []
    pools = [
        ("T20", "male", "outfield", 3), ("ODI", "male", "outfield", 3), ("Test", "male", "outfield", 3),
        ("T20", "female", "outfield", 3), ("ODI", "female", "outfield", 3),
        ("T20", "male", "keeper", 3), ("ODI", "male", "keeper", 3), ("Test", "male", "keeper", 3),
        ("T20", "female", "keeper", 3),
    ]
    for fmt, gnd, role, minm in pools:
        d_sub = df[(df["format"] == fmt) & (df["gender"] == gnd)].copy()
        dir_sub = direct[(direct["format"] == fmt) & (direct["gender"] == gnd)].copy()
        x_sub = ex[(ex["format"] == fmt) & (ex["gender"] == gnd)].copy()
        if x_sub.empty:
            continue

        x_sub["wk_share"] = x_sub["keeper_matches"] / x_sub["rich_matches"].clip(lower=1)
        if role == "outfield":
            x_sub = x_sub[x_sub["wk_share"] < 0.30].copy()
            d_sub = d_sub[~d_sub["is_wk"]].copy()
            dir_sub = dir_sub[~dir_sub["is_keeper_event"]].copy()
            balls_col, matches_col = "rich_balls", "rich_matches"
        else:
            x_sub = x_sub[x_sub["keeper_matches"] >= minm].copy()
            d_sub = d_sub[d_sub["is_wk"]].copy()
            dir_sub = dir_sub[dir_sub["is_keeper_event"]].copy()
            balls_col, matches_col = "keeper_balls", "keeper_matches"

        if x_sub.empty:
            continue

        lam = LAMBDA_FMT.get(fmt, 15.0)
        d_sub["xcatch_raa"] = d_sub["c_minus_xc"].fillna(0.0) * 0.70 * lam
        d_sub["mst_raa"] = np.where(d_sub["d2_event"] == "missed_stumping", -0.60 * lam, 0.0)
        d_sub["is_c"] = (d_sub["d2_event"] == "catch_taken").astype(int)
        d_sub["is_d"] = (d_sub["d2_event"] == "dropped_catch").astype(int)
        d_sub["is_hc"] = (d_sub["d2_event"] == "half_chance").astype(int)
        d_sub["is_screamer"] = ((d_sub["d2_event"] == "catch_taken") & (d_sub["d2_diff"] >= 1.8)).astype(int)
        d_sub["is_dolly_drop"] = ((d_sub["d2_event"] == "dropped_catch") & (d_sub["d2_diff"] <= 0.5)).astype(int)
        d_sub["is_sv"] = (d_sub["d2_event"] == "boundary_save").astype(int)
        d_sub["is_mf"] = (d_sub["d2_event"] == "misfield").astype(int)
        d_sub["is_ov"] = (d_sub["d2_event"] == "overthrow").astype(int)
        d_sub["is_mst"] = (d_sub["d2_event"] == "missed_stumping").astype(int)
        d_sub["save_runs"] = np.where(d_sub["d2_event"] == "boundary_save", d_sub["exact_ground_runs"], 0.0)
        d_sub["err_runs"] = np.where(d_sub["d2_event"].isin(["misfield", "overthrow"]), d_sub["exact_ground_runs"], 0.0)

        agg = d_sub.groupby("player_id", as_index=False).agg(
            catches=("is_c", "sum"), drops=("is_d", "sum"), half_chances=("is_hc", "sum"),
            xcatch_sum=("xcatch", "sum"), c_minus_xc=("c_minus_xc", "sum"),
            avg_diff=("d2_diff", lambda s: s[d_sub.loc[s.index, "xcatch"].notna()].mean() if d_sub.loc[s.index, "xcatch"].notna().any() else np.nan),
            screamers=("is_screamer", "sum"), dolly_drops=("is_dolly_drop", "sum"),
            saves=("is_sv", "sum"), misfields=("is_mf", "sum"), overthrows=("is_ov", "sum"), missed_st=("is_mst", "sum"),
            save_runs=("save_runs", "sum"), err_runs=("err_runs", "sum"), exact_ground_runs=("exact_ground_runs", "sum"),
            xcatch_raa=("xcatch_raa", "sum"), mst_raa=("mst_raa", "sum"),
        )

        if not dir_sub.empty:
            dir_sub["st_cnt"] = (dir_sub["event_type"] == "stumping").astype(int)
            dir_sub["ro_cnt"] = np.where(dir_sub["event_type"] == "run_out", dir_sub["credit_weight"], 0.0)
            dir_sub["st_raa"] = np.where(dir_sub["event_type"] == "stumping", 0.30 * lam, 0.0)
            dir_sub["ro_raa"] = np.where(dir_sub["event_type"] == "run_out", 0.50 * lam * dir_sub["credit_weight"], 0.0)
            dagg = dir_sub.groupby("player_id", as_index=False).agg(
                stumpings=("st_cnt", "sum"), run_outs=("ro_cnt", "sum"), st_raa=("st_raa", "sum"), ro_raa=("ro_raa", "sum")
            )
        else:
            dagg = pd.DataFrame(columns=["player_id", "stumpings", "run_outs", "st_raa", "ro_raa"])

        out = x_sub.merge(agg, on="player_id", how="left").merge(dagg, on="player_id", how="left")
        for c in out.columns:
            if c not in ("player_id", "player_name", "format", "gender", "last_match_date", "avg_diff"):
                out[c] = out[c].fillna(0.0)

        tot_b = max(1, out[balls_col].sum())
        out["raw_ground_total"] = out["exact_ground_runs"] + out["ro_raa"]
        out["ground_raa_ctr"] = out["raw_ground_total"] - out[balls_col] * (out["raw_ground_total"].sum() / tot_b)

        if role == "keeper":
            avg_byes = out["keeper_byes"].sum() / tot_b
            out["byes_raa"] = (out[balls_col] * avg_byes) - out["keeper_byes"]
            raw_wk = out["xcatch_raa"] + out["st_raa"] + out["mst_raa"]
            out["catch_raa_ctr"] = raw_wk - out[balls_col] * (raw_wk.sum() / tot_b)
        else:
            out["byes_raa"] = 0.0
            avg_c = out["catches"].sum() / tot_b
            out["range_raa"] = (out["catches"] - out[balls_col] * avg_c) * (0.12 * lam)
            out["catch_raa_ctr"] = out["xcatch_raa"] + out["range_raa"]

        out["total_raa"] = out["catch_raa_ctr"] + out["ground_raa_ctr"] + out["byes_raa"]
        k_b = 6000.0 if fmt == "T20" else (10000.0 if fmt == "ODI" else 15000.0)
        bpm = 115.0 if fmt == "T20" else (280.0 if fmt == "ODI" else 650.0)

        # 3-year exponential time decay (1095d T20 / 1460d ODI / 1825d Test) for skill/match
        # Active players decay to format's latest date; retired legends decay to their final match
        if m_final is not None and not m_final.empty:
            wk_bool = role == "keeper"
            mf = m_final[(m_final["format"] == fmt) & (m_final["gender"] == gnd) & (m_final["is_wk"] == wk_bool)].copy()
            if not mf.empty:
                mf["dt"] = pd.to_datetime(mf["match_date"], errors="coerce")
                fmt_max_dt = mf["dt"].max()
                p_last = mf.groupby("player_id")["dt"].transform("max")
                ref_dt = pd.Series(np.where(p_last >= pd.Timestamp("2024-01-01"), fmt_max_dt, p_last), index=mf.index)
                age_days = (ref_dt - mf["dt"]).dt.days.fillna(0.0).clip(lower=0.0)
                hl_days = DECAY_DAYS_FMT.get(fmt, 1095.0)
                mf["w"] = np.exp(-np.log(2.0) * age_days / hl_days)
                mf["w_tot"] = mf["w"] * mf["field_raa_xcatch"]
                mf["w_xc"] = mf["w"] * mf["xcatch_raa_m"]
                mf["w_gr"] = mf["w"] * mf["ground_raa_m"]
                mf["w_b"] = mf["w"] * mf["balls"]
                dec = mf.groupby("player_id", as_index=False).agg(
                    w_tot=("w_tot", "sum"), w_xc=("w_xc", "sum"), w_gr=("w_gr", "sum"), w_b=("w_b", "sum")
                )
                out = out.merge(dec, on="player_id", how="left")
                out["w_b"] = out["w_b"].fillna(out[balls_col])
                out["w_tot"] = out["w_tot"].fillna(out["total_raa"])
                out["w_xc"] = out["w_xc"].fillna(out["xcatch_raa"])
                out["w_gr"] = out["w_gr"].fillna(out["ground_raa_ctr"])
                out["skill_per_match"] = (out["w_tot"] / (out["w_b"] + k_b)) * bpm
                out["xcatch_per_match"] = (out["w_xc"] / (out["w_b"] + k_b)) * bpm
                out["ground_per_match"] = (out["w_gr"] / (out["w_b"] + k_b)) * bpm
            else:
                out["skill_per_match"] = (out["total_raa"] / (out[balls_col] + k_b)) * bpm
                out["xcatch_per_match"] = (out["xcatch_raa"] / (out[balls_col] + k_b)) * bpm
                out["ground_per_match"] = (out["ground_raa_ctr"] / (out[balls_col] + k_b)) * bpm
        else:
            out["skill_per_match"] = (out["total_raa"] / (out[balls_col] + k_b)) * bpm
            out["xcatch_per_match"] = (out["xcatch_raa"] / (out[balls_col] + k_b)) * bpm
            out["ground_per_match"] = (out["ground_raa_ctr"] / (out[balls_col] + k_b)) * bpm
        out["catch_pct"] = np.where((out["catches"] + out["drops"]) > 0, 100.0 * out["catches"] / (out["catches"] + out["drops"]), np.nan)
        out["role"] = role
        out["format"] = "TEST" if fmt == "Test" else fmt
        out["gender"] = gnd
        boards.append(out[out[matches_col] >= minm])

    comb = pd.concat(boards, ignore_index=True)
    comb["player_id"] = comb["player_id"].astype(str)
    comb["display_name"] = comb["player_id"].map(lambda pid: player_meta.get(pid, (None, None, ""))[0]).fillna(comb["player_name"]).astype(str)
    comb["full_name"] = comb["player_id"].map(lambda pid: player_meta.get(pid, (None, None, ""))[1]).fillna(comb["display_name"]).astype(str)
    comb["country"] = comb["player_id"].map(lambda pid: player_meta.get(pid, (None, None, ""))[2]).fillna("").astype(str)
    comb["last_match_date"] = comb["last_match_date"].fillna("").astype(str).str.slice(0, 10)
    comb["is_active"] = comb["last_match_date"] >= "2024-01-01"

    final = pd.DataFrame({
        "player_id": comb["player_id"].astype(str),
        "player_name": comb["display_name"].astype(str),
        "full_name": comb["full_name"].astype(str),
        "country": comb["country"].astype(str),
        "format": comb["format"].astype(str),
        "gender": comb["gender"].astype(str),
        "role": comb["role"].astype(str),
        "is_active": comb["is_active"].astype(bool),
        "last_match_date": comb["last_match_date"].astype(str),
        "matches": comb["rich_matches"].fillna(0).round().astype("int32"),
        "balls": comb["rich_balls"].fillna(0).round().astype("int32"),
        "keeper_matches": comb["keeper_matches"].fillna(0).round().astype("int32"),
        "catches": comb["catches"].fillna(0).round().astype("int32"),
        "drops": comb["drops"].fillna(0).round().astype("int32"),
        "half_chances": comb["half_chances"].fillna(0).round().astype("int32"),
        "xcatch_sum": comb["xcatch_sum"].fillna(0.0).round(2).astype("float64"),
        "c_minus_xc": comb["c_minus_xc"].fillna(0.0).round(2).astype("float64"),
        "avg_diff": comb["avg_diff"].round(2).astype("float64"),
        "catch_pct": comb["catch_pct"].round(1).astype("float64"),
        "screamers": comb["screamers"].fillna(0).round().astype("int32"),
        "dolly_drops": comb["dolly_drops"].fillna(0).round().astype("int32"),
        "saves": comb["saves"].fillna(0).round().astype("int32"),
        "misfields": comb["misfields"].fillna(0).round().astype("int32"),
        "overthrows": comb["overthrows"].fillna(0).round().astype("int32"),
        "save_runs": comb["save_runs"].fillna(0.0).round(1).astype("float64"),
        "err_runs": comb["err_runs"].fillna(0.0).round(1).astype("float64"),
        "exact_ground_runs": comb["exact_ground_runs"].fillna(0.0).round(1).astype("float64"),
        "run_outs": comb["run_outs"].fillna(0.0).round(1).astype("float64"),
        "stumpings": comb["stumpings"].fillna(0).round().astype("int32"),
        "missed_st": comb["missed_st"].fillna(0).round().astype("int32"),
        "byes_raa": comb["byes_raa"].fillna(0.0).round(1).astype("float64"),
        "total_raa": comb["total_raa"].fillna(0.0).round(1).astype("float64"),
        "skill_per_match": comb["skill_per_match"].fillna(0.0).round(3).astype("float64"),
        "xcatch_per_match": comb["xcatch_per_match"].fillna(0.0).round(3).astype("float64"),
        "ground_per_match": comb["ground_per_match"].fillna(0.0).round(3).astype("float64"),
    }).sort_values(["format", "gender", "role", "skill_per_match"], ascending=[True, True, True, False]).reset_index(drop=True)

    out_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(final, preserve_index=False), out_path, compression="snappy")
    print(f"Wrote {out_path} ({len(final):,} rows, {out_path.stat().st_size/1024:.1f} KB, SNAPPY)")


def main():
    ap = argparse.ArgumentParser(description="Build calibrated cricket xCatch v3 + Exact Ground Runs ratings")
    ap.add_argument("--espn-dir", default="espn_playbyplay/combined", help="Dir with espn_balls_*.parquet")
    ap.add_argument("--unified-db", default="espn_playbyplay/unified_cricinfo.duckdb", help="Optional unified_cricinfo.duckdb for enriched country/names + Hawkeye")
    ap.add_argument("--hawkeye-dir", default="", help="Optional dir with cricinfo_balls_*.parquet when unified_db is absent")
    ap.add_argument("--d2-cache", default="espn_playbyplay/combined/cricinfo_fielding_d2_scored.parquet", help="SHA-256 cached Decision-2 scored events parquet")
    ap.add_argument("--masked-cache", default="espn_playbyplay/combined/cricinfo_fielding_d2_masked.parquet", help="SHA-256 cached outcome-masked difficulty scores parquet")
    ap.add_argument("--out-ratings", default="blog/fielding-ratings.parquet", help="Output SNAPPY parquet for R2 / inthegame.blog")
    ap.add_argument("--out-match-raa", default="", help="Optional per-match fielding RAA SNAPPY parquet for bouncer v3 field_rating")
    ap.add_argument("--score-new", action="store_true", help="Score unseen balls via gemini-decision-2 (requires GEMINI_API_KEY)")
    ap.add_argument("--max-spend-usd", type=float, default=2.0, help="Hard USD spend guardrail for incremental Decision-2 calls")
    args = ap.parse_args()

    t0 = time.time()
    espn_dir = Path(args.espn_dir)
    udb = Path(args.unified_db) if args.unified_db else None
    hw_dir = Path(args.hawkeye_dir) if args.hawkeye_dir else None
    cache_pq = Path(args.d2_cache)
    masked_pq = Path(args.masked_cache) if args.masked_cache else None

    cands, direct, exp, match_exp, pmeta, bspin, match_verb, _ = extract_from_espn(espn_dir, udb)
    print(f"Extracted {len(cands):,} candidate events, {len(direct):,} direct stumping/RO, {len(exp):,} player exposures in {time.time() - t0:.1f}s")

    cached = pd.read_parquet(cache_pq) if cache_pq.exists() else pd.DataFrame()
    seen_shas = set(cached["sha"].astype(str)) if not cached.empty else set()
    unseen = cands[~cands["sha"].isin(seen_shas)].copy()
    print(f"Cache hit: {len(cands) - len(unseen):,} | Unseen: {len(unseen):,}")

    if args.score_new and not unseen.empty:
        new_scored = score_new_with_decision2(unseen, max_spend_usd=args.max_spend_usd)
        if not new_scored.empty:
            cached = pd.concat([cached, new_scored], ignore_index=True).drop_duplicates("sha", keep="last")
            cache_pq.parent.mkdir(parents=True, exist_ok=True)
            cached.to_parquet(cache_pq, compression="snappy", index=False)
            print(f"Updated cache {cache_pq} ({len(cached):,} rows)")

    if cached.empty:
        raise RuntimeError("No Decision-2 scored cache available. Download cricinfo_fielding_d2_scored.parquet or run with --score-new.")

    # Attach outcome-blind commentary snippet, innings, over, ball, and bowler_name by sha for xCatch v3
    cands_meta = cands.drop_duplicates("sha", keep="first")[["sha", "comm", "innings", "over", "ball", "bowler_name"]]
    comm_map = dict(zip(cands_meta["sha"], cands_meta["comm"]))
    cached = cached.merge(cands_meta[["sha", "innings", "over", "ball", "bowler_name"]], on="sha", how="left", suffixes=("", "_c"))
    for c in ("innings", "over", "ball", "bowler_name"):
        if f"{c}_c" in cached.columns:
            cached[c] = cached[c].fillna(cached[f"{c}_c"])
            cached.drop(columns=[f"{c}_c"], inplace=True)

    # Merge outcome-masked difficulty scores and incrementally top up any new catching chances when --score-new is set
    msk = pd.read_parquet(masked_pq).drop_duplicates("sha", keep="last") if (masked_pq is not None and masked_pq.exists()) else pd.DataFrame(columns=["sha", "d2_diff_masked"])
    if args.score_new and masked_pq is not None:
        ch_mask = cached["d2_event"].isin(["catch_taken", "dropped_catch", "half_chance"])
        seen_masked = set(msk["sha"].astype(str)) if not msk.empty else set()
        need_mask = cached[ch_mask & (~cached["sha"].astype(str).isin(seen_masked))].copy()
        need_mask["comm"] = need_mask["sha"].map(comm_map).fillna("")
        need_mask = need_mask[need_mask["comm"].str.len() > 0].drop_duplicates("sha", keep="first")
        if not need_mask.empty:
            new_msk = score_new_masked_with_decision2(need_mask, max_spend_usd=args.max_spend_usd)
            if not new_msk.empty:
                msk = pd.concat([msk, new_msk], ignore_index=True).drop_duplicates("sha", keep="last")
                masked_pq.parent.mkdir(parents=True, exist_ok=True)
                msk.to_parquet(masked_pq, compression="snappy", index=False)
                print(f"Updated masked cache {masked_pq} ({len(msk):,} rows)")

    if not msk.empty and "d2_diff_masked" in msk.columns:
        cached = cached.drop(columns=["d2_diff_masked"], errors="ignore").merge(
            msk[["sha", "d2_diff_masked"]], on="sha", how="left"
        )
        print(f"Merged outcome-masked scores: {cached['d2_diff_masked'].notna().sum():,} rows")

    hw_df = load_hawkeye_physics(udb, hw_dir)
    if not hw_df.empty:
        print(f"Loaded Hawkeye pre-catch physics: {len(hw_df):,} balls")

    out_m = Path(args.out_match_raa) if args.out_match_raa else None
    fit_and_export_ratings(
        cached, direct, exp, pmeta, Path(args.out_ratings),
        comm_map=comm_map, bowler_spin_map=bspin, match_exp_df=match_exp, out_match_raa=out_m,
        hw_df=hw_df, match_verb=match_verb,
    )


if __name__ == "__main__":
    main()
