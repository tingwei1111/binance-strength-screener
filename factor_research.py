"""V2.16 read-only diagnostics for the original, scheduled Top 50.

Scores are from the original closed bar. The opening quote is a research
reference, not a claim the subsequent ranking could have traded at that instant.
"""
from __future__ import annotations

from collections import Counter, defaultdict, deque
from datetime import datetime, timedelta, timezone
from itertools import combinations, groupby
import math
import sqlite3
from statistics import fmean
from typing import Sequence

from research_store import FIVE_MINUTE_MS, HORIZONS


MODEL = "net-factor-v1"
OPTIONAL = ("volume_acceleration", "atr_compression", "breakout_quality", "cost_efficiency")
DERIVATIVES = ("oi_change_24h_pct", "funding_24h_bps")
LAGGED = tuple("lagged_" + name for name in DERIVATIVES)
CORE_FACTORS = ("alpha_raw_pct", "shadow_cvd", *LAGGED, *OPTIONAL)
FACTORS = ("strength", "strength_cvd", "old_volume", "shadow_cvd", "alpha_raw_pct",
           "trend_raw_pct", "beta_to_btc", *OPTIONAL, *DERIVATIVES, *LAGGED)
COHORT = ("strategy_version", "strategy_config_hash", "regime", "execution_model_version",
          "cost_model", "fee_bps", "horizon")

# Choose the run before looking for outcomes. A successful rerun must not replace
# a missing quote or a partial original slate. Never use future snapshots as OI.
_QUERY = """
WITH first_runs AS (
    SELECT *, row_number() OVER (
        PARTITION BY julianday(signal_bar_close_utc), strategy_version, strategy_config_hash
        ORDER BY julianday(generated_utc), generated_utc, run_id
    ) AS seq
    FROM signal_runs WHERE run_type = 'scheduled'
)
SELECT r.run_id, r.signal_bar_close_utc, r.ranked_symbols, r.strategy_version,
       r.strategy_config_hash, r.regime, r.generated_utc, r.recorded_utc, {optional},
       s.symbol, s.strength_rank, s.strength_score AS strength,
       s.old_vol_score AS old_volume, s.shadow_cvd_score AS shadow_cvd,
       s.alpha_raw_pct, s.trend_raw_pct, s.beta_to_btc,
       s.execution_model_version, s.open_quote_time_utc, s.simulated_entry_price,
       o.horizon, o.horizon_bars, o.fee_bps, o.cost_model, o.entry_time_utc,
       o.exit_time_utc, o.resolved_utc, o.net_return_pct, o.entry_price, o.quote_time_utc,
       o.execution_model_version AS outcome_model,
       d.observed_utc, d.oi_change_24h_pct, d.funding_24h_bps
FROM first_runs r
LEFT JOIN signals s ON s.run_id = r.run_id AND s.strength_rank BETWEEN 1 AND 50
LEFT JOIN signal_outcomes o ON o.run_id = s.run_id AND o.symbol = s.symbol
LEFT JOIN derivative_snapshots d ON d.run_id = s.run_id AND d.symbol = s.symbol
    AND d.data_complete = 1
WHERE r.seq = 1
ORDER BY julianday(r.signal_bar_close_utc), r.run_id, s.strength_rank, s.symbol, o.horizon
"""


def _average_ranks(values: Sequence[float]) -> list[float]:
    """Return 1-based average ranks, including deterministic tie handling."""
    order = sorted(range(len(values)), key=lambda index: values[index])
    ranks = [0.0] * len(values)
    start = 0
    while start < len(order):
        end = start + 1
        while end < len(order) and values[order[end]] == values[order[start]]:
            end += 1
        average = (start + 1 + end) / 2.0
        for index in order[start:end]:
            ranks[index] = average
        start = end
    return ranks


def _pearson(left: Sequence[float], right: Sequence[float]) -> float | None:
    if len(left) != len(right) or len(left) < 3:
        return None
    left_mean = fmean(left)
    right_mean = fmean(right)
    numerator = sum((x - left_mean) * (y - right_mean) for x, y in zip(left, right))
    denominator = math.sqrt(
        sum((x - left_mean) ** 2 for x in left)
        * sum((y - right_mean) ** 2 for y in right)
    )
    return None if denominator <= 0 else numerator / denominator


def spearman(left: Sequence[float], right: Sequence[float]) -> float | None:
    return _pearson(_average_ranks(left), _average_ranks(right))


def _query(cursor):
    columns = {r["name"] for r in cursor.execute("PRAGMA table_info(signals)")}
    fields = [f"s.{k}" if k in columns else f"NULL AS {k}" for k in OPTIONAL]
    return _QUERY.format(optional=", ".join(fields))


def _known(value):
    return isinstance(value, str) and value.strip().lower() not in {"", "unknown", "legacy", "none", "n/a"}


def _number(value):
    return isinstance(value, (int, float)) and math.isfinite(value)


def _time(value):
    try:
        dt = datetime.fromisoformat(value)
        if dt.tzinfo is not None:
            return dt.astimezone(timezone.utc)
    except (ValueError, TypeError, OverflowError):
        pass
    return None


def _quoted(row):
    closed, quoted = _time(row["signal_bar_close_utc"]), _time(row["open_quote_time_utc"])
    price = row["simulated_entry_price"]
    return bool(closed and quoted and closed <= quoted and _number(price) and price > 0)


def _valid(row):
    h = row["horizon"]
    if h not in HORIZONS or row["horizon_bars"] != HORIZONS[h] or not _quoted(row):
        return False
    quoted = _time(row["open_quote_time_utc"])
    entry, exit_at = _time(row["entry_time_utc"]), _time(row["exit_time_utc"])
    resolved = _time(row["resolved_utc"])
    if not entry or not exit_at or not resolved or resolved < exit_at:
        return False
    if entry != quoted.replace(microsecond=quoted.microsecond // 1000 * 1000):
        return False
    # research_store labels start with the five-minute bar containing the quote.
    end_ms = (round(entry.timestamp() * 1000) // FIVE_MINUTE_MS + HORIZONS[h]) * FIVE_MINUTE_MS
    return bool(
        exit_at == datetime.fromtimestamp((end_ms - 1) / 1000, timezone.utc)
        and (row["quote_time_utc"] is None or quoted == _time(row["quote_time_utc"]))
        and _known(row["execution_model_version"]) and row["execution_model_version"] == row["outcome_model"]
        and _known(row["cost_model"]) and _number(row["fee_bps"]) and row["fee_bps"] >= 0
        and row["entry_price"] == row["simulated_entry_price"] and _number(row["net_return_pct"])
    )


def _tail(scores, returns, size, *, top):
    """Equal fractional inclusion at a tied boundary, independent of symbol order."""
    cutoff = sorted(scores, reverse=top)[size - 1]
    certain = [y for x, y in zip(scores, returns) if (x > cutoff if top else x < cutoff)]
    tied = [y for x, y in zip(scores, returns) if x == cutoff]
    return (math.fsum(certain) + (size - len(certain)) * fmean(tied)) / size


def _snapshots(rows, history, close, recorded):
    """Same-run pre-quote diagnostics and strictly prior, already recorded data."""
    earliest = close - timedelta(hours=8)
    while history and history[0][0] < earliest:
        history.popleft()
    prior = {}
    for previous, known_at, snapshots in history:
        if earliest <= previous < close and known_at <= close:
            prior.update(snapshots)
    current, for_next = {}, {}
    for row in rows:
        observed = _time(row["observed_utc"])
        if not observed or not close <= observed <= recorded:
            continue
        symbol = row["symbol"]
        if symbol not in for_next or observed > for_next[symbol][0]:
            for_next[symbol] = (observed, tuple(row[name] for name in DERIVATIVES))
        quote = _time(row["open_quote_time_utc"])
        if quote and observed <= quote and (symbol not in current or observed > current[symbol][0]):
            current[symbol] = (observed, tuple(row[name] for name in DERIVATIVES))
    history.append((close, recorded, for_next))
    result = {}
    for names, snapshots in ((DERIVATIVES, current), (LAGGED, prior)):
        for symbol, (_, values) in snapshots.items():
            result.setdefault(symbol, {}).update(zip(names, values))
    return result


def _correlations(rows, snapshots):
    """Score overlap on the same names, computed once per eligible run."""
    values = {}
    for name in CORE_FACTORS:
        column = {}
        for row in rows:
            symbol = row["symbol"]
            value = snapshots.get(symbol, {}).get(name) if name in LAGGED else row[name]
            if _number(value):
                column[symbol] = value
        if name in LAGGED or len(column) == len(rows):
            values[name] = column
    results = {}
    for a, b in combinations(values, 2):
        names = sorted(values[a].keys() & values[b].keys())
        if len(names) < 3:
            continue
        rho = spearman([values[a][s] for s in names], [values[b][s] for s in names])
        if rho is not None:
            results[(a, b)] = {"rho": rho, "absolute_rho": abs(rho), "names": len(names)}
    return results


def _section(rows, snapshots):
    scores = defaultdict(list)
    returns = defaultdict(list)
    for row in rows:
        for name in FACTORS:
            if name == "strength_cvd":
                if not all(_number(row[k]) for k in ("strength", "old_volume", "shadow_cvd")):
                    continue
                value = row["strength"] + .15 * (row["shadow_cvd"] - row["old_volume"])
            elif name in DERIVATIVES or name in LAGGED:
                value = snapshots.get(row["symbol"], {}).get(name)
            else:
                value = row[name]
            if _number(value):
                scores[name].append(value)
                returns[name].append(row["net_return_pct"])

    factors = {}
    for name, xs in scores.items():
        # Only lagged diagnostics use a subset, defined by previous Top 50 membership.
        if len(xs) < 3 or (name not in LAGGED and len(xs) != len(rows)) or min(xs) == max(xs):
            continue
        values = returns[name]
        result = {"ic": spearman(xs, values), "names": len(xs)}
        if len(xs) >= 20:
            top = _tail(xs, values, 10, top=True)
            bottom = _tail(xs, values, 10, top=False)
            result.update(top_net_pct=top, bottom_net_pct=bottom, spread_pct=top - bottom)
        factors[name] = result

    paired = {}
    for base, candidate, prefix in (("strength", "strength_cvd", ""),
                                     ("old_volume", "shadow_cvd", "volume_")):
        if base in factors and candidate in factors:
            paired[prefix + "score_correlation"] = spearman(scores[base], scores[candidate])
            for field, delta in (("ic", "ic_delta"), ("top_net_pct", "top_delta_pct")):
                a, b = factors[base].get(field), factors[candidate].get(field)
                if a is not None and b is not None:
                    paired[prefix + delta] = b - a
    return factors, paired


def _means(records, fields):
    result = {}
    for field in fields:
        values = [x[field] for x in records if x.get(field) is not None]
        result[field + "_runs"] = len(values)
        result["mean_" + field] = fmean(values) if values else None
        if field in ("ic", "ic_delta", "top_delta_pct"):
            result["positive_" + field + "_ratio"] = (
                sum(x > 0 for x in values) / len(values) if values else None)
    return result


def _summarize(cohort, runs):
    item = dict(zip(COHORT, cohort))
    item["runs"] = len(runs)
    item["factors"] = {
        name: _means([f.get(name, {}) for f, _, _ in runs],
                     ("ic", "top_net_pct", "bottom_net_pct", "spread_pct", "names"))
        for name in FACTORS
    }
    item["paired"] = _means([pair for _, pair, _ in runs],
                            ("ic_delta", "top_delta_pct", "score_correlation",
                             "volume_ic_delta", "volume_top_delta_pct", "volume_score_correlation"))
    observations = defaultdict(list)
    for _, _, matrix in runs:
        for pair, values in matrix.items():
            observations[pair].append(values)
    item["factor_correlations"] = [
        dict(left=a, right=b, **_means(observations[(a, b)], ("rho", "absolute_rho", "names")))
        for a, b in sorted(observations)
    ]
    return item


def build_factor_report(connection: sqlite3.Connection, *, now: datetime | None = None) -> dict:
    """One SQLite statement gives every cohort the same ledger snapshot."""
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError("TIMEZONE_REQUIRED")
    as_of_ms = int(now.timestamp() * 1000)
    cursor = connection.cursor()
    cursor.row_factory = sqlite3.Row
    groups = defaultdict(list)
    histories = defaultdict(deque)
    skips = Counter()
    coverage = dict(runs=0, original_top50=0, quoted=0, quotes_before_generation=0,
                    pending_runs=dict.fromkeys(HORIZONS, 0),
                    valid_labels=dict.fromkeys(HORIZONS, 0), complete_runs=dict.fromkeys(HORIZONS, 0))
    for _, run in groupby(cursor.execute(_query(cursor)), key=lambda x: x["run_id"]):
        rows = list(run)
        expected = min(50, max(0, rows[0]["ranked_symbols"]))
        coverage["runs"] += 1
        coverage["original_top50"] += expected
        slate = {row["symbol"]: row for row in rows if row["symbol"] is not None}
        quoted = [r for r in slate.values() if _quoted(r)]
        coverage["quoted"] += len(quoted)
        generated = _time(rows[0]["generated_utc"])
        if generated:
            coverage["quotes_before_generation"] += sum(_time(r["open_quote_time_utc"]) < generated for r in quoted)
        closed = _time(rows[0]["signal_bar_close_utc"])
        recorded = _time(rows[0]["recorded_utc"])
        identity = rows[0]["strategy_version"], rows[0]["strategy_config_hash"]
        if not all(_known(k) for k in (*identity, rows[0]["regime"])):
            skips["unknown_cohort"] += len(HORIZONS)
            continue
        if not closed or not generated or not recorded or not closed <= generated <= recorded <= now:
            skips["invalid_run_time"] += len(HORIZONS)
            continue
        snapshots = _snapshots(rows, histories[identity], closed, recorded)
        valid = defaultdict(list)
        # A run can contain several derivative snapshots per symbol. The outcome
        # primary key appears once per snapshot in the join, count it only once.
        labels_by_key = {(r["symbol"], r["horizon"]): r for r in rows}
        for row in labels_by_key.values():
            if (_valid(row) and _time(row["open_quote_time_utc"]) <= recorded
                    and _time(row["resolved_utc"]) <= now):
                valid[row["horizon"]].append(row)
                coverage["valid_labels"][row["horizon"]] += 1
        ranks = sorted(row["strength_rank"] for row in slate.values())
        last_start = max((int(_time(r["open_quote_time_utc"]).timestamp() * 1000) // FIVE_MINUTE_MS
                          for r in quoted), default=0)
        correlations = None
        for horizon in HORIZONS:
            labels = valid[horizon]
            if ranks != list(range(1, expected + 1)) or len(quoted) != expected:
                skips["missing_rank_or_quote"] += 1
            elif (last_start + HORIZONS[horizon]) * FIVE_MINUTE_MS > as_of_ms:
                coverage["pending_runs"][horizon] += 1
            elif len(labels) != expected:
                skips["missing_or_invalid_mature_label"] += 1
            elif expected < 3:
                skips["too_few_symbols"] += 1
            else:
                cohorts = {tuple(row[k] for k in COHORT) for row in labels}
                if len(cohorts) != 1:
                    skips["mixed_execution_or_cost"] += 1
                    continue
                if correlations is None:
                    correlations = _correlations(labels, snapshots)
                groups[cohorts.pop()].append((*_section(labels, snapshots), correlations))
                coverage["complete_runs"][horizon] += 1

    coverage["excluded_run_horizons"] = dict(skips)
    status = "ok" if groups else "pending" if coverage["runs"] else "no_data"
    return {
        "model": MODEL,
        "as_of": now.astimezone(timezone.utc).isoformat(),
        "promotion_allowed": False,
        "status": "incomplete_data" if skips else status,
        "scope": "First scheduled run per closed bar/version/config. Original Top 50 only. "
                 "Opening quote can precede ranking generation. Modeled fills can use later book depth "
                 "while retaining the opening timestamp. Hypothetical closed-bar diagnostics, "
                 "not actionable READY fills or an unrestricted reranking.",
        "method": "Equal-weight run mean of within-run Spearman IC versus signal_outcomes.net_return_pct. "
                  "Top/bottom ten need 20 names; ties at cutoff are split proportionally. "
                  "No partial slates. Optional factors require complete, varying scores. "
                  "OI and funding require same-run complete snapshots between bar close and quote. "
                  "Lagged scores use the overlap with prior Top 50 snapshots recorded by bar close "
                  "within 8h under the same version/config; mean_names reports coverage.",
        "paired_definition": "strength_cvd = stored strength + 0.15 * (shadow_cvd - old_volume). "
                             "Delta = replacement minus original on paired runs, in IC or percentage points. "
                             "volume_ compares shadow_cvd directly with old_volume. Rounded scores only.",
        "coverage": coverage,
        "cohorts": [_summarize(key, groups[key]) for key in sorted(groups)],
    }
