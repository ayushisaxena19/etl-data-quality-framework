"""
Synthetic data generator for a cross-border card payments platform.

Produces one landing folder per business day (data/landing/YYYY-MM-DD/) with the
files real upstream systems would drop:

    customers_cdc.csv   change-data-capture feed from the core banking system (I/U/D)
    merchants.csv       merchant master (first day only)
    transactions.csv    authorization / capture / refund / decline events from the switch
    fx_rates.csv        daily FX rates to USD from the treasury system
    settlements.csv     settlement file from the card network

Real-world defects are injected on purpose, and every injected defect is written
to data/expected/injected_defects.json. The test suite uses that file as ground
truth: it doesn't just check that "some" problems were found, it checks that
EXACTLY the injected problems were found, no more and no less.

Usage:
    python -m data_generator.generate                 # default 7 days
    python -m data_generator.generate --days 30 --txns-per-day 20000
"""

from __future__ import annotations

import argparse
import csv
import json
import random
from collections import defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LANDING = ROOT / "data" / "landing"
EXPECTED = ROOT / "data" / "expected"

START = date(2026, 11, 1)
CURRENCIES = {"USD": 1.0, "EUR": 1.08, "GBP": 1.27, "INR": 0.012, "SGD": 0.74, "AED": 0.272}
CCY_WEIGHTS = [40, 20, 10, 15, 8, 7]
COUNTRIES = ["IN", "US", "GB", "DE", "SG", "AE", "FR"]
MCC = ["5411", "5812", "4111", "5999", "7011", "5732", "4814"]
CHANNELS = ["POS", "ECOM", "CONTACTLESS"]
FIRST = ["Aarav", "Diya", "Rohan", "Isha", "Kabir", "Meera", "Liam", "Emma", "Noah", "Olivia", "Arjun", "Sara"]
LAST = ["Sharma", "Verma", "Iyer", "Khan", "Smith", "Brown", "Muller", "Tan", "Nair", "Garcia"]

TXN_FIELDS = ["txn_id", "event_ts", "customer_id", "merchant_id", "amount", "currency", "status", "channel"]


def ts(d: date, seconds: int) -> str:
    return (datetime.combine(d, datetime.min.time()) + timedelta(seconds=seconds)).isoformat(sep=" ")


def write_csv(path: Path, fields: list[str], rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


def generate(days: int = 7, txns_per_day: int = 1200, seed: int = 7) -> dict:
    rng = random.Random(seed)
    for old in LANDING.glob("*/*.csv"):
        old.unlink()

    truth: dict = defaultdict(list)
    truth["quarantine"] = {}
    truth["recon"] = defaultdict(list)
    truth["scd2_versions"] = 0
    truth["batches"] = []

    customers: dict[int, dict] = {}
    active: set[int] = set()
    next_cid = 1
    late_carry: list[dict] = []
    anomaly_day = START + timedelta(days=5) if days >= 6 else None
    drift_day = START + timedelta(days=4) if days >= 5 else None
    fx_gap = (START + timedelta(days=3), "SGD") if days >= 4 else None
    if anomaly_day:
        truth["volume_anomaly_dates"] = [anomaly_day.isoformat()]
    if drift_day:
        truth["schema_drift"] = [{"batch_date": drift_day.isoformat(), "source": "transactions", "column": "device_id"}]
    if fx_gap:
        truth["fx_gap"] = {"date": fx_gap[0].isoformat(), "currency": fx_gap[1]}

    for day_idx in range(days):
        d = START + timedelta(days=day_idx)
        out = LANDING / d.isoformat()
        truth["batches"].append(d.isoformat())

        # ------------------------------------------------ customers CDC
        cdc = []
        existing_before_today = sorted(active)
        n_new = 400 if day_idx == 0 else 20
        for _ in range(n_new):
            cid = next_cid
            next_cid += 1
            c = {
                "customer_id": cid,
                "full_name": f"{rng.choice(FIRST)} {rng.choice(LAST)}",
                "email": f"user{cid}@example.com",
                "country": rng.choice(COUNTRIES),
                "kyc_status": "VERIFIED",
                "risk_tier": rng.choices(["LOW", "MEDIUM", "HIGH"], [70, 25, 5])[0],
            }
            customers[cid] = c
            active.add(cid)
            cdc.append({"op": "I", **c, "updated_at": ts(d, 0)})
            truth["scd2_versions"] += 1
        if day_idx > 0:
            changed = rng.sample(existing_before_today, 17)
            for cid in changed[:15]:  # updates: risk tier / country changes
                c = customers[cid]
                if rng.random() < 0.6:
                    c["risk_tier"] = rng.choice([t for t in ["LOW", "MEDIUM", "HIGH"] if t != c["risk_tier"]])
                else:
                    c["country"] = rng.choice([x for x in COUNTRIES if x != c["country"]])
                cdc.append({"op": "U", **c, "updated_at": ts(d, 0)})
                truth["scd2_versions"] += 1
                truth["scd2_updated_customers"].append(cid)
            for cid in changed[15:]:  # deletes (account closures)
                active.discard(cid)
                cdc.append({"op": "D", **customers[cid], "updated_at": ts(d, 0)})
                truth["deleted_customers"].append(cid)
            cdc.append(dict(cdc[3]))  # replayed CDC message (exact duplicate)
        write_csv(
            out / "customers_cdc.csv",
            ["op", "customer_id", "full_name", "email", "country", "kyc_status", "risk_tier", "updated_at"],
            cdc,
        )

        # ------------------------------------------------ merchants (master data, day 1)
        if day_idx == 0:
            merchants = [
                {
                    "merchant_id": f"M{m:04d}",
                    "merchant_name": f"Merchant {m}",
                    "mcc": rng.choice(MCC),
                    "country": rng.choice(COUNTRIES),
                }
                for m in range(1, 61)
            ]
            write_csv(out / "merchants.csv", ["merchant_id", "merchant_name", "mcc", "country"], merchants)

        # ------------------------------------------------ FX rates
        fx = []
        for ccy, base in CURRENCIES.items():
            if fx_gap and (d, ccy) == fx_gap:
                continue  # treasury feed missed this rate -> pipeline must fall back to last known rate
            rate = 1.0 if ccy == "USD" else round(base * (1 + rng.uniform(-0.01, 0.01)), 6)
            fx.append({"rate_date": d.isoformat(), "currency": ccy, "rate_to_usd": rate})
        write_csv(out / "fx_rates.csv", ["rate_date", "currency", "rate_to_usd"], fx)

        # ------------------------------------------------ transactions
        n = txns_per_day if d != anomaly_day else int(txns_per_day * 0.35)  # partial upstream file
        events: list[dict] = []
        captured_valid: list[dict] = []
        for i in range(n):
            txn_id = f"T{d:%Y%m%d}{i:06d}"
            t0 = rng.randint(300, 86000)
            base = {
                "txn_id": txn_id,
                "customer_id": rng.choice(sorted(active)),
                "merchant_id": f"M{rng.randint(1, 60):04d}",
                "amount": f"{round(rng.lognormvariate(3.5, 1.0), 2):.2f}",
                "currency": rng.choices(list(CURRENCIES), CCY_WEIGHTS)[0],
                "channel": rng.choice(CHANNELS),
            }
            lifecycle = rng.choices(["CAPTURED", "REFUNDED", "DECLINED", "AUTHORIZED"], [75, 5, 10, 10])[0]
            txn_events = []
            if lifecycle == "DECLINED":
                txn_events.append({**base, "event_ts": ts(d, t0), "status": "DECLINED"})
            else:
                txn_events.append({**base, "event_ts": ts(d, t0), "status": "AUTHORIZED"})
                if lifecycle in ("CAPTURED", "REFUNDED"):
                    txn_events.append({**base, "event_ts": ts(d, min(t0 + 120, 86390)), "status": "CAPTURED"})
                if lifecycle == "REFUNDED":
                    txn_events.append({**base, "event_ts": ts(d, min(t0 + 240, 86399)), "status": "REFUNDED"})
            events.extend(txn_events)
            if lifecycle == "CAPTURED":
                captured_valid.append(base)

        # inject defects into distinct, non-captured-valid transactions
        by_txn = defaultdict(list)
        for e in events:
            by_txn[e["txn_id"]].append(e)
        captured_ids = {c["txn_id"] for c in captured_valid}
        candidates = [t for t in by_txn if t not in captured_ids]
        rng.shuffle(candidates)
        defects = (
            [("NON_POSITIVE_AMOUNT", "amount", lambda v: f"-{v}")] * 3
            + [("UNSUPPORTED_CURRENCY", "currency", lambda v: "BTC")] * 2
            + [("UNKNOWN_CUSTOMER", "customer_id", lambda v: "999999")] * 2
            + [("MISSING_MERCHANT", "merchant_id", lambda v: "")] * 2
            + [("UNKNOWN_MERCHANT", "merchant_id", lambda v: "M9999")] * 1
        )
        for (reason, field, fn), txn_id in zip(defects, candidates, strict=False):
            for e in by_txn[txn_id]:
                e[field] = fn(e[field])
            truth["quarantine"][txn_id] = reason

        # replayed messages from the switch (exact duplicates)
        for e in rng.sample(events, 15):
            events.append(dict(e))
            truth["duplicate_events"].append(e["txn_id"])

        # late arriving: hold back some valid captured txns, deliver them in tomorrow's file
        holdback: list[str] = []
        if day_idx < days - 1:
            holdback = [c["txn_id"] for c in rng.sample(captured_valid, 20)]
            truth["late_arriving"].extend(holdback)
        hold = set(holdback)
        todays = [e for e in events if e["txn_id"] not in hold] + late_carry
        late_carry = [e for e in events if e["txn_id"] in hold]

        fields = TXN_FIELDS + (["device_id"] if d == drift_day else [])
        if d == drift_day:
            for e in todays:
                e["device_id"] = f"DEV{rng.randint(1000, 9999)}"
        write_csv(out / "transactions.csv", fields, todays)

        # ------------------------------------------------ settlement file from the card network
        settle_pool = [c for c in captured_valid if c["txn_id"] not in hold]
        rng.shuffle(settle_pool)
        missing = settle_pool[:3]
        mismatch = settle_pool[3:7]
        tolerance = settle_pool[7:10]
        settlements = []
        for c in captured_valid:  # held-back (late) txns are still settled by the network on time
            if c["txn_id"] in {m["txn_id"] for m in missing}:
                truth["recon"]["MISSING_IN_SETTLEMENT"].append(c["txn_id"])
                continue
            amt = float(c["amount"])
            if c in mismatch:
                amt += round(rng.uniform(0.5, 5.0), 2)
                truth["recon"]["AMOUNT_MISMATCH"].append(c["txn_id"])
            elif c in tolerance:
                amt += 0.01  # rounding difference inside tolerance -> must still be MATCHED
                truth["recon"]["WITHIN_TOLERANCE"].append(c["txn_id"])
            settlements.append(
                {
                    "txn_id": c["txn_id"],
                    "settlement_date": d.isoformat(),
                    "settled_amount": f"{amt:.2f}",
                    "settled_currency": c["currency"],
                }
            )
        for k in range(2):  # network settled something we never authorized
            phantom = f"X{d:%Y%m%d}{k:04d}"
            settlements.append(
                {
                    "txn_id": phantom,
                    "settlement_date": d.isoformat(),
                    "settled_amount": "99.99",
                    "settled_currency": "USD",
                }
            )
            truth["recon"]["MISSING_IN_LEDGER"].append(phantom)
        settlements.append(dict(settlements[0]))  # network re-sent one record
        write_csv(
            out / "settlements.csv", ["txn_id", "settlement_date", "settled_amount", "settled_currency"], settlements
        )

    EXPECTED.mkdir(parents=True, exist_ok=True)
    truth["recon"] = dict(truth["recon"])
    (EXPECTED / "injected_defects.json").write_text(json.dumps(truth, indent=2, sort_keys=True))
    print(
        f"Generated {days} daily batches in {LANDING.relative_to(ROOT)}; "
        f"{len(truth['quarantine'])} bad txns, {sum(len(v) for v in truth['recon'].values())} recon cases"
    )
    return truth


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--days", type=int, default=7)
    p.add_argument("--txns-per-day", type=int, default=1200)
    p.add_argument("--seed", type=int, default=7)
    a = p.parse_args()
    generate(a.days, a.txns_per_day, a.seed)
