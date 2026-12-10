import argparse
import csv
import json
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.parquet as pq


def write_flags(root, output):
    columns = ["security_id", "trade_date", "close", "limit_up", "risk_status"]
    partitions = json.loads((root / "manifest.json").read_text())["tables"]["daily_bar"]["partitions"]
    with output.open("w", newline="") as file:
        writer = csv.writer(file)
        for part in partitions:
            if not 2017 <= part["year"] <= 2026:
                continue
            for batch in pq.ParquetFile(root / part["path"]).iter_batches(columns=columns):
                symbol, day, close, limit, risk = batch.columns
                st = pc.equal(risk, "ST")
                hit = pc.fill_null(
                    pc.and_(pc.greater(limit, 0), pc.greater_equal(
                        pc.multiply(close, 10000), pc.multiply(limit, 9995)
                    )), False
                )
                mask = pc.or_(st, hit)
                writer.writerows(zip(
                    pc.filter(day, mask).to_pylist(),
                    pc.filter(symbol, mask).to_pylist(),
                    map(int, pc.filter(st, mask).to_pylist()),
                    map(int, pc.filter(hit, mask).to_pylist()),
                ))


def write_members(root, output, index):
    source = root / "raw" / "index" / index / "constituent" / "baostock"
    snapshots = {}
    for path in sorted(source.glob("[0-9][0-9][0-9][0-9].json")):
        if not 2017 <= int(path.stem) <= 2026:
            continue
        for snapshot in json.loads(path.read_text())["snapshots"]:
            date, codes = snapshot["update_date"], sorted(set(snapshot["codes"]))
            if len(codes) >= (299 if index == "000300.SH" else 499):
                if date in snapshots and snapshots[date] != codes:
                    raise ValueError(f"Conflicting {index} snapshots on {date}")
                snapshots[date] = codes
    if not snapshots:
        raise ValueError(f"No constituent snapshots for {index}")
    with output.open("w", newline="") as file:
        writer = csv.writer(file)
        previous = None
        for day, codes in sorted(snapshots.items()):
            if codes != previous:
                writer.writerow([day, *codes])
                previous = codes


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("data_root", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    write_flags(args.data_root, args.output / "stock_flags.csv")
    for index in ["000300.SH", "000905.SH"]:
        write_members(args.data_root, args.output / f"{index}.csv", index)


if __name__ == "__main__":
    main()
