from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from typing import Protocol

JQ_START_DATE = "2005-01-04"


def qsuite_to_jq(code: str) -> str:
    symbol, exchange = code.rsplit(".", 1)
    return symbol + "." + {"SH": "XSHG", "SZ": "XSHE"}[exchange]


def jq_to_qsuite(code: str) -> str:
    symbol, exchange = code.rsplit(".", 1)
    return symbol + "." + {"XSHG": "SH", "XSHE": "SZ"}[exchange]


class LocalSnapshot(Protocol):
    def latest_trade_date(self) -> str: ...
    def trading_calendar(self) -> list[str]: ...
    def security_info(self) -> list[dict]: ...
    def security_industry(self) -> list[dict]: ...
    def index_daily_bar(self) -> list[dict]: ...
    def index_constituent(self) -> list[dict]: ...
    def corporate_action(self) -> list[dict]: ...
    def share_capital(self) -> list[dict]: ...
    def daily_bars(self, security_ids: set[str], start_date: str, end_date: str) -> list[dict]: ...


class SnapshotTables:
    def _rows(self, name):
        raise NotImplementedError

    def trading_calendar(self):
        return sorted(row["trade_date"] for row in self._rows("trading_calendar"))

    def security_info(self):
        return self._rows("security_info")

    def security_industry(self):
        return self._rows("security_industry")

    def index_daily_bar(self):
        return self._rows("index_daily_bar")

    def index_constituent(self):
        return self._rows("index_constituent")

    def corporate_action(self):
        return self._rows("corporate_action")

    def share_capital(self):
        return self._rows("share_capital")


def records(rows):
    return [{k: v.isoformat() if isinstance(v, date) else v for k, v in row.items()}
            for row in rows]


class InMemorySnapshot(SnapshotTables):
    def __init__(self, latest_trade_date, **tables):
        self.latest = latest_trade_date
        self.tables = tables

    def latest_trade_date(self):
        return self.latest

    def _rows(self, name):
        return records(self.tables.get(name, []))

    def daily_bars(self, security_ids, start_date, end_date):
        return [r for r in self._rows("daily_bar") if r["security_id"] in security_ids
                and start_date <= r["trade_date"] <= end_date]


class ParquetSnapshot(SnapshotTables):
    def __init__(self, data_root: Path):
        try:
            import pyarrow.compute as pc
            import pyarrow.parquet as pq
        except ImportError as exc:
            raise RuntimeError("Reading Parquet requires pyarrow: pip install pyarrow") from exc
        self.pc, self.pq = pc, pq
        self.root = Path(data_root)
        self.manifest = json.loads((self.root / "manifest.json").read_text())

    def latest_trade_date(self):
        return self.manifest["latest_trade_date"]

    def _rows(self, name):
        if name == "share_capital" and not self.manifest["tables"].get(name):
            return []
        path = self.manifest["tables"][name]["path"]
        return records(self.pq.read_table(self.root / path).to_pylist())

    def daily_bars(self, security_ids, start_date, end_date):
        rows = []
        if not security_ids or start_date > end_date:
            return rows
        start, end = map(date.fromisoformat, (start_date, end_date))
        for part in self.manifest["tables"]["daily_bar"]["partitions"]:
            if start.year <= part["year"] <= end.year:
                day = self.pc.field("trade_date")
                selected = (self.pc.field("security_id").isin(sorted(security_ids)) &
                            (day >= start) & (day <= end))
                table = self.pq.read_table(self.root / part["path"], filters=selected)
                rows.extend(records(table.to_pylist()))
        return rows
