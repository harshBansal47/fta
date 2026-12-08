import os, json
from pathlib import Path

from fta.data import CandleStore
from fta.indicators import Candle
from fta_data.migrate_symbol_case import migrate, _case_insensitive_fs
from fta_data.manifest import reconcile_at_start


class Mem:
    def note(self, *a, **k): pass


def test_migrate_dry_run_case_split(tmp_path):
    # create lowercase partition data manually
    store = CandleStore(path=str(tmp_path/"candles.db"))
    rows = [Candle(t=1700000000+i*60, o=1,h=2,l=0.5,c=1,v=1) for i in range(10)]
    # write as BTCUSDT normally then rename dir to simulate case-split
    store.write_many(rows, "BTCUSDT", "1m", source="rest"); store.flush(); store.close()
    base = tmp_path/"candles_parquet"
    src = base/"symbol=BTCUSDT"
    bad = base/"symbol=btcusdt"
    if _case_insensitive_fs(str(base)):
        # on case-insensitive FS, cannot create distinct case dirs; just ensure tool reports
        res = migrate(str(tmp_path), apply=False)
        assert res["ok"] is True
        return
    src.rename(bad)
    res = migrate(str(tmp_path), apply=False)
    assert res["ok"] is True
    assert res["dry_run"] is True
    assert any(m["from"] == "symbol=btcusdt" for m in res["migrated"])
    # old dir still exists (dry-run)
    assert bad.exists()
    # apply
    res2 = migrate(str(tmp_path), apply=True)
    assert res2["ok"] is True
    assert not bad.exists()
    # uppercase data exists
    store2 = CandleStore(path=str(tmp_path/"candles.db"), readonly=True)
    got = store2.read_table("BTCUSDT","1m")
    store2.close()
    assert len(got) >= 10
