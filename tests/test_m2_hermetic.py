from pathlib import Path

def test_repo_root_has_no_runtime_data_files():
    # guard: tests must not create runtime data files in repo root
    root = Path(__file__).resolve().parents[1]
    bad = []
    for name in ["candles.db", "candles.db-wal", "candles.db-shm", "candles_parquet", "data", "recorder.status.json"]:
        p = root / name
        if p.exists():
            bad.append(str(p))
    assert bad == [], f"runtime data files found in repo root: {bad}"
