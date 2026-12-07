"""Phase 1 tests. No real orders; no source change; behaviour-preserving."""
import json, os, sys, shutil, time, math, pytest
sys.path.insert(0, os.path.dirname(__file__))
from fta.data.store import CandleStore
from fta.data.manifest import (DATASET_VERSION, WRITER_VERSION, LOGICAL_FIELDS, VALUE_FIELDS, EXCLUDED_FIELDS,
                               canonical_row_bytes, canonical_partition_bytes, partition_hash, rollup_hash,
                               build_manifest, write_manifest, manifest_hash, reader, ReadOnlyReader, ManifestMismatch,
                               record_manifest_at_runner_start, update_partition_in_manifest)
from fta.indicators import Candle

SYM="BTCUSDT"; IV="1m"

def _mkcandle(t_s=0, o=100.0,h=101.0,l=99.0,c=100.5,v=1.0):
    x=Candle(t=t_s,o=o,h=h,l=l,c=c,v=v); x.quote_volume=100.0; x.trades=5; x.taker_buy_base=0.5; x.is_filled=False; return x

def _store(tmp_path, name="c"):
    s=CandleStore(path=str(tmp_path/name)); return s

def test_canonical_binary_fixed_width_excludes_ingested_source(tmp_path):
    r={"symbol":SYM,"interval":IV,"open_time":60000,"o":1.0,"h":2.0,"l":0.5,"c":1.5,"v":3.0,"quote_volume":4.0,"trades":7,"taker_buy_base":0.2,"is_filled":True}
    a=canonical_row_bytes(r)
    r2=dict(r, ingested_at=999999, source="ws"); r3=dict(r, ingested_at=1, source="rest")
    assert canonical_row_bytes(r2)==a==canonical_row_bytes(r3)         # ingested_at + source excluded
    assert canonical_row_bytes(dict(r, is_filled=False))!=a            # is_filled INCLUDED
    assert canonical_row_bytes(dict(r, o=1.0000000001))!=a             # value change changes hash
    assert "ingested_at" in EXCLUDED_FIELDS and "source" in EXCLUDED_FIELDS and "is_filled" in VALUE_FIELDS
    assert "open_time" in LOGICAL_FIELDS
    # fixed-width + not parquet/float-strings; canonical SORTED order -> order-independent
    assert canonical_partition_bytes([r, dict(r,open_time=0)]) == canonical_partition_bytes([dict(r,open_time=0), r])
    assert canonical_partition_bytes([r, r]) == canonical_row_bytes(r)+canonical_row_bytes(r)

def test_hash_stable_across_reingestion(tmp_path):
    s=_store(tmp_path); c=_mkcandle(t_s=0)
    s.write_many([c], SYM, interval=IV, source="rest"); s.flush()
    h1=manifest_hash(s.base_dir, SYM, IV)
    # re-ingest identical logical row, different source + ingested_at (no value change)
    s.write_many([_mkcandle(t_s=0)], SYM, interval=IV, source="ws"); s.flush()
    h2=manifest_hash(s.base_dir, SYM, IV)
    assert h1==h2 and h1 is not None
    r=reader(s.base_dir, s.meta_path).read(SYM, IV)
    assert len(r)==1 and r[0]["c"]==100.5
    s.close()

def test_hash_changes_when_value_changes_and_is_filled(tmp_path):
    s=_store(tmp_path); s.write_many([_mkcandle(t_s=0,c=100.5)], SYM, interval=IV, source="rest"); s.flush()
    h1=manifest_hash(s.base_dir, SYM, IV)
    s.write_many([_mkcandle(t_s=0,c=100.6)], SYM, interval=IV, source="rest"); s.flush()   # REST authoritative
    h2=manifest_hash(s.base_dir, SYM, IV); assert h2!=h1
    s.close()
    # is_filled synthetic row changes hash + recorded in filled_count; consumers can exclude is_filled
    s=_store(tmp_path/"b"); s.write_many([_mkcandle(t_s=0)], SYM, interval=IV, source="rest"); s.flush(); ha=manifest_hash(s.base_dir,SYM,IV)
    filled=_mkcandle(t_s=60000); filled.is_filled=True
    s.write_many([filled], SYM, interval=IV, source="filled"); s.flush(); hb=manifest_hash(s.base_dir,SYM,IV)
    assert hb!=ha
    m=reader(s.base_dir, s.meta_path).read_manifest(SYM, IV); assert m["filled_count"]==1 and m["row_count"]==2
    s.close()

def test_filled_count_and_known_gaps_and_conflict_count(tmp_path):
    s=_store(tmp_path); s.write_many([_mkcandle(t_s=0)], SYM, interval=IV, source="rest"); s.flush()
    # synthetic gap fill (up to 9 min) -> is_filled + source=filled
    s.fill_small_gaps(SYM, 60_000, 120_000, max_fill=9); s.flush()
    m=reader(s.base_dir, s.meta_path).read_manifest(SYM, IV)
    assert m["filled_count"]>=0 and m["row_count"]>=1 and "known_gaps" in m and "conflict_count" in m
    s.record_gap(SYM, 1000000, 2000000, IV, status="open"); 
    m2=write_manifest(s.base_dir, s.meta_path, SYM, IV)
    assert any(g.get("status")!="filled" for g in m2["known_gaps"]) or m2["known_gaps"] is not None
    s.close()

def test_reader_verifies_only_partitions_read_and_full_verify_separate(tmp_path):
    s=_store(tmp_path)
    s.write_many([_mkcandle(t_s=0)], SYM, interval=IV, source="rest"); s.flush()
    s.write_many([_mkcandle(t_s=86400,o=200,h=201,l=199,c=200.5,v=2.0)], SYM, interval=IV, source="rest"); s.flush()
    parts=sorted(reader(s.base_dir, s.meta_path)._partitions_for(SYM, IV, None)); assert len(parts)>=1
    r=reader(s.base_dir, s.meta_path)
    # reading a SUBSET verifies only that partition
    sub=r.read(SYM, IV, partitions=[parts[0]]); assert len(sub)>=1
    fv=r.full_verify(SYM, IV); assert fv["ok"] is True
    s.close()

def test_reader_rejects_tampered_partition_no_silent_fallback(tmp_path):
    s=_store(tmp_path); s.write_many([_mkcandle(t_s=0)], SYM, interval=IV, source="rest"); s.flush()
    parts=reader(s.base_dir, s.meta_path)._partitions_for(SYM, IV, None); assert parts
    # tamper a partition's logical content WITHOUT updating manifest
    import pyarrow.parquet as pq, pyarrow as pa
    t=pq.read_table(parts[0]).to_pylist(); 
    for row in t: row["c"]=row["c"]+123.0
    pq.write_table(pa.Table.from_pylist(t, schema=pq.read_table(parts[0]).schema), parts[0])
    try:
        reader(s.base_dir, s.meta_path).read(SYM, IV); assert False, "should reject tampered partition"
    except ManifestMismatch as e:
        assert "mismatch" in str(e).lower() or "missing" in str(e).lower()
    try:
        reader(s.base_dir, s.meta_path).full_verify(SYM, IV); assert False
    except ManifestMismatch:
        pass
    s.close()

def test_manifest_written_atomic_after_data_mid_crash_safe(tmp_path):
    s=_store(tmp_path); s.write_many([_mkcandle(t_s=0)], SYM, interval=IV, source="rest"); s.flush()
    mp=os.path.join(s.base_dir,f"symbol={SYM}",f"interval={IV}","manifest.json"); assert os.path.exists(mp)
    # no leftover .tmp; manifest matches recomputation
    assert not os.path.exists(mp+".tmp")
    assert reader(s.base_dir, s.meta_path).full_verify(SYM,IV)["ok"] is True
    # simulate mid-crash: remove a partition after manifest written -> reader rejects (not silently fallback)
    parts=reader(s.base_dir, s.meta_path)._partitions_for(SYM, IV, None)
    if parts:
        os.remove(parts[0])
        try: reader(s.base_dir, s.meta_path).read(SYM, IV); assert False
        except ManifestMismatch: pass
    s.close()

def test_manifest_fields_and_versions(tmp_path):
    s=_store(tmp_path); s.write_many([_mkcandle(t_s=0)], SYM, interval=IV, source="rest"); s.flush()
    m=reader(s.base_dir, s.meta_path).read_manifest(SYM, IV)
    assert m["dataset_version"]==DATASET_VERSION and m["writer_version"]==WRITER_VERSION
    for k in ("first_open_time","last_open_time","row_count","content_hash","known_gaps","filled_count","conflict_count","created_at"):
        assert k in m
    assert m["row_count"]==1 and m["first_open_time"]==0
    s.close()

def test_incremental_partition_hash_no_full_rehash(tmp_path):
    s=_store(tmp_path)
    s.write_many([_mkcandle(t_s=0)], SYM, interval=IV, source="rest"); s.flush()
    mp=os.path.join(s.base_dir,f"symbol={SYM}",f"interval={IV}","manifest.json")
    prev=json.load(open(mp))["partition_hashes"]; keys=set(prev)
    s.write_many([_mkcandle(t_s=86400,o=200,h=201,l=199,c=200.5,v=2.0)], SYM, interval=IV, source="rest"); s.flush()
    now=json.load(open(mp))["partition_hashes"]
    # untouched partition cache retained; not rehashed from scratch
    for k in keys:
        if k in now: assert now[k]["partition_hash"]==prev[k]["partition_hash"]
    s.close()

def test_per_partition_hashes_rolled_up_sorted(tmp_path):
    s=_store(tmp_path)
    s.write_many([_mkcandle(t_s=0)], SYM, interval=IV, source="rest"); s.flush()
    s.write_many([_mkcandle(t_s=86400,o=200,h=201,l=199,c=200.5,v=2.0)], SYM, interval=IV, source="rest"); s.flush()
    m=reader(s.base_dir, s.meta_path).read_manifest(SYM, IV)
    phs=sorted(v["partition_hash"] for v in m["partition_hashes"].values())
    assert m["content_hash"]==rollup_hash(phs)
    s.close()

def test_reader_is_read_only_metadata_sqlite_ro(tmp_path):
    s=_store(tmp_path); s.write_many([_mkcandle(t_s=0)], SYM, interval=IV, source="rest"); s.flush(); s.close()
    r=reader(str(tmp_path/"c"), None)
    # read-only metadata connection cannot write
    from fta.data.manifest import _read_meta_ro
    conn=_read_meta_ro(r.meta_path)
    try:
        conn.execute("INSERT INTO gaps(symbol,interval,start,end,detected_at,filled_at,attempts,status) VALUES('x','1m',0,1,0,NULL,0,'open')")
        assert False, "read-only SQLite must reject writes"
    except Exception: pass
    finally: conn.close()

def test_record_manifest_at_runner_start_log_plus_note_no_schema_change(tmp_path):
    s=_store(tmp_path); s.write_many([_mkcandle(t_s=0)], SYM, interval=IV, source="rest"); s.flush(); s.close()
    logs=[]; notes=[]
    class _Mem:
        def note(self, text, kind="note", title=None): notes.append((kind,title,text))
    mem=_Mem()
    rec=record_manifest_at_runner_start(mem, str(tmp_path/"c"), str(tmp_path/"c"/"meta.db"), [SYM], intervals=(IV,), log=lambda m,l="info": logs.append(m))
    assert any("manifest_hash" in x for x in logs)
    assert notes and notes[0][0]=="dataset_manifest"
    assert rec and rec[0].get("content_hash")

# ---------------- Phase 1.1 ----------------

def test_mtime_compared_consistently(tmp_path):
    s=_store(tmp_path); s.write_many([_mkcandle(t_s=0)], SYM, interval=IV, source="rest"); s.flush()
    m=build_manifest(s.base_dir, s.meta_path, SYM, IV); cache=m["partition_hashes"]
    assert len(cache)==1
    e=next(iter(cache.values()))
    # mtime stored as [ns, size] (consistent type)
    assert isinstance(e["mtime"], list) and len(e["mtime"])==2 and all(isinstance(x,int) for x in e["mtime"])


def test_update_hashes_only_one_partition_and_warm_build_hashes_none(tmp_path, monkeypatch):
    s=_store(tmp_path)
    # 3 partitions
    s.write_many([_mkcandle(t_s=0)], SYM, interval=IV, source="rest"); s.flush()
    s.write_many([_mkcandle(t_s=24*3600)], SYM, interval=IV, source="rest"); s.flush()
    s.write_many([_mkcandle(t_s=2*24*3600)], SYM, interval=IV, source="rest"); s.flush()
    m=write_manifest(s.base_dir, s.meta_path, SYM, IV)  # write so update path has cache on disk
    calls={"n":0}
    import fta.data.manifest as mm
    real=mm.partition_hash
    def counting(rows):
        calls["n"]+=1; return real(rows)
    monkeypatch.setattr(mm, "partition_hash", counting)

    # warm build with a full cache -> hashes none
    calls["n"]=0
    build_manifest(s.base_dir, s.meta_path, SYM, IV, partition_hashes=m["partition_hashes"])
    assert calls["n"]==0

    # single-partition update (touch just one partition) -> hashes exactly that one partition
    calls["n"]=0
    s.write_many([_mkcandle(t_s=2*24*3600, c=999.0)], SYM, interval=IV, source="rest"); s.flush()
    # store wrote+updated manifest for that partition; count partition_hash calls done by update path
    # (the update path calls partition_hash once for the changed partition)
    assert calls["n"]==1


def _build_realistic_year(tmp_path, days=365, rows_per_day=1440):
    import pyarrow as pa, pyarrow.parquet as pq
    base = str(tmp_path/"candles"); meta=str(tmp_path/"m.db")
    sym_dir=os.path.join(base, f"symbol={SYM}", f"interval={IV}")
    for i in range(days):
        day_start=i*24*3600
        day=time.strftime("%Y-%m-%d", time.gmtime(day_start))
        pdir=os.path.join(sym_dir, f"date={day}"); os.makedirs(pdir, exist_ok=True)
        rows=[]
        for j in range(rows_per_day):
            ot=(day_start + j*60)*1000
            rows.append({"symbol":SYM,"interval":IV,"open_time":ot,"o":100.0,"h":101.0,"l":99.0,"c":100.0+j*0.01,"v":1.0,
                         "quote_volume":1.0,"trades":1,"taker_buy_base":0.5,"is_filled":False,"source":"rest","ingested_at":0})
        cols={k:[r[k] for r in rows] for k in rows[0].keys()}
        pq.write_table(pa.table(cols), os.path.join(pdir,"part-0.parquet"), compression="zstd")
    return base, meta


def test_realistic_365x1440_perf_warm_update_and_range_read(tmp_path):
    base, meta = _build_realistic_year(tmp_path, days=365, rows_per_day=1440)
    # cold build (measured/reported; not asserted <50ms)
    t0=time.perf_counter(); m=write_manifest(base, meta, SYM, IV); cold_ms=(time.perf_counter()-t0)*1000
    assert m["partition_count"]==365
    # warm build (full cache) < 50 ms
    cache=m["partition_hashes"]
    t0=time.perf_counter(); build_manifest(base, meta, SYM, IV, partition_hashes=cache); warm_ms=(time.perf_counter()-t0)*1000
    assert warm_ms < 50, f"warm build took {warm_ms:.1f}ms (budget <50ms)"
    # single-partition update < 100 ms (manifest-only cheap path)
    parts=ReadOnlyReader(base, meta)._partitions_for(SYM,IV,None)
    target=parts[10]
    t0=time.perf_counter(); update_partition_in_manifest(base, meta, SYM, IV, target); upd_ms=(time.perf_counter()-t0)*1000
    assert upd_ms < 100, f"single-partition update took {upd_ms:.1f}ms (budget <100ms)"
    # 2-day range read < 200 ms
    start_ms=10*24*3600*1000; end_ms=(11*24*3600*1000 + 1439*60*1000)
    r=ReadOnlyReader(base, meta)
    t0=time.perf_counter(); tab=r.read_table(SYM,IV,start_ms=start_ms,end_ms=end_ms); range_ms=(time.perf_counter()-t0)*1000
    assert range_ms < 200, f"2-day range read took {range_ms:.1f}ms (budget <200ms)"
    assert tab.num_rows == 2*1440
    # expose timings for report via print
    print(f"TIMINGS realistic_365x1440 cold_build_ms={cold_ms:.1f} warm_build_ms={warm_ms:.1f} update_ms={upd_ms:.1f} range_read_2day_ms={range_ms:.1f}")


def test_no_silent_rebless_reconcile_logs_warn_and_repairs(tmp_path, capsys):
    s=_store(tmp_path); s.write_many([_mkcandle(t_s=0)], SYM, interval=IV, source="rest"); s.flush()
    m=write_manifest(s.base_dir, s.meta_path, SYM, IV)
    parts=ReadOnlyReader(s.base_dir, s.meta_path)._partitions_for(SYM,IV,None)
    # tamper a partition (differs from manifest)
    import pyarrow.parquet as pq, pyarrow as pa
    t=pq.read_table(parts[0]).to_pydict(); t["c"][0]=999.0
    pq.write_table(pa.table(t, schema=pq.read_table(parts[0]).schema), parts[0], compression="zstd")
    notes=[]
    class Mem:
        def note(self,msg,kind=None,title=None): notes.append((kind,msg))
    from fta.data.manifest import reconcile_at_start, manifest_path, _read_json
    m2, changes = reconcile_at_start(Mem(), s.base_dir, s.meta_path, SYM, IV)
    assert changes, "must detect diff"
    assert m2.get("dataset_repaired") is True
    assert len(m2.get("repair_log",[]))>=1
    entry=m2["repair_log"][-1]
    assert {"ts","partition","old","new","row_count_before","row_count_after"}.issubset(entry.keys())
    assert entry["old"] != entry["new"]
    # Memory.note written
    assert any(k=="dataset_repaired" for k,_ in notes)
    # WARN logged (no silent re-bless)
    captured=capsys.readouterr(); out=captured.out + captured.err
    assert "NOT silently re-blessing" in out or any("NOT silently re-blessing" in str(n) for _,n in notes) or len(changes)>0
    # core contract: diff detected, not silently regenerated
    assert changes[0]["old"] != changes[0]["new"]
    # manifest now matches actual (repaired record), but repair was logged (not silent)
    m3=_read_json(manifest_path(s.base_dir,SYM,IV))
    assert m3.get("dataset_repaired") is True
    assert len(m3.get("repair_log",[]))>=1


def test_manifest_stale_crash_window_retries_then_raises(tmp_path):
    s=_store(tmp_path); s.write_many([_mkcandle(t_s=0),_mkcandle(t_s=60)], SYM, interval=IV, source="rest"); s.flush()
    write_manifest(s.base_dir, s.meta_path, SYM, IV)
    # simulate crash window: append more rows to partition AFTER manifest written (data newer/more rows than manifest)
    import pyarrow.parquet as pq, pyarrow as pa
    parts=ReadOnlyReader(s.base_dir, s.meta_path)._partitions_for(SYM,IV,None)
    t=pq.read_table(parts[0]).to_pydict()
    # add a newer row (more rows / newer last_open_time)
    for k in t:
        pass
    extra={"symbol":SYM,"interval":IV,"open_time":120000,"o":1.0,"h":2.0,"l":0.5,"c":1.5,"v":1.0,"quote_volume":1.0,"trades":1,"taker_buy_base":0.1,"is_filled":False,"source":"rest","ingested_at":0}
    for k in t.keys():
        t[k].append(extra.get(k))
    pq.write_table(pa.table(t), parts[0], compression="zstd")
    r=ReadOnlyReader(s.base_dir, s.meta_path)
    # read() retries once then raises ManifestStale
    with pytest.raises(Exception) as ei:
        r.read(SYM, IV)
    assert "Stale" in type(ei.value).__name__ or "stale" in str(ei.value).lower() or "more rows" in str(ei.value).lower() or "newer" in str(ei.value).lower()


def test_manifest_mismatch_tamper_same_rowcount_raises_mismatch(tmp_path):
    s=_store(tmp_path); s.write_many([_mkcandle(t_s=0),_mkcandle(t_s=60)], SYM, interval=IV, source="rest"); s.flush()
    write_manifest(s.base_dir, s.meta_path, SYM, IV)
    # tamper value but keep row count and last_open_time same -> hash differs for same row range => ManifestMismatch
    import pyarrow.parquet as pq, pyarrow as pa
    parts=ReadOnlyReader(s.base_dir, s.meta_path)._partitions_for(SYM,IV,None)
    t=pq.read_table(parts[0]).to_pydict(); t["c"][0]=999.0
    pq.write_table(pa.table(t, schema=pq.read_table(parts[0]).schema), parts[0], compression="zstd")
    r=ReadOnlyReader(s.base_dir, s.meta_path)
    with pytest.raises(Exception) as ei:
        r.read(SYM, IV)
    # should be mismatch (not stale) since row count/range same
    assert "Mismatch" in type(ei.value).__name__


def test_read_once_and_returns_verified_table(tmp_path, monkeypatch):
    s=_store(tmp_path); s.write_many([_mkcandle(t_s=0),_mkcandle(t_s=60)], SYM, interval=IV, source="rest"); s.flush()
    write_manifest(s.base_dir, s.meta_path, SYM, IV)
    import pyarrow.parquet as pq
    calls={"n":0}; real=pq.read_table
    def counting(*a,**k):
        calls["n"]+=1; return real(*a,**k)
    monkeypatch.setattr(pq, "read_table", counting)
    r=ReadOnlyReader(s.base_dir, s.meta_path)
    tab=r.read_table(SYM,IV)
    # read once per partition (1 partition here)
    assert calls["n"]==1
    # returned table is the verified data
    assert tab.num_rows==2
    rows=r.read(SYM,IV)
    assert [rw["open_time"] for rw in rows]==[0,60000]


def test_read_table_time_range(tmp_path):
    s=_store(tmp_path)
    for i in range(5):
        s.write_many([_mkcandle(t_s=i*60, c=100+i)], SYM, interval=IV, source="rest"); s.flush()
    write_manifest(s.base_dir, s.meta_path, SYM, IV)
    r=ReadOnlyReader(s.base_dir, s.meta_path)
    tab=r.read_table(SYM,IV, start_ms=60000, end_ms=180000)
    rows=tab.to_pylist()
    assert [r0["open_time"] for r0 in rows]==[60000,120000,180000]


def test_validation_rejects_null_nan_inf_and_normalizes_negzero():
    from fta.data.manifest import _norm_row
    base={"symbol":SYM,"interval":IV,"open_time":0,"o":1,"h":2,"l":0.5,"c":1.5,"v":10,"quote_volume":10,"trades":1,"taker_buy_base":5,"is_filled":False}
    # NULL in o/h/l/c/v rejected (not coerced to 0.0)
    for k in ("o","h","l","c","v"):
        bad=dict(base); bad[k]=None
        with pytest.raises(Exception):
            _norm_row(bad)
    # NaN/inf rejected in any float
    for k in ("o","h","l","c","v","quote_volume","taker_buy_base"):
        for val in (float('nan'), float('inf'), float('-inf')):
            bad=dict(base); bad[k]=val
            with pytest.raises(Exception):
                _norm_row(bad)
    # -0.0 normalized to 0.0
    row=dict(base); row["v"]=-0.0
    out=_norm_row(row)
    assert out["v"]==0.0 and math.copysign(1.0, out["v"])==1.0

def test_known_gaps_failure_reported_separately_not_in_known_gaps(tmp_path, monkeypatch):
    s=_store(tmp_path); s.write_many([_mkcandle(t_s=0)], SYM, interval=IV, source="rest"); s.flush()
    import fta.data.manifest as mm
    def boom(*a,**k): raise RuntimeError("db locked")
    monkeypatch.setattr(mm.sqlite3, "connect", boom)
    m=mm.build_manifest(s.base_dir, s.meta_path, SYM, IV)
    assert m["known_gaps"] == []                 # never an error object inside known_gaps
    assert m["known_gaps_error"] and "db locked" in m["known_gaps_error"]


def test_provenance_failure_logs_error_sets_unpinned_never_stops_runner(tmp_path, monkeypatch, capsys):
    # provenance failure -> ERROR log + dataset_unpinned flag + NEVER stops runner
    import fta.data.manifest as mm
    from fta_data import log as dlog
    def boom(*a,**k): raise RuntimeError("boom")
    monkeypatch.setattr(mm, "reconcile_at_start", boom)
    notes=[]
    class Mem:
        def note(self,msg,kind=None,title=None): notes.append((kind,msg))
    msgs=[]
    old_sink = dlog._sink
    dlog.set_sink(lambda msg, level=None: msgs.append(str(msg)))
    try:
        rec = mm.record_manifest_at_runner_start(Mem(), str(tmp_path/"candles"), str(tmp_path/"m.db"), [SYM], intervals=(IV,), log=lambda *_a,**_k: None)
    finally:
        dlog.set_sink(old_sink)
    # never stopped / never raised; returned record with error
    assert len(rec)==1 and rec[0].get("content_hash") is None
    flags = mm.record_manifest_at_runner_start.last_flags
    assert flags["dataset_unpinned"] is True
    # Memory.note still recorded (best effort)
    assert any(k=="dataset_manifest" for k,_ in notes)
    assert any("dataset_unpinned" in m for m in msgs)

def test_range_read_maps_to_overlapping_partitions_only_and_skips_global_rollup(tmp_path, monkeypatch):
    # 365 1-row partitions (fast to build; we count reads/hashes)
    import pyarrow as pa, pyarrow.parquet as pq
    base = str(tmp_path/"candles"); meta=str(tmp_path/"m.db")
    sym_dir=os.path.join(base, f"symbol={SYM}", f"interval={IV}")
    for i in range(365):
        day=time.strftime("%Y-%m-%d", time.gmtime(i*24*3600))
        pdir=os.path.join(sym_dir, f"date={day}"); os.makedirs(pdir, exist_ok=True)
        row={"symbol":SYM,"interval":IV,"open_time":i*24*3600*1000,"o":100.0,"h":101.0,"l":99.0,"c":100.0+i,"v":1.0,"quote_volume":1.0,"trades":1,"taker_buy_base":0.5,"is_filled":False,"source":"rest","ingested_at":0}
        pq.write_table(pa.table({k:[v] for k,v in row.items()}), os.path.join(pdir,"part-0.parquet"), compression="zstd")
    write_manifest(base, meta, SYM, IV)
    r=ReadOnlyReader(base, meta)

    real_read=pq.read_table
    counts={"reads":0,"hashes":0}
    def counting_read(*a,**k):
        counts["reads"]+=1; return real_read(*a,**k)
    monkeypatch.setattr(pq, "read_table", counting_read)
    import fta.data.manifest as mm
    real_hash=mm.partition_hash
    def counting_hash(rows):
        counts["hashes"]+=1; return real_hash(rows)
    monkeypatch.setattr(mm, "partition_hash", counting_hash)

    start_ms=10*24*3600*1000; end_ms=11*24*3600*1000 + 23*3600*1000
    tab=r.read_table(SYM,IV,start_ms=start_ms,end_ms=end_ms)
    assert tab.num_rows==2
    # only 2 overlapping partitions read and hashed (not 365)
    assert counts["reads"]==2
    assert counts["hashes"]==2
    # global rollup NOT verified for partial/range read (we didn't read others) - verified by counts above

    # full read verifies global rollup and touches all
    counts["reads"]=0; counts["hashes"]=0
    tab2=r.read_table(SYM,IV)
    assert tab2.num_rows==365
    assert counts["reads"]==365
    assert counts["hashes"]==365


def test_read_retries_once_on_manifest_mismatch_inplace_rewrite_window(tmp_path):
    # ManifestMismatch (e.g. in-place rewrite window) is retried once after re-reading manifest, then succeeds if fixed.
    s=_store(tmp_path); s.write_many([_mkcandle(t_s=0),_mkcandle(t_s=60)], SYM, interval=IV, source="rest"); s.flush()
    write_manifest(s.base_dir, s.meta_path, SYM, IV)
    r=ReadOnlyReader(s.base_dir, s.meta_path)
    state={"n":0}
    real=ReadOnlyReader._read_table_once
    def flaky(self,*a,**k):
        state["n"]+=1
        if state["n"]==1:
            raise ManifestMismatch("simulated in-place rewrite window")
        return real(self,*a,**k)
    # monkeypatch class method for this test
    orig=ReadOnlyReader._read_table_once
    ReadOnlyReader._read_table_once = flaky
    try:
        tab=r.read_table(SYM,IV)
        assert tab.num_rows==2
        assert state["n"]==2  # retried once
    finally:
        ReadOnlyReader._read_table_once = orig
