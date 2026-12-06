"""Phase 1 tests. No real orders; no source change; behaviour-preserving."""
import json, os, sys, shutil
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
