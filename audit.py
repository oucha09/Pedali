"""Vérifier le rejeu de démonstration depuis Windows. Requiert pyarrow."""
import json,sys
from pathlib import Path
from urllib.parse import urlparse,unquote
import pyarrow.fs as fs
import pyarrow.parquet as pq

s=fs.S3FileSystem(access_key="pedali",secret_key="PedaliDemo26",endpoint_override="127.0.0.1:19000",scheme="http",region="us-east-1")
def records(path):
    with s.open_input_stream(path) as f:
        for x in f.read().decode().splitlines():
            if x.startswith("{"):yield json.loads(x)
def stream(kind,end,parquet):
    rows=[]
    for i in range(end+1):
        for obj in records("lake/"+kind+"/_spark_metadata/"+str(i)):
            path="lake/"+unquote(urlparse(obj["path"]).path).lstrip("/")
            if parquet:
                rows.extend(pq.read_table(path,filesystem=s,columns=["trip_id","status"]).to_pylist())
            else:rows.extend(records(path))
    distinct={(x["trip_id"],x["status"]) for x in rows}
    print(kind,end,len(rows),len(distinct),flush=True)
    if parquet:assert len(rows)==len(distinct)
    return distinct
for b,c in [(4,5),(5,7)]:
    raw=stream("bronze/trips_raw",b,False)
    clean=stream("silver/trips_clean",c,True)
    assert clean<=raw
    print("Cles distinctes hors Silver",len(raw-clean),flush=True)
# Les six transactions de l'essai sont en ajout uniquement.
root="lake/gold/kpi_city_10min/"
gold=[]
for version in range(6):
    for action in records(root+"_delta_log/"+f"{version:020}.json"):
        assert "remove" not in action
        if "add" in action:
            gold.extend(pq.read_table(root+action["add"]["path"],filesystem=s).to_pylist())
print("Gold",len(gold),len({(x["city"],x["window"]["start"]) for x in gold}),flush=True)
assert len(gold)==len({(x["city"],x["window"]["start"]) for x in gold})
print(gold[:2])
if "--publish-local" in sys.argv:
    for f in Path("lake").rglob("*.parquet"):
        if s.get_file_info(f.as_posix()).type==fs.FileType.NotFound:
            with s.open_output_stream(f.as_posix()) as out:out.write(f.read_bytes())
    print("Exports historiques",len(list(Path("lake").rglob("*.parquet"))))
