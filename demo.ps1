$ErrorActionPreference="Stop"
function Invoke-PedaliDocker {
  docker @args
  if ($LASTEXITCODE -ne 0) {throw "Échec de docker $args"}
}
python producer.py --mode file --n 50000
if ($LASTEXITCODE -ne 0) {throw "Génération impossible"}
python deps.py
if ($LASTEXITCODE -ne 0) {throw "Connecteurs manquants"}
Invoke-PedaliDocker compose build spark-master
Invoke-PedaliDocker compose up -d --wait
Invoke-PedaliDocker compose exec -T mc mc cp /data/trips_history.jsonl local/lake/bronze/history/
Invoke-PedaliDocker compose exec -T jupyter python3 cluster.py
Invoke-PedaliDocker compose exec -T jupyter python3 batch.py
Invoke-PedaliDocker compose exec -T jupyter python3 graph.py
Invoke-PedaliDocker compose exec -T jupyter spark-shell --master spark://spark-master:7077 --conf spark.driver.host=jupyter -i GraphX.scala
Write-Host "Batch et graphes terminés. Voir README.md pour le flux."
