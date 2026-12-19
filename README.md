# Pedali.ma — Houqqa Fatima Zahra

EMSI, Écosystème Big Data 2, 2026–2027. Le sujet fixe un premier jalon au 22 novembre 2026 et la soutenance au 20 décembre 2026. Le dossier ne contient aucun fichier pédagogique original de données. Le simulateur reconstruit les scénarios annoncés. Les résultats sont fictifs.

## Consultation immédiate

Ouvrir dashboard.html dans le navigateur, en conservant reseau.png à côté. Le sélecteur change la période. Les données historiques restent consultables sans Docker. Le rapport est compilable par `tectonic rapport.tex` depuis la racine, avec les captures du dossier proofs. Le PowerPoint contient des notes et un minutage de dix minutes.

## Architecture et installation

Docker Desktop en mode Linux, Compose v2 et Python 3.11 conseillé. Prévoir de la mémoire libre pour deux Executors, le Driver, Kafka et MinIO. Fermer les charges lourdes inutiles avant le test sur un portable. Les ports publiés sont limités à localhost. Les mots de passe de démonstration sont publics dans le dépôt et doivent être changés avant tout déploiement partagé.

- Cible Docker : Spark 3.5.3, Scala 2.12, Java 17 et Python 3.11. L'image utilise le répertoire Spark officiel avec un Python compatible avec GraphFrames 0.10.0. Le Dockerfile contient les versions Python et deps.py les coordonnées Maven. Delta 3.2.1, connecteur Spark Kafka 3.5.3, Hadoop AWS 3.3.4.
- Kafka KRaft 3.8.1 avec un courtier et trois partitions. Pas de réplication inter-courtiers. MinIO et Kafka utilisent des volumes nommés. Un seul Driver doit écrire dans le chemin Delta S3.
- Les mesures du rapport proviennent de Spark local 3.5.0, Hadoop 3.3.4, Scala 2.12.18, Python 3.11.9 et Java 17 sous Windows. Les services Kafka, MinIO et le Master avec ses deux Workers ont été lancés sous Docker. L'image Jupyter complète reste à valider après reconstruction. Le test de cluster est séparé des temps locaux.
- Les chemins /work et /work/jars sont partagés. Les connecteurs sont chargés via les classpaths Driver et Executor dans spark-defaults.conf. Ne pas déplacer les JAR après téléchargement.

## Lancement

Depuis PowerShell dans ce dossier, exécuter `powershell -ExecutionPolicy Bypass -File demo.ps1` pour préparer les données, construire l'image et exécuter les calculs historiques. Les commandes équivalentes sont données ci-dessous. Le premier lancement télécharge les dépendances. Le script régénère les fichiers simulés et remplace uniquement les sorties analytiques du projet. Les valeurs UTC servent de référence.

```powershell
python producer.py --mode file --n 50000
python test_project.py
python reference.py
python deps.py
docker compose build spark-master
docker compose up -d --wait
docker compose ps
docker compose exec -T mc mc cp /data/trips_history.jsonl local/lake/bronze/history/
docker compose exec -T jupyter python3 cluster.py
docker compose exec -T jupyter python3 batch.py
docker compose exec -T jupyter python3 graph.py
docker compose exec -T jupyter spark-shell --master spark://spark-master:7077 --conf spark.driver.host=jupyter -i GraphX.scala
```

Pour inspecter le DAG avant que le Driver ne s'arrête, ajouter `-e UI_WAIT=180` après `exec -T` pour batch.py puis ouvrir http://localhost:4040/jobs/. Interface Master sur http://localhost:18080, console MinIO sur http://localhost:19001 (pedali / PedaliDemo26), Jupyter sur http://localhost:8888/lab?token=pedali-demo. Les 4 cœurs sont partagés. Terminer une application avant de lancer la suivante.

## Flux et démonstration

Dans un premier terminal, démarrer la requête ci-dessous. Le mode console ajoute une sortie brute et un cumul par ville et statut. Sans ce paramètre, les écritures restent actives. La première écriture Silver déclenche les trois requêtes Gold.

```powershell
docker compose exec -T jupyter python3 -u stream.py --console
```

Dans un autre terminal, choisir le producteur direct ou le rejeu accéléré. Sur un sujet neuf, lancer le rejeu avant les messages en direct afin que le watermark ne soit pas déjà au-delà des dates historiques. Chaque rejeu crée un préfixe de trajet distinct. Pour une démo en lots, ajouter `-e BATCH_SIZE=900` après exec -T dans la commande de streaming.

```powershell
docker compose exec -T jupyter python3 replay.py
docker compose exec -T jupyter python3 producer.py --mode kafka --rate 20
```

Les sorties Gold en ajout ne contiennent que les fenêtres closes. En direct, attendre que le temps événementiel dépasse la fin de la fenêtre de plus de dix minutes. Les logs de progression donnent les durées de lot, les offsets, le watermark et les lignes écartées. Sur un sujet vierge, le rejeu de 3 600 lignes suffit à faire avancer le temps. Le mode direct règle une cadence cible et attend les accusés de réception.

## Reprise, contrôle et restitution

1. Relever les offsets et le dernier numéro de lot validé. Arrêter le flux après un lot avec `New-Item -ItemType File STOP`. Le marqueur est lu après le démarrage des requêtes Gold. Attendre la sortie, puis renommer ce fichier avec `Rename-Item STOP STOP.done` en utilisant un nom libre.
2. Garder le producteur actif deux minutes. Pour un essai borné, utiliser `--mode kafka --rate 20 --n 2400`. Reprendre le flux avec le même répertoire de checkpoints et les mêmes requêtes. Attendre la stabilisation des offsets. Ne pas relancer le générateur de données historiques durant la reprise.
3. Arrêter le flux après le rattrapage. Exécuter les commandes suivantes. Remplacer N par le dernier lot numérique validé du dossier concerné.

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic trips
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups
docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic trips
docker compose exec -T mc mc ls --recursive local/lake/
docker compose exec -T mc mc cat local/lake/checkpoints/bronze/trips_raw/offsets/N
docker compose exec -T jupyter python3 inspect_lake.py
docker compose exec -T jupyter python3 dashboard.py --spark
```

Le tableau HTML se régénère à la demande. La section des fenêtres provient de Delta. Les tableaux historiques et le dessin reposent sur la simulation. Lancer dashboard.py --spark après le graphe historique. Pour analyser les derniers trajets Kafka à la place de l'historique, lancer graph.py --live puis GraphX.scala. Cette opération remplace les sorties graph_analysis. Pour arrêter les services du projet sans supprimer les volumes, utiliser `docker compose stop`.

## Correspondance avec le cahier des charges

|Partie|Code|Contrôles|
|---|---|---|
|1|docker-compose.yml, cluster.py|Master, deux Workers, quatre cœurs, topic et bucket|
|2|batch.py|RDD, durée, top 5, lineage, DAG dans proofs/job0.png|
|3|common.py, batch.py|Schémas, plan complet, UDF et expression, exports historiques|
|4|producer.py, replay.py, stream.py|JSON brut, mode complet et lots console dans proofs/stream.log|
|5|stream.py, inspect_lake.py|Silver, trois fenêtres, journal Delta et offsets|
|6|graph.py, GraphX.scala, dashboard.py|Motifs, soldes, PageRank, trajets camion et comparaison|

Le contrôle indépendant reference.py vérifie le scénario de station vide, les flux pendulaires des quatre villes et le circuit touristique. Les sorties Parquet locales dans lake/gold/graph_analysis sont organisées par type et ville. Les fichiers de chaque type ont leur propre schéma et doivent être lus séparément. La représentation du graphe utilise NetworkX et Matplotlib. Pour régénérer la version autonome hors Docker, installer ces deux bibliothèques et lancer `python dashboard.py`.

## Notes sur les preuves d'exécution

Le test sur le Master Spark 3.5.3 a compté 50 000 lignes générées par spark.range. Les quatre cœurs annoncés par les Workers correspondent à la capacité du cluster. Le contexte indiquait 2 pour defaultParallelism au démarrage de ce test. Les calculs analytiques ont leur propre journal et ne doivent pas être attribués à ce comptage de contrôle.

L'essai accéléré d'origine a produit 3 600 clés distinctes. Le rejeu ajoutait une deuxième fois le préfixe aux doublons. La version livrée copie le dictionnaire avant de préfixer et préserve les doublons. Les volumes de Silver peuvent donc différer. Le producteur direct et l'historique ne sont pas concernés. Les trois tests du générateur et les contrôles de référence couvrent les données historiques.

Le script audit.py est un contrôle indépendant spécifique aux numéros de lot et versions du rejeu enregistré. Il utilise PyArrow avec le port local de MinIO. Il ne doit pas être lancé tel quel sur une autre série de checkpoints. L'option --publish-local copie uniquement les Parquet historiques manquants. Le fichier history.log contient le résultat de DESCRIBE HISTORY sous Spark 3.5.0. La lecture des données Delta nécessite la version Spark 3.5.3 prévue dans l'image du projet.

Dépôt GitHub privé du projet : https://github.com/oucha09/Pedali. Le dépôt sur la plateforme pédagogique reste à effectuer.