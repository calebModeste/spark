# Ingestion d'articles Wikipédia avec Spark

Ce premier jalon récupère le texte brut de 1 à 5 articles de Wikipédia en
français via l'API MediaWiki, puis l'écrit en Parquet dans un job Spark
Standalone. Il s'arrête à l'ingestion : aucune analyse ni réponse aux questions
du devoir n'est encore produite.

## Pré-requis

- Python et Java installés sur la machine qui lance le job.
- Un cluster Spark Standalone démarré et joignable.
- La version de `pyspark` installée doit correspondre à la version du cluster.

Installer PySpark avec la version correspondant au cluster, par exemple :

```powershell
python -m pip install pyspark
```

## Lancement

Indiquer l'adresse du master Spark (`spark://hote:7077`) dans
`SPARK_MASTER_URL`, puis fournir au plus cinq titres d'articles :

```powershell
$env:SPARK_MASTER_URL = "spark://hote:7077"
python ingest_wikipedia.py --titles "Paris" "France" "Lyon" "Montreal" "Python (langage)"
```

L'adresse peut aussi être passée directement avec `--master`. La sortie par
défaut est `data/bronze/wikipedia_pages` ; un chemin de sortie existant n'est
pas écrasé. En cluster multi-nœuds, utilise un stockage partagé accessible aux
workers (par exemple HDFS) ou un chemin monté sur tous les nœuds. Pour choisir
une autre destination :

```powershell
python ingest_wikipedia.py --master "spark://hote:7077" --titles "Paris" --output "data/bronze/run-001"
```

Le dataset Parquet contient le titre demandé, le titre résolu (en cas de
redirection), l'identifiant de page, le texte brut, l'URL source et l'heure
d'ingestion UTC.

Le processus driver effectue les requêtes HTTP vers Wikipédia puis soumet les
données à Spark. Le master Spark orchestre les tâches ; il ne relaie pas
automatiquement le trafic HTTP. Si l'accès Internet doit passer par un proxy,
celui-ci doit être configuré séparément sur le driver.
