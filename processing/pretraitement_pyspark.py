from pyspark.sql import SparkSession
from pyspark.sql.functions import col, split, regexp_replace, lower, when, array_intersect, array, lit, concat_ws, trim, to_date
from pyspark.ml.feature import Tokenizer, StopWordsRemover

# ==================================================
# ÉTAPE 1 : INGESTION DES DONNÉES VIA MINIO (CORRIGÉ)
# ==================================================
print("\n==================================================")
print("ÉTAPE 1 : INGESTION DES DONNÉES VIA MINIO")
print("==================================================")

# Initialisation de la session Spark avec les packages Hadoop AWS
spark = SparkSession.builder \
    .appName("DataJobMarketMoroccoMinIO") \
    .master("local[*]") \
    .getOrCreate()

# 🛡️ FIX DU BUG "60s" : On force les valeurs en millisecondes (entiers) pour Hadoop
hadoop_conf = spark._jsc.hadoopConfiguration()
minio_endpoint = os.getenv("MINIO_ENDPOINT", "localhost:9000")   # same variable as the scraper
hadoop_conf.set("fs.s3a.endpoint", f"http://{minio_endpoint}")   # Spark needs the http:// prefix
hadoop_conf.set("fs.s3a.access.key", os.getenv("MINIO_ACCESS_KEY"))
hadoop_conf.set("fs.s3a.secret.key", os.getenv("MINIO_SECRET_KEY"))
hadoop_conf.set("fs.s3a.path.style.access", "true")
hadoop_conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

# Élimination des chaînes textuelles "60s" qui font planter le type Long en Java
hadoop_conf.set("fs.s3a.connection.timeout", "60000ms")
hadoop_conf.set("fs.s3a.connection.establish.timeout", "60000ms")

spark.sparkContext.setLogLevel("ERROR")

# Lecture du fichier brut depuis le bucket "raw" de MinIO
# Ajout de l'option escape pour sécuriser la lecture des guillemets d'AXA
df_raw = spark.read.option("header", "true") \
                    .option("inferSchema", "true") \
                    .option("encoding", "UTF-8") \
                    .option("escape", '"') \
                    .csv("s3a://raw/offres_data_maroc.csv")

print(f"✅ Nombre initial de lignes chargées depuis MinIO : {df_raw.count()}")

# ==================================================
# ÉTAPE 2 : NETTOYAGE ET QUALITÉ
# ==================================================
print("\n==================================================")
print("ÉTAPE 2 : NETTOYAGE ET QUALITÉ")
print("==================================================")

col_titre = "titre_poste" if "titre_poste" in df_raw.columns else "titre_et_ville_brut"

# Suppression des doublons exacts
df_uniques = df_raw.dropDuplicates([col_titre, "entreprise", "date_publication"])

sentinel_values = ["Non spécifié", "Non spécifiée", "Pas de description", "", " ", "null", "NULL"]

df_cleaned = df_uniques.withColumn(
    col_titre, 
    when(col(col_titre).isin(sentinel_values), lit(None)).otherwise(col(col_titre))
).withColumn(
    "entreprise", 
    when(col("entreprise").isin(sentinel_values), lit(None)).otherwise(col("entreprise"))
).filter(col(col_titre).isNotNull() & col("entreprise").isNotNull())

print(f"✅ Lignes valides après premier nettoyage : {df_cleaned.count()}")

# ==================================================
# ÉTAPE 3 : STRUCTURATION ET ENRICHISSEMENT
# ==================================================
print("\n==================================================")
print("ÉTAPE 3 : STRUCTURATION ET ENRICHISSEMENT")
print("==================================================")

# Découpage par la barre "|"
df_transformed = df_cleaned.withColumn("split_col", split(col(col_titre), r" \| ")) \
                           .withColumn("titre_brut_extrait", trim(col("split_col").getItem(0))) \
                           .withColumn("ville_extraite", trim(col("split_col").getItem(1))) \
                           .drop("split_col")

# Application du titre de poste propre
df_transformed = df_transformed.withColumn("titre_poste", col("titre_brut_extrait"))

# Gestion de la ville par défaut
df_transformed = df_transformed.withColumn(
    "ville",
    when(col("ville_extraite").isNull() | (col("ville_extraite") == ""), lit("Maroc"))
    .otherwise(col("ville_extraite"))
).drop("titre_brut_extrait", "ville_extraite")

df_transformed = df_transformed.withColumn("ville", regexp_replace(col("ville"), r"\(Maroc\)", "")).withColumn("ville", trim(col("ville")))

# Conversion des Dates
for col_date in ["date_publication", "date_fermeture"]:
    if col_date in df_transformed.columns:
        df_transformed = df_transformed.withColumn(col_date, to_date(col(col_date), "dd/MM/yyyy"))
        if df_transformed.schema[col_date].dataType.simpleString() == "string":
            df_transformed = df_transformed.withColumn(col_date, to_date(col(col_date)))

# ==================================================
# ÉTAPE 4 : EXTRACTION DISTRIBUÉE DES COMPÉTENCES (NLP)
# ==================================================
print("\n==================================================")
print("ÉTAPE 4 : EXTRACTION DISTRIBUÉE DES COMPÉTENCES")
print("==================================================")

df_nlp = df_transformed.withColumn("clean_text", lower(col("description_competences_ia")))

mots_composes = {
    r"power bi": "power_bi", r"machine learning": "machine_learning", 
    r"deep learning": "deep_learning", r"data engineering": "data_engineering", 
    r"data management": "data_management"
}
for cible, remplacement in mots_composes.items():
    df_nlp = df_nlp.withColumn("clean_text", regexp_replace(col("clean_text"), cible, remplacement))

df_nlp = df_nlp.withColumn("clean_text", regexp_replace(col("clean_text"), r"[^\w\s]", " "))

tokenizer = Tokenizer(inputCol="clean_text", outputCol="words_tokenized")
df_tokenized = tokenizer.transform(df_nlp)

stop_words_list = StopWordsRemover.loadDefaultStopWords("french") + StopWordsRemover.loadDefaultStopWords("english")
remover = StopWordsRemover(inputCol="words_tokenized", outputCol="words_filtered", stopWords=stop_words_list)
df_filtered = remover.transform(df_tokenized)

tech_keywords = [
    "python", "sql", "spark", "power_bi", "excel", "gcp", "git", "tableau", "azure", 
    "machine_learning", "deep_learning", "java", "nosql", "kubernetes", "hadoop", 
    "docker", "aws", "postgres", "postgresql", "oracle", "kafka", "dbt", "pandas", 
    "polars", "sap", "dax", "cassandra", "ansible", "etl", "bi", "data_engineering", "data_management"
]
tech_keywords_df = array([lit(tech) for tech in tech_keywords])

df_final_processing = df_filtered.withColumn("competences_technical_array", array_intersect(col("words_filtered"), tech_keywords_df))

df_final_processing = df_final_processing.withColumn(
    "competences_techniques",
    concat_ws(", ", col("competences_technical_array"))
).withColumn(
    "competences_techniques",
    regexp_replace(col("competences_techniques"), "_", " ")
)

# ==================================================
# ÉTAPE 5 : STOCKAGE STRUCTURÉ ET EXPORT VERS MINIO
# ==================================================
print("\n==================================================")
print("ÉTAPE 5 : STOCKAGE STRUCTURÉ ET EXPORT VERS MINIO")
print("==================================================")

# Sélection stricte des colonnes
df_final = df_final_processing.select(
    col("titre_poste"), col("entreprise"), col("ville"), 
    col("date_publication"), col("date_fermeture"), 
    col("competences_techniques"), col("mot_cle_recherche")
)

df_to_export = df_final.withColumn(
    "competences_techniques", 
    when(col("competences_techniques") == "", lit("Non spécifiées")).otherwise(col("competences_techniques"))
)

# Écriture du fichier final nettoyé dans le bucket "clean" de MinIO
df_to_export.coalesce(1).write.mode("overwrite") \
                        .option("header", "true") \
                        .csv("s3a://clean/offres_data_clean_directory")

print("\n🚀 Script MinIO terminé avec succès ! Le fichier propre est stocké dans le bucket 'clean'.")
