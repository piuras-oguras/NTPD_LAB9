from pyspark.sql import SparkSession
from pyspark.sql.functions import count

spark = SparkSession.builder.master("spark://spark-master:7077").appName("main").getOrCreate()

# wczytywanie CSV
df = spark.read.csv("/opt/spark/work-dir/netflix_titles.csv", header=True, inferSchema=True)

print("Dane: ")
df.show()
df.printSchema() # schemat danych

print("Wybrane kolumny: ")
df.select("title", "type", "release_year").show(10)

print("Filmy dla dorosłych")
df.filter(df.rating == "TV-MA").select("title", "type", "release_year").show(10)

print("Liczba filmów i seriali")
df.groupBy("country").agg(count("*").alias("production_count")).show(10)

print("Liczba produkcji w poszczególnych krajach")
df.groupBy("country").agg(count("*").alias("production_count")).orderBy("production_count", ascending=False).show(10)

# zapis wyniku
df.write.mode("overwrite").parquet(
    "/opt/spark/data/netflix_parquet"
)

spark.stop()