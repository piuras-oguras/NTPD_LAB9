from pyspark.sql import SparkSession
import csv

spark = SparkSession.builder.master("spark://spark-master:7077").appName("main_zad3").getOrCreate()

sc = spark.sparkContext

rdd = sc.textFile("/opt/spark/work-dir/netflix_titles.csv")
header = rdd.first()
data = rdd.filter(lambda row: row != header)

print(f"Liczba wierszy: {data.count()}")
print("Pierwsze 10 wierszy")
for row in data.take(10):
    print(row)

parsed = data.map(lambda row: next(csv.reader([row])))
print("Map")
for row in parsed.take(3):
    print(row)

# produkcje od 2020 roku
recent = parsed.filter(lambda row: len(row) > 7 and row[7].isdigit() and int(row[7]) >= 2020)

print("Filter")
for row in recent.take(5):
    print(row[2], row[7])

# liczba filmów i seriali
types = parsed.filter(lambda row: len(row) > 1 and row[1] in["Movie","TV Show"]).map(lambda row: (row[1], 1))
counts = types.reduceByKey(lambda x, y: x + y)

print("Filmy i seriale")
print(counts.collect())

spark.stop()