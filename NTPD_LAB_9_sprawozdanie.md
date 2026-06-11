# Sprawozdanie nr 9
![PBS WTIiE logo CMYK poziom PL-01.png](https://pbs.edu.pl/upload/media/default/0001/01/b6cecfbda538ed95961609f41725eeecb1c0aaff.svg) <br>
**Nazwa ćwiczenia:** Wprowadzenie do Apache Spark i PySpark <br>
**Przedmiot:** Nowoczesne techniki przetwarzania danych [LAB]<br>
**Student grupa:** Szymon Piórkowski, gr I <br>
**Data ćwiczeń:** 13.05.2026 r. <br>
**Data oddania sprawozdania:** 11.06.2026 r. <br>

## 1. Cel ćwiczenia
Celem ćwiczenia jest zapoznanie się z lokalną instalacją Apache Spark i konfiguracją środowiska; Korzystanie z PySpark (interfejsu Pythona do Apache Spark) do podstawowych operacji na zbiorach danych; Użycie DataFrame i RDD w Spark, by przetwarzać duże (lub większe) zbiory danych

## 2. Przebieg ćwiczenia

### **Część właściwa zadania**

### Zadanie 1: Uruchomienie lokalnej instancji Apache Spark
1. Zainstaluj i skonfiguruj lokalnie Apache Spark;

Przygotowano instancję Apache Spark w środowisku Docker Compose. Zdefiniowano konfigurację klastra składającego się z jednego węzła Master oraz jednego węzła Worker. 


```yaml
services:
  spark-master:
    image: apache/spark:3.5.1
    container_name: spark-master
    command: /opt/spark/bin/spark-class org.apache.spark.deploy.master.Master
    ports:
      - "8080:8080"
      - "7077:7077"
    volumes:
      - ./:/opt/spark/work-dir

  spark-worker:
    image: apache/spark:3.5.1
    container_name: spark-worker
    command: /opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker spark://spark-master:7077
    depends_on:
      - spark-master
    ports:
        - "8081:8081"
    volumes:
      - ./:/opt/spark/work-dir

```

Uruchomiono konfigurację klastra Spark za pomocą Docker Compose: 

```bash
docker compose up -d
```

Kontenery Spark Master i Worker zostały uruchomione poprawnie

![Zrzut ekranu 2026-05-31 233025.png](Zrzuty%20ekranu/Zad%201/Zrzut%20ekranu%202026-05-31%20233025.png)

2. Sprawdź, czy poprawnie działa Spark shell oraz PySpark shell (np. spark-shell i pyspark z linii poleceń);

Połączono się z kontenerem Spark Master

```bash
docker exec -it spark-master bash
```

#### Spark shell

Uruchomiono środowisko Spark shell:


```bash
/opt/spark/bin/spark-shell --master spark://spark-master:7077
```

Spark Shell uruchomił się poprawnie oraz nawiązano połączenie z klastrem Spark: 

![Zrzut ekranu 2026-05-31 233139.png](Zrzuty%20ekranu/Zad%201/Zrzut%20ekranu%202026-05-31%20233139.png)

#### PySpark shell

Uruchomiono środowisko PySpark shell:

```bash
/opt/spark/bin/pyspark --master spark://spark-master:7077
```

Poprawnie uruchomiono PySpark Shell:

![Zrzut ekranu 2026-05-31 233213.png](Zrzuty%20ekranu/Zad%201/Zrzut%20ekranu%202026-05-31%20233213.png)

Wykonano prostą operację w PySpark Shell, aby sprawdzić działanie klastra:

![Zrzut ekranu 2026-05-31 233241.png](Zrzuty%20ekranu/Zad%201/Zrzut%20ekranu%202026-05-31%20233241.png)



3. Zainstaluj (ewentualnie) pakiet pyspark w środowisku Python, aby móc tworzyć skrypty PySpark;

Zainstalowano bibliotekę `pyspark` w środowisku wirtualnym Python:

```bash
pip install pyspark
```

![Zrzut ekranu 2026-05-31 233519.png](Zrzuty%20ekranu/Zad%201/Zrzut%20ekranu%202026-05-31%20233519.png)

Sprawdzono poprawność instalacji biblioteki `pyspark`:

```bash
pip show pyspark
```

![Zrzut ekranu 2026-05-31 233546.png](Zrzuty%20ekranu/Zad%201/Zrzut%20ekranu%202026-05-31%20233546.png)

### Zadanie 2: Podstawowe operacje na DataFrame w PySpark

1. Przygotuj (lub pobierz) plik CSV zawierający dane, np. informacje o sprzedaży, dane z Kaggle, itp.;

Wykorzystano zbiór danych Netflix Movies and TV Shows pobrany z serwisu Kaggle. Plik ten zawiera informacje o filmach i serialach dostępnych na platformie Netflix, takie jak tytuł, typ produkcji, kraj pochodzenia, rok wydania czy kategoria wiekowa.

![Zrzut ekranu 2026-06-01 212113.png](Zrzuty%20ekranu/Zad%202/Zrzut%20ekranu%202026-06-01%20212113.png)


2. Wczytaj dane do DataFrame w PySpark;

Utworzono sesję Spark oraz wczytano plik CSV do DataFrame. Podczas wczytywania wykorzystano opcję automatycznego wykrywania nagłówków oraz typów danych:


```python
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
```

Skrypt został uruchomiony przy użyciu narzędzia spark-submit:

```bash
/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/work-dir/main.py
```

3. Wykonaj podstawowe operacje: 

#### Wyświetlanie i schemat (np. df.show(), df.printSchema()); 

Wyświetlono przykładowe rekordy znajdujące się w zbiorze danych.

![Zrzut ekranu 2026-06-01 222459.png](Zrzuty%20ekranu/Zad%202/Zrzut%20ekranu%202026-06-01%20222459.png)

Wyświetlano schemat DataFrame zawierający nazwy kolumn oraz ich typy danych. 


![Zrzut ekranu 2026-06-01 222505.png](Zrzuty%20ekranu/Zad%202/Zrzut%20ekranu%202026-06-01%20222505.png)

#### Selekcja kolumn; 

Wykonano selekcję wybranych kolumn: tytuł produkcji, typy produkcji oraz rok wydania.

![Zrzut ekranu 2026-06-01 222516.png](Zrzuty%20ekranu/Zad%202/Zrzut%20ekranu%202026-06-01%20222516.png)

#### Filtrowanie wierszy (np. filter lub where); 

Za pomocą filtrowania wybrano produkcje oznaczone kategorią wiekową "TV-MA", przeznaczoną dla dorosłych odbiorców.

![Zrzut ekranu 2026-06-01 222527.png](Zrzuty%20ekranu/Zad%202/Zrzut%20ekranu%202026-06-01%20222527.png)



#### Grupowanie i agregacje (np. groupBy().agg(...));

Wykonano grupowanie danych według kraju produkcji oraz zliczono liczbę produkcji przypadających na każdy kraj. 

![Zrzut ekranu 2026-06-01 222534.png](Zrzuty%20ekranu/Zad%202/Zrzut%20ekranu%202026-06-01%20222534.png)

Posortowano wyniki malejąco według liczby produkcji, aby zobaczyć jakie kraje posiadają największą liczbę filmów i seriali w zbiorze danych. 

![Zrzut ekranu 2026-06-01 222549.png](Zrzuty%20ekranu/Zad%202/Zrzut%20ekranu%202026-06-01%20222549.png)


4. Zapisz przetworzony DataFrame do innego pliku CSV lub formatu Parquet;


Zapisano przetworzony DataFrame do formatu Parquet. 

```python
# zapis wyniku
df.write.mode("overwrite").parquet(
    "/opt/spark/data/netflix_parquet"
)

spark.stop()
```

Zweryfikowano poprawność zapisu poprzez sprawdzenie obecności katalogu netflix_parquet

![Zrzut ekranu 2026-06-01 222920.png](Zrzuty%20ekranu/Zad%202/Zrzut%20ekranu%202026-06-01%20222920.png)

### Zadanie 3: 

1. Skorzystaj z RDD (Resilient Distributed Dataset) – niższego poziomu abstrakcji w Spark, aby przećwiczyć podstawowe transformacje i akcje (np. map, filter, reduce, collect). Możesz wykorzystać ten sam plik CSV, ale wczytać go jako RDD i samodzielnie parsować wiersze;

Wykonano operacje na RDD. Na początku tworzona jest sesja Spark, następnie plik CSV jest wczytywany jako RDD. W dalszej części usuwany jest nagłówek pliku, wykonywane jest parsowanie wierszy CSV, filtrowanie produkcji od 2020 roku oraz zliczanie liczby filmów i seriali. 

```python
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
```

2. Zlicz np. liczbę wierszy, sumę jakiejś kolumny, itp.;

#### Liczba wierszy

Zliczono ilość wierszy w RDD:

![Zrzut ekranu 2026-06-01 230428.png](Zrzuty%20ekranu/Zad%203/Zrzut%20ekranu%202026-06-01%20230428.png)


#### Pierwsze 10 wierszy

Pobrano pierwsze 10 rekordów ze zbioru danych:

![Zrzut ekranu 2026-06-01 230503.png](Zrzuty%20ekranu/Zad%203/Zrzut%20ekranu%202026-06-01%20230503.png)

#### Mapowanie danych

Wykonano transformacje map. Przekształcono każdy wiersz tekstowego pliku CSV na listę osobnych kolumn:

![Zrzut ekranu 2026-06-01 230515.png](Zrzuty%20ekranu/Zad%203/Zrzut%20ekranu%202026-06-01%20230515.png)

#### Filtrowanie produkcji od 2020 roku 

Zastosowano filtrowanie, które wybrało tylko te rekordy w których rok wydania jest większy lub równy 2020:

![Zrzut ekranu 2026-06-01 230527.png](Zrzuty%20ekranu/Zad%203/Zrzut%20ekranu%202026-06-01%20230527.png)

#### Zliczanie filmów i seriali

Wykonano zliczanie liczby filmów i seriali. Za pomocą map() utworzono parę w postaci (typ_produkcji, ilość), a następnie użyto reduceByKey() do zsumowania liczby produkcji. Na końcu akcja collect() pobrała wynik klastra. 

![Zrzut ekranu 2026-06-01 230534.png](Zrzuty%20ekranu/Zad%203/Zrzut%20ekranu%202026-06-01%20230534.png)


## 3. Wnioski
* W ramach ćwiczenia udało się poprawnie uruchomić instancję Apache Spark. Skonfigurowano prosty klaster składający się z węzła Master oraz Worker.
* Poprawność działania środowiska została potwierdzona poprzez uruchomienie Spark Shell oraz PySpark Shell, a także wykonanie prostych operacji na zbiorze danych.
* Wczytano dane z pliku CSV zawierającego informacje o filmach i serialach z platformy Netflix. Następnie wykonano podstawowe operacje takie jak wyświetlanie danych, sprawdzenie schematu, selekcja kolumn, filtrowanie oraz grupowanie. Operacje pokazały, że PySpark pozwala w prosty sposób analizować dane tabelaryczne i wykonywać agregacje podobne do zapytań SQL.
* Wykorzystano transformacje i akcje RDD, takie jak map, filter, count, take, reduceByKey oraz collect.
* Praca z RDD wymagała ręcznego parsowania danych, przez co była mniej wygodna niż użycia DataFrame.
* Cel ćwiczenia został osiągnięty. 