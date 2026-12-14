from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("AnalyseVentes")
    .getOrCreate()
)

df = spark.createDataFrame(
    [
        ("Nanterre", 150),
        ("Lille", 200),
        ("Nanterre", 300),
        ("Lille", 100)
    ],
    ["ville", "montant"]
)

df.groupBy("ville").sum("montant").show()

spark.stop()
