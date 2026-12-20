from pyspark.sql import SparkSession
from pyspark.sql.functions import regexp_extract
from pyspark.sql.functions import trim,lower,when,col,cast,upper,concat,lit

spark=SparkSession.builder.appName('hello').getOrCreate()

market=spark.read.csv("wfp_markets_civ.csv",header=True)

#Traitement de l'ensemble des donnees pour retirer l'espace et pour mettre tout en minuscule
for i in ["market_id","market","countryiso3","admin1","admin2","latitude","longitude"]:
    market=market.withColumn(i,lower(trim(i)))

#longitude
market=market.withColumn("longitude",col("longitude").cast("float"))
market=market.withColumn("longitude", when(
     (col("longitude") > 180) | (col("longitude") < -180) ,None
).otherwise(
col("longitude")
))

#latitude
market=market.withColumn("latitude",col("latitude").cast("float"))
market=market.withColumn("latitude", when(
     (col("latitude") > 90) | (col("latitude") < -90) ,None
).otherwise(
col("latitude")
))

#mettre le debut des lettres des differents mots en majuscule
for i in ["market","admin1","admin2"]:
    market=market.withColumn(i,concat(upper(regexp_extract(i,r"\w{1}",0)),lower(regexp_extract(i,r"\w{1}(.+)",1))))


market.drop_duplicates()
market.dropna()

market.show(200,False)