from pyspark.sql import SparkSession
from pyspark.sql.functions import col , avg , min , max , count
from pyspark.sql.types import StructType , StructField
from pyspark.sql.types import IntegerType , StringType , DoubleType ,TimestampType

#CreationdelasessionSpark
spark=SparkSession.builder\
.appName("TPPySparkStructuredStreaming-CapteursHDFS")\
.getOrCreate()
spark.sparkContext.setLogLevel("WARN")
#DefinitionduschemaexplicitedesfichiersCSV
schema_capteurs=StructType([
StructField("id",IntegerType(),True),
StructField("timestamp",TimestampType(),True),
StructField("capteur",StringType(),True),
StructField("valeur",DoubleType(),True),
StructField("unite",StringType(),True)
])
#CheminsHDFS
source_path = "hdfs://namenode:8020/streaming/capteurs"
checkpoint_stats="hdfs://namenode:8020/streaming/checkpoints/capteurs_stats"
checkpoint_alertes="hdfs://namenode:8020/streaming/checkpoints/capteurs_alertes"
output_alertes = " hdfs ://namenode:8020/streaming/output/alertes "
#LecturedufluxdepuisHDFS
df_stream=spark.readStream\
.option("header","true")\
.option("maxFilesPerTrigger",1)\
.schema(schema_capteurs)\
.csv(source_path)
#Affichageduschema
df_stream.printSchema()
#Calculdesstatistiquesparcapteur
stats_capteurs=df_stream.groupBy("capteur")\
.agg(
avg("valeur").alias("moyenne_valeur"),
min("valeur").alias("valeur_min"),
max("valeur").alias("valeur_max"),
count("*").alias("nombre_mesures")
)
#Detectiondesvaleursanormales
seuil_anomalie=35.0
alertes=df_stream.filter(col("valeur")>seuil_anomalie)\
.select(
"id",
"timestamp",
"capteur",
"valeur",
"unite"
)
#Ecrituredesstatistiquesdanslaconsole
query_stats=stats_capteurs.writeStream\
.outputMode("complete")\
.format("console")\
.option("truncate","false")\
.option("checkpointLocation",checkpoint_stats)\
.trigger(processingTime="10 seconds")\
.start()
#Ecrituredesalertesdanslaconsole
query_alertes = alertes . writeStream \
. outputMode (" append ") \
. format (" parquet ") \
. option (" path ", output_alertes ) \
. option (" checkpointLocation ", checkpoint_alertes ) \
. trigger ( processingTime ="10 seconds ") \
. start ()
#Attendrel’arretdestraitements
spark.streams.awaitAnyTermination()