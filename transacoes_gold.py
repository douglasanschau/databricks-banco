from pyspark.sql.functions import *


transacoes = spark.table("banco.transacoes_silver");

fraudes = (
    transacoes.groupBy(
        "conta_origem_id", 
        window("data_hora", "5 minutes")
    )
    .agg(
        count("*").alias("quantidade")
    )
    .filter("quantidade > 10")
);

fraudes.write \
       .format("delta") \
       .mode("overwrite") \
       .saveAsTable("banco.fraudes");