from pyspark.sql.functions import *

transacoes = spark.table("banco.transacoes_silver");

media_canceladas = transacoes \
                   .select(
                       date_format(col("data_hora"),"yyyy-MM-dd").alias("data"),
                       col("status_id"),
                    ) \
                   .groupBy(col("data")) \
                   .agg(
                       count("*").alias("total_registros"),
                       sum(
                            when(col("status_id") == 3, 1)
                            .otherwise(0)
                        ).alias("canceladas")
                   );

media_canceladas = media_canceladas.withColumn("percentual_cancelada", 
                    round(
                        (col("canceladas") / col("total_registros") * 100), 2
                    ));

media_canceladas.write \
                .format("delta") \
                .mode("overwrite") \
                .saveAsTable("banco.media_taxa_cancelamento_gold")