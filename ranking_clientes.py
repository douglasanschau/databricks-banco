from pyspark.sql.functions import col, sum, count, date_format, min, max,avg 

transacoes = spark.table("banco.transacoes_silver");
transacoes = transacoes.select(date_format("data_hora", "yyyy-MM-dd").alias('data'),        "valor") \
                        .groupBy('data') \
                        .agg(
                            count("*").alias("quantidade_transacoes"),
                            sum(col("valor")).alias("valor_total"), 
                            avg(col("valor")).alias("media_transacoes"),
                            min(col("valor")).alias("menor_transacao"),
                            max(col("valor")).alias("maior_transacao"),
                        );


transacoes.write \
          .format("delta") \
          .mode("overwrite") \
          .saveAsTable("banco.transacoes_gold");






