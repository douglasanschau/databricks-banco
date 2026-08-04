from pyspark.sql.functions import *

transacoes = spark.table("banco.transacoes_silver");
contas =  spark.table("banco.contas_silver");
clientes =  spark.table("banco.clientes_silver");

movimentacoes_regiao = (
    transacoes
    .join(
        contas,
        contas.id == transacoes.conta_origem_id,
        'inner'
    )
    .join(
       broadcast(clientes), 
       clientes.id == contas.cliente_id,
       'inner'
    )
    .groupBy("cidade", "estado")
    .agg(
        count("*").alias("transacoes"),
        sum("valor").alias("valor_total")
    )
)

movimentacoes_regiao.write \
                    .format("delta") \
                    .mode("overwrite") \
                    .saveAsTable("banco.movimentacao_regiao_gold")
