from pyspark.sql.functions import *

clientes = spark.table("banco.clientes");
contas = spark.table("banco.contas");
transacoes = spark.table("banco.transacoes");

debitos_cliente = (
    transacoes.join(
        contas,
        col("contas.id") == col("transacoes.conta_origem_id"),
        how="inner"
    )
    .groupBy(col('contas.cliente_id'))
    .agg(
        sum("valor").alias("valor_origem")
    )
);

creditos_cliente = (
     transacoes.join(
        contas,
        col("contas.id") == col("transacoes.conta_destino_id"),
        how="inner"
    )
    .groupBy(col('contas.cliente_id'))
    .agg(
        sum("valor").alias("valor_destino")
    )
);


movimentacao_cliente = (
    debitos_cliente
    .join(
        creditos_cliente,
        "cliente_id",
        "inner"
    )
)

movimentacao_cliente = movimentacao_cliente.withColumn("total_movimentado", col("valor_origem") + col("valor_destino"));

movimentacao_cliente = movimentacao_cliente.orderBy(col('total_movimentado').desc());

movimentacao_cliente.write \
                    .format("delta") \
                    .mode("overwrite") \
                    .saveAsTable("banco.ranking_movimentacoes_cliente_gold")



