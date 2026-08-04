canais = spark.table("banco.canais");
clientes = spark.table("banco.clientes");
contas = spark.table("banco.contas");
status_transacao = spark.table("banco.status_transacao");
tipos_transacao = spark.table("banco.tipos_transacao");
transacoes = spark.table("banco.transacoes");

canais.write \
      .format("delta") \
      .mode("overwrite") \
      .saveAsTable("banco.canais_bronze");

clientes.write \
      .format("delta") \
      .mode("overwrite") \
      .saveAsTable("banco.clientes_bronze");

contas.write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable("banco.contas_bronze");

status_transacao.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("banco.status_transacao_bronze");

tipos_transacao.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("banco.tipos_transacao_bronze");

transacoes.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("banco.transacoes_bronze");
