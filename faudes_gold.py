canais = spark.table("banco.canais_bronze");
clientes = spark.table("banco.clientes_bronze");
contas = spark.table("banco.contas_bronze");
status_transacao = spark.table("banco.status_transacao_bronze");
tipos_transacao = spark.table("banco.tipos_transacao_bronze");
transacoes = spark.table("banco.transacoes_bronze");

canais = canais.dropDuplicates();
canais = canais.dropna(subset=["descricao"]);

clientes = clientes.dropDuplicates();
clientes = clientes.dropna(subset=["cpf"]);

contas = contas.dropDuplicates();
contas = contas.dropna(subset=["cliente_id"]);
contas = contas.dropna(subset=["agencia"]);

status_transacao = status_transacao.dropDuplicates();
status_transacao = status_transacao.dropna(subset=["descricao"]);

tipos_transacao = tipos_transacao.dropDuplicates();
tipos_transacao = tipos_transacao.dropna(subset=["descricao"]);

transacoes = transacoes.dropDuplicates();
transacoes = transacoes.dropna(subset=["conta_origem_id"]);
transacoes = transacoes.dropna(subset=["conta_destino_id"]);

canais.write \
      .format("delta") \
      .mode("overwrite") \
      .saveAsTable("banco.canais_silver");

clientes.write \
      .format("delta") \
      .mode("overwrite") \
      .saveAsTable("banco.clientes_silver");

contas.write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable("banco.contas_silver");

status_transacao.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("banco.status_transacao_silver");

tipos_transacao.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("banco.tipos_transacao_silver");

transacoes.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("banco.transacoes_silver");