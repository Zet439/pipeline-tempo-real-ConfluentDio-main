# Evidência 5 — teardown

Abaixo o teardown com chaves api usadas invalidadas, environment list e api-key omitidos pois haviam outros projetos listados:

>> 1/6 Parar statements Flink (cobram CFU enquanto rodam)
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "workspace-2026-11-16-002900-cb92aee5-5f0e-4bb5-afb5-65fcc41c93e2".
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "workspace-2026-11-16-002900-1accfaf9-3505-4907-899a-4c467ec0b350".
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "workspace-2026-11-16-002900-97c2ef0e-bd16-4e32-810e-32ef6e1d6383".
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "tx-stream-insert".
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "workspace-2026-11-16-002900-3fc32f7e-d11d-42c5-b5eb-3de14d38d0bd".
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "fraud-detect".
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "workspace-2026-11-16-002900-d4c6537b-0b41-42ec-a19b-ec4bf81419e2".
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "tx-enrich".
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "i-s-ba363cce-a74a-4309-8e96-e16bf5e71167".
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "i-s-7f4a2b87-7736-4aea-90b7-4e209eaa93db".
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "i-s-de0f370b-7871-4973-a812-4fd98d18b71d".
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "i-s-bcc13854-3543-47d5-a2af-17b0574b5065".
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "workspace-2026-11-15-235648-dfae6fab-e42a-4dd9-be90-09f2a35472b8".
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "i-s-topic-names-1587dd14-c819-4d16-99f4-dacb345daff0".
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "workspace-2026-11-15-235648-6a30e267-acda-4d91-bb1d-3d2f3c0a2bb7".
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "workspace-2026-11-15-235648-0adb5e67-4ccc-4255-80cf-0cfa3ac6a748".
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "workspace-2026-11-15-235648-1c38d98c-d31a-4b5f-acd7-dd9109eac274".
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "workspace-2026-11-15-235648-895586a1-7306-449b-b487-38fd2c0255ce".
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "tableflow-alter-340b8f01-4283-4c8f-b50e-14f335ab33ec-a".
No Flink endpoint is specified, defaulting to public endpoint: https://flink.us-east-1.aws.confluent.cloud
Deleted Flink SQL statement "tableflow-alter-82a6ee8f-8150-43f0-bdc9-9d47a830b1a0-a".
>> 2/6 Remover conectores
Deleted connector "lcc-o3v685j".
>> 3/6 Remover o replication slot e a publication no Postgres (slot órfão retém WAL e enche o disco)
/usr/bin/psql: line 13: /etc/sysconfig/postgresql: No such file or directory
DROP PUBLICATION
/usr/bin/psql: line 13: /etc/sysconfig/postgresql: No such file or directory
Slots restantes no Postgres: 0
>> 4/6 Apagar API keys (Cloud, Tableflow e Kafka). Chaves já apagadas dão erro, ignorado de propósito.
Deleted API key "************" (Tableflow).
Deleted API key "************" (Kafka, desafio-producer).
>> 5/6 Apagar as service accounts (pertencem à organização: sobrevivem ao environment)
Deleted IAM service account "sa-r2g5211".
Deleted IAM service account "sa-8m7wmor".
>> 6/6 Deletar o environment (leva cluster, Schema Registry, compute pools e tópicos)
Deleted environment "env-po7312".
>> Verificação (não deve restar nada do projeto)
--- confluent environment list
        
--- confluent api-key list
        
Teardown concluído. Confira os custos em 2-3 dias: confluent billing cost list --start-date 2026-10-27 --end-date <hoje>
