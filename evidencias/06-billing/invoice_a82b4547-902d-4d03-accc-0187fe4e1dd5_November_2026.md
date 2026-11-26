# Invoice — November 2026

- **Fonte:** `invoice_a82b4547-902d-4d03-accc-0187fe4e1dd5_November_2026.csv`
- **Período:** 2026-11-06 → 2026-12-01
- **Moeda:** USD

| EnvironmentID | LogicalClusterID | LogicalClusterName | Provider | Region | StartDate | EndDate | Product | Type | Price | UnitForPrice | Quantity | Unit | OriginalAmount | Discount | Total |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| env-po7312 | lkc-zmwk200 | desafio-basic | aws | us-east-1 | 11-06-2026T16:00:00 | 12-01-2026T00:00:00 | kafka | KafkaNetworkWrite | 0.050000 | $/GB | 0.881192 | GB | 0.044100 | 0.000000 | 0.044100 |
| env-po7312 | lfcp-1266rk3 | desafio-pool | aws | us-east-1 | 11-06-2026T16:00:00 | 12-01-2026T00:00:00 | flink | FlinkNumCFUs | 0.210000 | $/CFU-hour | 736.116667 | CFU-hour | 154.584500 | 0.000000 | 154.584500 |
| env-po7312 | lkc-zmwk200 | desafio-basic | aws | us-east-1 | 11-06-2026T16:00:00 | 12-01-2026T00:00:00 | tableflow | TableflowNumTopics | 0.100000 | $/Topic-hour | 492.000000 | Topic-hour | 49.200000 | 0.000000 | 49.200000 |
| | | | | | 11-06-2026T12:00:00 | 12-01-2026T00:00:00 | | FREETRIAL400 | 0.000000 | $/ | 0.000000 | | -353.553300 | 0.000000 | -353.553300 |
| env-po7312 | lcc-o3v685j | desafio-postgres-cdc | aws | us-east-1 | 11-06-2026T16:00:00 | 12-01-2026T00:00:00 | connect | ConnectNumTasks | 0.500000 | $/Task-hour | 247.000000 | Task-hour | 123.500000 | 0.000000 | 123.500000 |
| env-x0jkyg | lcc-v7wkjg5 | PostgresCdcSourceV2Connector_0 | aws | us-east-2 | 11-06-2026T16:00:00 | 12-01-2026T00:00:00 | connect | ConnectNumTasks | 0.500000 | $/Task-hour | 2.000000 | Task-hour | 1.000000 | 0.000000 | 1.000000 |
| env-x0jkyg | lcc-xqwk101 | PostgresCdcSourceV2Connector_1 | aws | us-east-2 | 11-06-2026T16:00:00 | 12-01-2026T00:00:00 | connect | ConnectNumTasks | 0.500000 | $/Task-hour | 1.000000 | Task-hour | 0.500000 | 0.000000 | 0.500000 |
| env-po7312 | lkc-zmwk200 | desafio-basic | aws | us-east-1 | 11-06-2026T16:00:00 | 12-01-2026T00:00:00 | kafka | KafkaNumCKUs | 0.135000 | $/CKU-hour | 183.000000 | CKU-hour | 24.705000 | 0.000000 | 24.705000 |
| env-po7312 | lkc-zmwk200 | desafio-basic | aws | us-east-1 | 11-06-2026T16:00:00 | 12-01-2026T00:00:00 | kafka | KafkaNetworkRead | 0.050000 | $/GB | 0.230039 | GB | 0.011400 | 0.000000 | 0.011400 |