# Evidência 4 — Alerta de fraude no Flink

- **Coletado em (UTC):** 2026-11-25T03:12–03:14
- **Ambiente:** `env-po7312` (`desafio-final`)
- **Cluster:** `lkc-zmwk200` (`desafio-basic`), AWS us-east-1
- **Compute pool:** `desafio-pool` (`lfcp-1266rk3`), PROVISIONED, current_cfu=3/max 5
- **Statement da regra:** `fraud-detect` — **RUNNING**

## A regra

`fraud-detect` aplica `MATCH_RECOGNIZE` sobre `tx_stream`, particionado por `card_id`, com `PATTERN (T{3}) WITHIN INTERVAL '60' SECOND` e `AFTER MATCH SKIP PAST LAST ROW`. Ou seja: 3 transações do mesmo cartão em até 60 s geram 1 alerta. O campo de cartão é `card_id`; o tempo é o tempo do evento (`ts`, derivado de `created_at`).

Caminho de dados: Postgres → CDC (`desafio.public.transactions`) → `tx-stream-insert` (`TO_CHANGELOG`, só INSERT) → `tx_stream` → `fraud-detect` → `fraud_alerts`.

## Dados gerados (controlados)

Rajada de 3 transações no cartão **1**, espaçadas 10 s, mais 1 transação isolada no cartão 2 para avançar o watermark (padrão do `03_fraud_burst.sql`). IDs gerados: **2010, 2011, 2012** (cartão 1) e 2013 (cartão 2).

## Alerta real capturado (esta execução)

Tópico `fraud_alerts`, **offset 4**, `key = {card_id: 1}`:

| Campo | Valor |
|---|---|
| `card_id` (key) | 1 |
| `first_tx_id` | 2010 |
| `last_tx_id` | 2012 |
| `tx_count` | 3 |
| `first_ts` | 2026-11-25T03:12:55.545 |
| `last_ts` | 2026-11-25T03:13:15.545 |
| `total_amount` | 303 (BRL) |

## Correlação (alerta ↔ transações)

| Verificação | Resultado |
|---|---|
| Mesmo `card_id` nas 3 transações | ✔ card_id=1 (2010, 2011, 2012) |
| 3 identificadores distintos | ✔ 2010, 2011, 2012 |
| Timestamps reais | ✔ 03:12:55.545 / 03:13:05.545 / 03:13:15.545 |
| Diferença 1ª→última < 60 s | ✔ 20,0 s |
| Alerta publicado em `fraud_alerts` | ✔ offset 4 |
| `first_tx_id`/`last_tx_id` do alerta batem com a rajada | ✔ 2010 e 2012 |
| Soma dos valores | ✔ 100+101+102 = 303 = `total_amount` |

A correlação é direta porque o alerta carrega `first_tx_id`/`last_tx_id` e `card_id`, que coincidem com as transações de origem lidas tanto no Postgres quanto no tópico CDC.
