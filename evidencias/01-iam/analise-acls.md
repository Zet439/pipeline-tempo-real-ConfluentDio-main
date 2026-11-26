# Evidência 1 — Service accounts e ACLs

- **Coletado em (UTC):** 2026-11-25T02:50:13Z
- **Ambiente:** `env-po7312` (`desafio-final`)
- **Cluster:** `lkc-zmwk200` (`desafio-basic`), AWS us-east-1
- **Ferramenta:** Confluent CLI v4.82.0

## Identidades do projeto

| Service account | ID | Papel | Descrição registrada |
|---|---|---|---|
| `desafio-producer` | `sa-r2g5211` | Escrita (conector CDC) | "escreve nos topicos desafio-*" |
| `desafio-consumer` | `sa-8m7wmor` | Leitura (consumidor/sink) | "le os topicos desafio-*" |

Ambas existem e correspondem aos nomes esperados (`SA_PRODUCER_NAME`/`SA_CONSUMER_NAME` no `.env`).

### Outras service accounts na organização (fora do escopo deste setup)

`payments-flink` (`sa-3ndzzgw`), `payments-cdc` (`sa-5myrryg`) e `payments-consumer` (`sa-6oy22n3`). Não fazem parte do fluxo `setup.sh` deste repositório (que cria apenas `desafio-producer`/`desafio-consumer`). Provavelmente pertencem a outra montagem/ambiente. Documentadas aqui por transparência; **não foram modificadas**.

## ACLs do produtor (`sa-r2g5211`)

| Operação | Recurso | Nome (prefixo) | Padrão |
|---|---|---|---|
| CREATE | TOPIC | `desafio` | PREFIXED |
| DESCRIBE | TOPIC | `desafio` | PREFIXED |
| WRITE | TOPIC | `desafio` | PREFIXED |
| CREATE | TOPIC | `__debezium-heartbeat` | PREFIXED |
| DESCRIBE | TOPIC | `__debezium-heartbeat` | PREFIXED |
| WRITE | TOPIC | `__debezium-heartbeat` | PREFIXED |

- Permite ao conector CDC **criar e escrever** nos tópicos do projeto (`desafio*`).
- A segunda tríade (`__debezium-heartbeat*`) é necessária porque o Debezium grava um tópico de heartbeat **fora** do prefixo do projeto; sem ela o conector ficaria `FAILED` por falta de autorização. Confere com o tópico real observado: `__debezium-heartbeat-lcc-o3v685j.desafio`.
- **Não possui** nenhuma permissão de READ: coerente com o princípio de menor privilégio (quem escreve não lê).

## ACLs do consumidor (`sa-8m7wmor`)

| Operação | Recurso | Nome (prefixo) | Padrão |
|---|---|---|---|
| DESCRIBE | TOPIC | `desafio` | PREFIXED |
| READ | TOPIC | `desafio` | PREFIXED |
| READ | GROUP | `desafio` | PREFIXED |

- Permite **ler** os tópicos `desafio*` e usar grupos de consumo `desafio*`.
- **Não possui** WRITE/CREATE: coerente com menor privilégio (quem lê não escreve).

## Conclusão

As permissões correspondem exatamente aos papéis:

- **Produtor:** somente escrita/criação/descrição em `desafio*` (+ heartbeat do Debezium). ✔
- **Consumidor:** somente leitura/descrição em `desafio*` e leitura de grupos `desafio*`. ✔

Não há permissões em excesso nem permissões ausentes para os papéis descritos.

**Estado: COLETADO**
