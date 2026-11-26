# Evidência 2 — Compatibilidade de schemas Avro

- **Coletado em (UTC):** 2026-11-25T02:50:13Z
- **Ambiente:** `env-po7312` (`desafio-final`)
- **Cluster:** `lkc-zmwk200` (`desafio-basic`), AWS us-east-1
- **Schema Registry:** Stream Governance `ESSENTIALS`
- **Ferramenta:** Confluent CLI v4.82.0

## Subject avaliado

- **Subject:** `desafio.public.customers-value`
- **Tipo de schema:** Avro (envelope Debezium com `before`/`after`/`source`/`op`)
- **Versão base do teste:** `latest`
- **Compatibilidade do subject:** não há override de nível no subject (`configuration describe --subject` retorna "does not have subject-level compatibility configured").
- **Compatibilidade efetiva (herdada do top-level):** **BACKWARD**
  - Verificado com: `confluent schema-registry configuration describe` → `Compatibility Level = BACKWARD`.

Nenhum nível de compatibilidade foi alterado. Todos os testes usaram o endpoint de **validação** (`schema compatibility validate`), que não registra novas versões nem altera o subject.

## Resultados reais

| Caso | Arquivo | Mudança | `is_compatible` | Esperado sob BACKWARD |
|---|---|---|---|---|
| Adição de campo **opcional com default** | `customers-add-optional.avsc` | `+loyalty_tier: ["null","string"] default null` | **true** | true ✓ |
| Adição de campo **obrigatório sem default** | `customers-add-required.avsc` | `+loyalty_tier: string` (sem default) | **false** | false ✓ |
| Remoção de campo obrigatório | `customers-remove-required.avsc` | `-email` | **true** | true ✓ |

## Interpretação

Sob **BACKWARD** (consumidor novo deve ler dados antigos):

- **Adicionar campo opcional com default → compatível.** O consumidor novo, ao ler um registro antigo sem o campo, usa o default. (aceitação de campo com default).
- **Adicionar campo obrigatório sem default → incompatível.** Não há como preencher o campo ausente em dados antigos. É a evidência real de **rejeição** salva em `rejeicao-remocao-campo-obrigatorio.json`.
- **Remover campo → compatível.** O consumidor novo ignora o campo ausente.
