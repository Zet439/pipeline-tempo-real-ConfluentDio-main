-- Evidência 3 — operações CDC executadas no Postgres (Neon), db pipeline-pagamentos
-- Coletado em (UTC): 2026-11-25T03:00..03:08
-- Conexão: psql como PG_ADMIN_USER (cdc_user), PGSSLMODE=require
-- Tabela: public.transactions (PK transaction_id, REPLICA IDENTITY FULL)

-- ===== transaction_id 2005 (marcador amount 777.77) =====
INSERT INTO transactions (card_id, account_id, merchant_id, amount, currency, status, created_at)
VALUES (1, 1, 1, 777.77, 'USD', 'APPROVED', now()) RETURNING transaction_id;  -- => 2005

UPDATE transactions SET status='DECLINED', amount=888.88 WHERE transaction_id=2005;

DELETE FROM transactions WHERE transaction_id=2005;
