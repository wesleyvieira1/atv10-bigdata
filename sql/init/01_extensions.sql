-- Ferramentas para "olhar por dentro" (seção 12 da aula) + extensões de D6.
CREATE EXTENSION IF NOT EXISTS pageinspect;   -- heap_page_items, bt_page_items, gin_metapage_info
CREATE EXTENSION IF NOT EXISTS pgstattuple;   -- bloat: tuplas mortas e espaço livre
CREATE EXTENSION IF NOT EXISTS pg_walinspect; -- registros do WAL via SQL (pg_waldump em SQL)
CREATE EXTENSION IF NOT EXISTS pg_buffercache;
CREATE EXTENSION IF NOT EXISTS vector;        -- pgvector (D6b)
