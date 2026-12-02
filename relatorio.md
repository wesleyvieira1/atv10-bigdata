# Relatório — PostgreSQL 18 por dentro (D1–D6)

**Disciplina:** GDCOC0098 · Big Data — exercício "Seu data engine por dentro" (seção 12)
**Engine:** PostgreSQL 18.7 (`pgvector/pgvector:pg18`), um nó, em Docker
**Reprodução:** `./run.sh` (ver README). Todos os números abaixo saíram da execução gravada em `outputs/`.

---

## 0. Método

Montei um laboratório que recria o cluster do zero a cada execução e imprime cada comando
com a sessão que o executou (`[A]`, `[B]`, `[obs]`) e a resposta real do servidor. Para que
os "antes e depois" sejam causados pelo experimento e não pelo motor, os checkpoints ficaram
manuais (`checkpoint_timeout = 1h`) e o autovacuum foi desligado *por tabela* nas tabelas de
demonstração. As ferramentas são as da tabela "Ferramentas para olhar por dentro" da aula
(`pageinspect`, `pgstattuple`, `pg_waldump`, `pg_stat_user_tables`, `age(relfrozenxid)`),
mais `pg_walinspect`, `pg_buffercache` e `EXPLAIN (ANALYZE, BUFFERS, WAL)`.

A leitura usada em todo o trabalho é a da aula: **(A320, 2026-11-20 10:00, temp = 27.9)**,
corrigida depois para **28.4**.

---

## D1 — Estrutura física (`outputs/D1.txt`)

**Pergunta:** como a leitura fica armazenada?

**Evidência.** A tabela `inmet` é o arquivo `base/16384/<relfilenode>`, com 8192 B (uma página)
depois do `CHECKPOINT`. O `page_header` mostra `lower = 28` e `upper = 8144`: 24 B de
cabeçalho mais um *line pointer* de 4 B crescendo do início da página, e a tupla começando no
byte 8144, perto do fim. O espaço livre fica no meio, como nos itens ① e ② da Figura 2.

`heap_page_items` mostra a tupla em `ctid (0,1)` com `lp_len = 46`, `t_hoff = 24` e
`xmin = <XID do INSERT>`, `xmax = 0`. Com `tuple_data_split` decodifiquei cada coluna a partir
dos bytes:

| coluna | bytes no heap | interpretação |
|---|---|---|
| estacao | `0b 41 33 32 30` | varlena curta: cabeçalho 0x0b = 5 B → "A320" |
| ts | `00e86a13b1030300` | int64 LE = 848 484 000 000 000 µs desde 2000-01-01 → 2026-11-20 10:00 UTC |
| temp | `3333df41` | float4 LE = 27.899999… |
| umid | `4e00` | int2 = 78 |
| obs | — | NULL: só um bit em `t_bits`, nenhum byte gravado |

Entre "A320" e o timestamp aparecem 3 B de *padding*, porque `int8` exige alinhamento de 8.
Comparei os mesmos 46 B lidos com `pg_read_binary_file` direto do arquivo no disco com a página
devolvida por `get_raw_page`, e eles são **idênticos** (`arquivo_igual_a_pagina = true`).

O índice B-tree `(estacao, ts)` é **outro arquivo**. Sua única entrada guarda a chave e o TID
`(0,1)`, sem nenhuma informação de visibilidade. Isso explica por que, no PostgreSQL, quem chega
pelo índice ainda precisa consultar o heap (seção 2.1).

**TOAST.** Um texto repetitivo de 5200 B foi comprimido com pglz para 82 B e ficou dentro da
página. Um texto aleatório de 6400 B, que não comprime, foi para `pg_toast_<oid>` em 4 *chunks*,
e a tupla no heap guarda só um ponteiro (`HASEXTERNAL`, `lp_len = 64`).

**Conceito.** O heap guarda as linhas sem ordem por chave e as endereça por TID
(página, line pointer). Os métodos de acesso ficam em arquivos separados. A tupla de 46 B mais
o line pointer de 4 B ocupam **50 B físicos para 19 B lógicos**, antes de qualquer índice. É o
primeiro termo da conta **M**, medido em escala em D5.

---

## D2 — Escrita e durabilidade (`outputs/D2.txt`)

**Pergunta:** qual log protege a escrita? O que acontece num `kill -9`?

**O WAL de uma linha.** Logo após um `CHECKPOINT`, um único INSERT gerou `Heap/INSERT`
(214 B, dos quais 160 B de *full-page image*), `Btree/INSERT_LEAF` com FPI e
`Transaction/COMMIT`, num total de **496 B de WAL**. O mesmo INSERT repetido sem checkpoint no
meio gerou **192 B**, sem FPI. Mostrei a mesma faixa de LSN de duas formas: via SQL
(`pg_get_wal_records_info`) e lendo os segmentos em `pg_wal` com `pg_waldump`. É o item ⑧d da
Figura 2: a primeira mudança de uma página após o checkpoint vai inteira para o log, para
sobreviver a uma gravação de 8 KB feita pela metade.

**O log crescendo.** Inseri 200 mil linhas em 20 transações: o LSN avançou cerca de 31 MB e
`pg_ls_waldir` passou de 2 para 3 segmentos de 16 MB. No mesmo momento, `pg_buffercache`
mostrava **~1667 páginas sujas** da tabela ainda em `shared_buffers`. Ou seja, os dados ainda
não estavam nos arquivos da tabela, só no WAL (que recebeu fsync a cada COMMIT).

**O crash.** Deixei uma transação em andamento (`BEGIN; INSERT 5000 linhas; pg_sleep`), com
`pg_xact_status = in progress`, e matei o postmaster com `docker kill --signal=SIGKILL`
(exit code 137). Ao religar, o log do servidor registrou:

```
database system was not properly shut down; automatic recovery in progress
redo starts at 0/1D52C18
redo done at 0/3DCDF80 ... elapsed: 0.13 s
```

| verificação | antes do crash | depois do recovery |
|---|---|---|
| linhas comitadas | 200 003 | 200 003 |
| soma(temp) | 5 497 120.0 | 5 497 120.0 |
| linhas visíveis da transação em voo | 0 | 0 |

O detalhe mais interessante: **4990 das 5000 tuplas da transação abortada estão fisicamente no
heap** depois do recovery, porque o redo reaplicou o WAL delas. `pg_xact_status` responde
`aborted`, então elas são invisíveis. As 10 que faltam ainda estavam nos WAL buffers. Como a
transação não comitou, nada obrigou o flush, e a perda é irrelevante.

**Conceito.** O PostgreSQL faz recovery **redo-only** (ARIES sem undo). Não há undo log: o
"desfazer" de uma transação perdida é um status de 2 bits no `pg_xact`, e as tuplas viram lixo
para o VACUUM. O que garante a durabilidade é o WAL com fsync no COMMIT, mais checkpoints e
full-page writes. **Limitação honesta:** `kill -9` não apaga o cache de páginas do SO, então este
teste não exercita o `fsync`. Para isso seria preciso derrubar a VM inteira.

---

## D3 — Concorrência e versões (`outputs/D3.txt`)

**Pergunta:** reproduzir as sessões A e B da seção 2.2.

**O roteiro t1–t7 rodou exatamente como na aula.** A executou `BEGIN` e o UPDATE para 28.4.
B, em REPEATABLE READ, tirou o snapshot `X:X:`: o XID de A é ≥ `xmax` do snapshot, logo é
"futuro" para B. Em t4, B leu `(0,1) | xmin | xmax = XID de A | 27.9` **sem esperar**. Depois do
COMMIT de A, B continuou vendo 27.9 em t6 (o snapshot é o de t2), enquanto uma sessão nova em
READ COMMITTED já via `(0,2) | 28.4`.

**Onde fica a versão antiga:** na mesma página do heap. O raio-X durante a transação mostra
as duas versões lado a lado:

```
lp 1  xmin=…  xmax=A  t_ctid=(0,2)  HOT_UPDATED
lp 2  xmin=A  xmax=0  t_ctid=(0,2)  UPDATED,HEAP_ONLY
```

A linha inteira foi copiada (46 B) para mudar 4 B. O índice continuou com uma entrada,
apontando para `(0,1)`: foi um **HOT update**, e um `Index Scan` chega a `(0,2)` seguindo o
`t_ctid`. Já um UPDATE na coluna indexada `ts` criou uma segunda entrada no B-tree
(`n_tup_hot_upd = 0`). É exatamente a regra da seção 2.4.

**ROLLBACK.** A tupla com 99.9 ficou na página (`lp 3`), com `pg_xact_status = aborted`. O
rollback foi instantâneo e deixou resíduo para o VACUUM.

**Dois escritores:**

| B em | o que aconteceu | resultado |
|---|---|---|
| READ COMMITTED | B ficou bloqueado (`wait_event = transactionid`, `pg_blocking_pids = {A}`, `ShareLock` não concedido em `pg_locks`). Após o COMMIT de A, B reavaliou a versão nova (EvalPlanQual) e aplicou +0.5 | 27.9 → 28.4 → **28.9** |
| REPEATABLE READ | B esperou e, após o COMMIT de A, recebeu `ERROR: could not serialize access due to concurrent update (40001)` | **28.4**; a aplicação deve repetir |

A versão final no caso RC tem `xmax = xmin = XID de B` com `XMAX_LOCK_ONLY`. É o lock de linha
que B tomou ao reavaliar, herdado pela versão nova. Não é uma exclusão.

Também reproduzi o **lost update de aplicação**: ler, calcular no cliente e gravar, em READ
COMMITTED, terminou em 28.4 em vez de 28.9. Com `SELECT … FOR UPDATE`, B bloqueou até A
terminar e o resultado ficou correto (28.9).

**Conceito.** MVCC no heap: leitor e escritor nunca se bloqueiam, escritor e escritor se
bloqueiam por XID, e as versões convivem na própria página ligadas por `t_ctid`. Isso é a conta
U (linha inteira nova) e a conta M (versões mortas até o VACUUM) da seção 1.1.

---

## D4 — Limpeza (`outputs/D4.txt`)

**Pergunta:** quem remove o que ficou velho? Mostrar antes e depois com números.

Medições na tabela `d4` (100 mil linhas, `pgstattuple` + `pgstatindex`):

| momento | tamanho | vivas | mortas | % livre | folhas pk |
|---|---|---|---|---|---|
| carga inicial + VACUUM | 9.6 MB | 100 000 | 0 | 0.9 | 274 |
| após 2 × UPDATE em tudo | 28.9 MB | 100 000 | 100 000 | 32.5 | 567 |
| VACUUM com transação longa aberta | 33.8 MB | 100 000 | **50 000** | 57.3 | 577 |
| VACUUM depois de fechar a transação | 33.8 MB | 100 000 | 0 | **71.4** | 577 |
| novo UPDATE em tudo | **33.8 MB** | 100 000 | 100 000 | 43.2 | 577 |
| VACUUM FULL | 9.6 MB | 100 000 | 0 | 0.9 | 274 |

O que os números mostram:

1. **O arquivo triplicou** com duas rodadas de UPDATE. `pgstattuple` conta 100 mil mortas, não
   200 mil: o segundo UPDATE fez *page pruning* nas páginas cheias e já recolheu as mortas da
   primeira rodada. `n_dead_tup` continua dizendo 200 000, porque é um contador estatístico que
   não enxerga o pruning. Lição prática: meça bloat com `pgstattuple`.
2. **Uma transação aberta segura a limpeza.** Com uma sessão "longa" em REPEATABLE READ, o
   `VACUUM VERBOSE` registrou `50000 are dead but not yet removable` e
   `removable cutoff = backend_xmin` dessa sessão. É o mecanismo de bloat e de bloqueio do
   freeze descrito no quadro "Por que o freeze às vezes não aconteceu".
3. **VACUUM devolve espaço à página, não ao disco.** As mortas foram para 0, mas o tamanho ficou
   em 33.8 MB e o espaço virou "% livre". O UPDATE seguinte *reusou* esse espaço: o arquivo não
   cresceu.
4. **VACUUM FULL reescreve a tabela** num novo relfilenode, com lock exclusivo, e volta aos
   9.6 MB. Em produção usa-se `pg_repack`, e o PostgreSQL 19 traz o `REPACK` nativo.
5. **Pruning em cadeia HOT:** depois de três HOT updates, o VACUUM transformou o `lp 1` em
   `REDIRECT` e as versões intermediárias em `UNUSED`. O índice continua apontando para
   `(0,1)` e chega à versão viva sem ter sido alterado.
6. **Freeze:** depois de consumir 3000 XIDs, `age(relfrozenxid) = 3001`. Depois de
   `VACUUM (FREEZE)`, a idade caiu para **0** e a tupla viva passou a ter `XMIN_FROZEN`. É a
   defesa contra o wraparound da seção 2.3.

---

## D5 — Posição RUM (`outputs/D5.txt`)

**U, a amplificação de escrita.** Fiz UPDATE de 2000 linhas espalhadas (1 em cada 10), medido
com `EXPLAIN (ANALYZE, BUFFERS, WAL)` e `/proc/<pid>/io` do backend. Os bytes lógicos alterados
são 4 B (temp) ou 8 B (ts) por linha.

| cenário | HOT | WAL/linha | FPI | U (só WAL) | U (WAL + páginas sujas) |
|---|---|---|---|---|---|
| temp, fillfactor 70, logo após CHECKPOINT | 2000 | 1098 B | 352 | 275× | 635× |
| temp, fillfactor 70, em regime | 2000 | **86 B** | 0 | **22×** | 22× |
| temp, fillfactor 100 (página cheia) | 0 | **1643 B** | 330 | 411× | **782×** |
| ts (coluna indexada), fillfactor 70 | 0 | 524 B | 79 | 65× | 115× |

O `wchar` do `/proc/<pid>/io` do backend também foi registrado, mas **não** serve como medida de
U: parte do WAL é gravada em segundo plano pelo walwriter, e o wchar variou entre execuções
(numa delas foi 1.0 MB para 2.2 MB de WAL). A medida estável é o `WAL Bytes` do EXPLAIN. Duas
alavancas da Figura 1 aparecem medidas: **fillfactor < 100 + HOT** derruba U de 782× para 22×,
e **checkpoints mais espaçados** amortizam as FPIs, que são o maior termo depois de um
checkpoint.

**M, a amplificação de espaço.** Série temporal de 1 milhão de leituras (100 estações ×
10 000 horas, em ordem de tempo), com 18 B lógicos por linha:

| objeto | tamanho | ÷ lógico |
|---|---|---|
| heap | 49.8 MB | **2.90×** |
| heap com colunas reordenadas (ts, temp, umid, estacao) | 49.8 MB | 2.90× |
| B-tree (estacao, ts) | 30.1 MB | 1.75× |
| B-tree (ts) | 6.55 MB | 0.38× |
| BRIN (ts) | **24 kB** | 0.001× |

Reordenar as colunas tirou 3 B de padding interno (`lp_len` 46 → 43), mas o heap não diminuiu:
cada tupla é alinhada a 8 B (MAXALIGN), então as duas viram 48 B. Registro esse resultado
negativo porque ele corrige uma "dica" comum que nem sempre vale. Heap mais B-tree dá **M = 4.65×**,
e a D4 mostrou que o bloat pode multiplicar isso por 3.

**R, a amplificação de leitura.** Páginas tocadas segundo `EXPLAIN BUFFERS`. Cada método foi
isolado com `DROP INDEX … ; ROLLBACK`.

| consulta | plano | linhas | páginas | R (bytes lidos ÷ bytes úteis) |
|---|---|---|---|---|
| pontual (A320, ts) | Index Scan B-tree | 1 | 4 | 1820× |
| 1 dia, todas as estações | Index Scan B-tree(ts) | 2400 | 20 | **4×** |
| 1 dia, todas as estações | Bitmap Heap ← BRIN(ts) | 2400 | 133 | 25× |
| 1 dia, todas as estações | Seq Scan | 2400 | 6370 | 1208× |
| 1 estação, 1 ano | Index Scan B-tree(estacao, ts) | 8760 | 5616 | 292× |

A busca pontual repete o exemplo "R ≈ 300×" da seção 1.1: raiz, nível interno e folha do B-tree,
mais uma página de heap, para uma linha. O número sai maior porque aqui a linha útil tem 18 B.
Na faixa por tempo, o BRIN lê o bloco de 128 páginas que contém o dia (25×), contra 20 páginas
do B-tree (4×), com um índice **280× menor**: é a troca R ↔ M da conjectura RUM, medida. A
consulta "1 estação em 1 ano" mostra que R depende da **correlação física**
(`correlation(ts) = 1.0`, `correlation(estacao) = 0.01`): cada linha da estação está numa página
diferente.

**Posição no triângulo.** O PostgreSQL fica **perto do vértice R** na configuração típica (heap
+ B-tree, otimizador por custo) e **paga em U** (22× a 782×, conforme HOT e checkpoint) **e em M**
(2.9× só de heap, 4.65× com índice, mais o bloat). É a posição ① da Figura 1. As setas da
figura foram medidas: fillfactor + HOT reduzem U, e o BRIN reduz M pagando em R.

---

## D6 — Uma extensão: busca textual (`outputs/D6.txt`)

Escolhi **FTS** (`tsvector` gerado com a configuração `portuguese` + índice **GIN**) e incluí um
anexo curto com **pgvector/HNSW** para mostrar que a conclusão vale também para vetores.

**Onde o índice mora?** `materiais_tsv` é uma relação comum (`pg_am.amname = gin`, arquivo
`base/16384/<relfilenode>`, 1848 kB, 234 páginas no mesmo `shared_buffers`). O
`gin_metapage_info` mostra 5039 lexemas e a *pending list* (`fastupdate`). O índice HNSW do
pgvector também é uma relação em `pg_am` (`amname = hnsw`). Não existe processo à parte: tudo
passa pelo mesmo buffer pool e pelo mesmo WAL (padrão B da seção 07).

**Ele é atualizado junto com o dado?** Sim, na mesma transação:

| passo | resultado |
|---|---|
| A insere e busca na mesma transação | encontrado, via `Bitmap Index Scan on materiais_tsv` |
| B busca antes do COMMIT de A | não encontrado. A entrada já está no GIN (`n_pending_tuples = 1`), mas o heap filtra pelo xmin |
| B busca logo depois do COMMIT | encontrado |
| A insere e faz ROLLBACK | some da busca, embora a entrada continue na pending list (`n_pending_tuples` 1 → 2) |
| 500 ciclos "grava em A, COMMIT, busca em B na hora" | **0 misses** (mediana 0.37 ms, p99 0.87 ms) |
| pgvector: vizinho exato antes / depois do COMMIT | invisível / visível na hora. Após o DELETE, sai do resultado, mas continua como tupla morta até o VACUUM |

**Custos herdados.** A pending list chegou a 502 entradas em 7 páginas e foi incorporada em lote
(`gin_clean_pending_list`). Entradas de linhas abortadas ou apagadas continuam no índice até o
VACUUM, e o `ts_rank` não é BM25 (não usa IDF). É a ideia 3 da síntese: "recursos novos herdam
os defeitos antigos". A busca é transacional como o resto do motor e paga o mesmo VACUUM no
mesmo nó.

---

## Síntese

| pergunta da aula | resposta medida no PostgreSQL |
|---|---|
| Estrutura | heap de páginas de 8 KB, sem ordem; TID = (página, lp); índices em arquivos separados, sem visibilidade |
| Durabilidade | WAL com fsync no COMMIT + FPI; recovery redo-only; abortar = status no `pg_xact` |
| Versões | no próprio heap, ligadas por `t_ctid`; HOT evita tocar o índice |
| Limpeza | pruning + VACUUM (reuso, não encolhe), VACUUM FULL/REPACK (encolhe), FREEZE (wraparound) |
| RUM | perto de R; paga U (22×–782×) e M (2.9×–4.65×, mais bloat) |
| Extensão | GIN/HNSW em páginas do próprio banco; consistência transacional (0 misses); herda o VACUUM |

A frase da aula que o laboratório confirma é *"a estrutura de base decide o resto"*. O mesmo
`xmin/xmax` no cabeçalho de cada tupla explica por que leitores não bloqueiam (D3), por que o
rollback é instantâneo e o recovery não tem undo (D2, D3), por que existe VACUUM e freeze (D4),
por que U e M são o preço (D5) e por que a busca textual e a vetorial são transacionais e herdam
o VACUUM (D6).
