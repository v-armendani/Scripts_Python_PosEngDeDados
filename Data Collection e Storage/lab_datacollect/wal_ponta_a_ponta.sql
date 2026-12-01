-- =============================================================================
-- WAL do PostgreSQL de ponta a ponta
--
-- Roteiro didático que acompanha o caminho de uma alteração pelo WAL:
--   configuração -> LSN e segmentos -> registros de uma transação -> ROLLBACK
--   -> full page write -> tabela UNLOGGED -> checkpoint/recuperação
--   -> decodificação lógica (base do CDC) -> retenção por slot -> estatísticas
--
-- Conceito central:
--   O WAL (Write-Ahead Log) é um log sequencial e apenas de inserção. Toda
--   alteração em página de dados é descrita primeiro no WAL e só depois aplicada
--   aos arquivos de dados. A regra "log antes do dado" garante:
--     - durabilidade: o COMMIT é confirmado quando o registro de COMMIT chega ao
--       disco, mesmo que as páginas alteradas ainda estejam só em memória;
--     - recuperação: após um crash, o WAL é reaplicado a partir do último
--       checkpoint e reconstrói o estado consistente;
--     - replicação: réplicas físicas recebem o WAL bruto; réplicas lógicas e
--       ferramentas de CDC (Debezium) recebem o WAL decodificado em linhas.
--
-- SQL puro (sem meta-comandos do psql): roda no DBeaver e no psql.
--   DBeaver: conexão em auto-commit, "Execute SQL Script" (Alt+X); cada SELECT
--            abre uma aba de resultado. Também é possível executar seção a seção.
--   psql:    docker cp demos/wal_ponta_a_ponta.sql lab-postgres:/tmp/wal_ponta_a_ponta.sql
--            docker exec -it lab-postgres psql -U lab_admin -d lab_source -f /tmp/wal_ponta_a_ponta.sql
--            (A cópia do arquivo evita que o pipe do PowerShell 5.1 corrompa os acentos.)
--
-- O script inteiro precisa rodar na MESMA sessão: os LSNs e xids capturados ficam
-- na tabela temporária "marco", que só existe na conexão que a criou.
--
-- Requisitos: superusuário (pg_walinspect e CHECKPOINT) e wal_level=logical.
--
-- Escopo do que é afetado:
--   - Cria e remove o schema demo_wal (tabelas fictícias + extensão pg_walinspect).
--   - Cria e remove o slot lógico demo_wal_slot. Ele é TEMPORÁRIO: se o script
--     falhar no meio, o slot some quando a sessão termina e não retém WAL.
--   - CHECKPOINT e pg_switch_wal() agem sobre o cluster inteiro (inofensivo no lab).
--   - As tabelas de demo_wal entram na publicação FOR ALL TABLES do CDC; se um
--     conector Debezium estiver ativo, ele também receberá esses eventos.
--
-- Idempotente: pode ser reexecutado; começa limpando o que sobrou de execuções
-- anteriores. Se outro processo estiver escrevendo no banco (ex.: populate), os
-- totais globais variam, por isso as consultas filtram pelo xid da transação.
--
-- Glossário rápido:
--   LSN  (Log Sequence Number): posição em bytes dentro do fluxo do WAL, no
--        formato X/Y (32 bits altos / 32 bits baixos). Cresce sempre.
--   xid  (transaction id): identificador atribuído a uma transação na primeira
--        escrita. Transações só de leitura não recebem xid.
--   segmento: arquivo físico em pg_wal (16 MB por padrão) que guarda um trecho
--        contínuo do WAL.
--   rmgr (resource manager): subsistema dono do registro (Heap, Btree,
--        Transaction, XLOG, Standby...). Cada um sabe reaplicar os próprios registros.
--   FPI  (full page image): cópia integral de uma página de 8 KB embutida no WAL.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 0. Limpeza de execuções anteriores
--   Garante a idempotência: um slot esquecido continuaria retendo WAL e um
--   schema remanescente faria os CREATE seguintes falharem.
-- -----------------------------------------------------------------------------
SELECT pg_drop_replication_slot(slot_name)
FROM pg_replication_slots
WHERE slot_name = 'demo_wal_slot';

DROP SCHEMA IF EXISTS demo_wal CASCADE;
CREATE SCHEMA demo_wal;

-- pg_walinspect (contrib, PG15+) lê os registros do WAL via SQL, sem depender
-- do utilitário de linha de comando pg_waldump.
-- Instalada dentro de demo_wal para sair junto na limpeza final.
CREATE EXTENSION pg_walinspect SCHEMA demo_wal;
SET search_path = demo_wal, public;

-- Marcos (LSN/xid) capturados ao longo do roteiro. Substitui as variáveis do psql
-- (\gset), que não existem em clientes JDBC como o DBeaver.
-- Tabela temporária não gera WAL, então gravar nela não polui as medições.
DROP TABLE IF EXISTS pg_temp.marco;
CREATE TEMP TABLE marco (
    chave TEXT PRIMARY KEY,  -- nome do marco (ex.: s3_ini = início da seção 3)
    lsn   PG_LSN,            -- posição do WAL no momento da captura
    xid   XID                -- id da transação cujos registros serão filtrados
);

-- -----------------------------------------------------------------------------
-- 1. Configuração: o que controla o WAL
--   wal_level: quanto de informação vai para o WAL.
--       minimal -> só o necessário para recuperação após crash;
--       replica -> + o necessário para réplicas físicas e arquivamento;
--       logical -> + o necessário para decodificar linhas (CDC). Exigido pelo Debezium.
--   wal_segment_size: tamanho de cada arquivo em pg_wal (definido no initdb).
--   wal_buffers: memória compartilhada onde o WAL é montado antes da escrita.
--   fsync/synchronous_commit: o COMMIT só retorna depois do WAL estar em disco.
--       Com synchronous_commit=off o COMMIT retorna antes do flush: mais rápido,
--       mas um crash pode perder as últimas transações confirmadas (sem corromper).
--   full_page_writes: 1ª alteração de uma página após o checkpoint grava a página
--       inteira, protegendo contra páginas escritas pela metade (torn pages).
--   checkpoint_timeout/max_wal_size: o que dispara um checkpoint (tempo ou volume).
--   min_wal_size/wal_keep_size: quanto WAL é mantido para reciclagem/réplicas.
--   max_slot_wal_keep_size: teto de WAL que um slot pode reter antes de ser invalidado.
--   archive_mode: cópia dos segmentos completos para fora (PITR, backups).
-- -----------------------------------------------------------------------------
SELECT name, setting, unit, short_desc
FROM pg_settings
WHERE name IN (
    'wal_level', 'wal_segment_size', 'wal_buffers', 'fsync', 'synchronous_commit',
    'full_page_writes', 'checkpoint_timeout', 'max_wal_size', 'min_wal_size',
    'wal_keep_size', 'max_slot_wal_keep_size', 'archive_mode'
)
ORDER BY name;

-- -----------------------------------------------------------------------------
-- 2. LSN e segmentos: onde o WAL está agora
--   insert >= write >= flush: inserido no buffer -> escrito no SO -> garantido em disco.
--   Em repouso os três costumam coincidir; sob carga, a diferença entre eles mostra
--   quanto WAL ainda está em memória ou no cache do sistema operacional.
--   O LSN é um deslocamento em bytes; o nome do arquivo é timeline + segmento.
--   Exemplo: 000000010000000000000003 = timeline 1, segmento 3.
-- -----------------------------------------------------------------------------
SELECT pg_current_wal_insert_lsn()                         AS lsn_insert,
       pg_current_wal_lsn()                                AS lsn_write,
       pg_current_wal_flush_lsn()                          AS lsn_flush,
       pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0') AS bytes_desde_o_inicio,
       f.file_name                                         AS arquivo_segmento,
       f.file_offset                                       AS offset_no_segmento
FROM pg_walfile_name_offset(pg_current_wal_lsn()) AS f;

-- Segmentos mais recentes em pg_wal (cada um tem wal_segment_size).
-- Segmentos com nome "à frente" do atual são arquivos reciclados, já pré-alocados
-- para uso futuro; por isso o diretório não encolhe logo após um checkpoint.
SELECT name, pg_size_pretty(size) AS tamanho, modification
FROM pg_ls_waldir()
ORDER BY name DESC
LIMIT 5;

-- -----------------------------------------------------------------------------
-- 3. Uma transação dentro do WAL (INSERT, UPDATE, DELETE, COMMIT)
--   Heap = linha da tabela; Btree = índice da PK; Transaction/COMMIT = ponto de durabilidade.
--   Pontos de observação no resultado:
--     - INSERT+INIT: primeira linha de uma página nova; o registro inicializa a página.
--     - Btree NEWROOT/INSERT_LEAF: o índice da PK também é registrado no WAL.
--     - HOT_UPDATE (Heap-Only Tuple): a coluna alterada não é indexada e a nova
--       versão coube na mesma página, então o índice não precisa de nova entrada.
--     - DELETE não apaga fisicamente: marca xmax na tupla; o VACUUM limpa depois.
--     - O registro de COMMIT é pequeno e é o único que precisa estar em disco
--       para a transação ser considerada durável.
-- -----------------------------------------------------------------------------
CREATE TABLE demo_wal.conta (
    id    INT PRIMARY KEY,
    nome  TEXT NOT NULL,
    saldo NUMERIC(12, 2) NOT NULL
);

-- Início do intervalo: insert_lsn = próximo byte a ser escrito no WAL
INSERT INTO marco (chave, lsn) VALUES ('s3_ini', pg_current_wal_insert_lsn());

BEGIN;
INSERT INTO demo_wal.conta VALUES (1, 'Conta A', 100.00), (2, 'Conta B', 50.00);
UPDATE demo_wal.conta SET saldo = saldo - 30 WHERE id = 1;
DELETE FROM demo_wal.conta WHERE id = 2;
-- Captura do xid dentro da própria transação (o INSERT acima já forçou a atribuição).
-- pg_current_xact_id() devolve xid8 (64 bits); a coluna xid do pg_walinspect é xid
-- (32 bits), daí a conversão via text.
INSERT INTO marco (chave, xid) VALUES ('s3_tx', pg_current_xact_id()::text::xid);
COMMIT;

-- Fim do intervalo: flush_lsn, pois pg_get_wal_records_info só lê WAL já em disco
INSERT INTO marco (chave, lsn) VALUES ('s3_fim', pg_current_wal_flush_lsn());

-- Intervalo e xid da transação
SELECT (SELECT xid FROM marco WHERE chave = 's3_tx')  AS xid_tx,
       (SELECT lsn FROM marco WHERE chave = 's3_ini') AS lsn_ini,
       (SELECT lsn FROM marco WHERE chave = 's3_fim') AS lsn_fim;

-- Registros de WAL da transação. O filtro por xid descarta registros de outras
-- sessões e registros sem transação (ex.: RUNNING_XACTS do rmgr Standby).
SELECT start_lsn, resource_manager, record_type, record_length, fpi_length, description
FROM pg_get_wal_records_info((SELECT lsn FROM marco WHERE chave = 's3_ini'),
                             (SELECT lsn FROM marco WHERE chave = 's3_fim'))
WHERE xid = (SELECT xid FROM marco WHERE chave = 's3_tx')
ORDER BY start_lsn;

-- Bytes de WAL da transação. Volume de WAL é o que pesa em replicação, backup
-- e retenção por slot; bytes_full_page tende a dominar logo após um checkpoint.
SELECT count(*)           AS registros,
       sum(record_length) AS bytes_total,
       sum(fpi_length)    AS bytes_full_page
FROM pg_get_wal_records_info((SELECT lsn FROM marco WHERE chave = 's3_ini'),
                             (SELECT lsn FROM marco WHERE chave = 's3_fim'))
WHERE xid = (SELECT xid FROM marco WHERE chave = 's3_tx');

-- -----------------------------------------------------------------------------
-- 4. ROLLBACK também escreve no WAL
--   A alteração vai para o WAL e depois é marcada como abortada.
--   O PostgreSQL não desfaz nada fisicamente no ROLLBACK (não há undo log): a tupla
--   inserida permanece na página, mas o status "abortada" no CLOG a torna invisível.
--   O espaço é recuperado depois pelo VACUUM.
--   Como o ROLLBACK desfaz qualquer gravação feita na transação (inclusive na tabela
--   marco), o xid é identificado pelo próprio registro de ABORT dentro do intervalo.
--   Com outra sessão abortando transações ao mesmo tempo, mais de um xid pode aparecer.
-- -----------------------------------------------------------------------------
INSERT INTO marco (chave, lsn) VALUES ('s4_ini', pg_current_wal_insert_lsn());

BEGIN;
INSERT INTO demo_wal.conta VALUES (99, 'Conta descartada', 1.00);
ROLLBACK;

-- O ABORT não exige flush síncrono (perder um ABORT num crash não muda o resultado:
-- transação sem COMMIT já é tratada como abortada); a troca de segmento força a
-- escrita, garantindo que ele já está em disco antes da leitura.
SELECT pg_switch_wal() AS segmento_trocado;
INSERT INTO marco (chave, lsn) VALUES ('s4_fim', pg_current_wal_flush_lsn());

WITH wal AS (
    SELECT *
    FROM pg_get_wal_records_info((SELECT lsn FROM marco WHERE chave = 's4_ini'),
                                 (SELECT lsn FROM marco WHERE chave = 's4_fim'))
)
SELECT start_lsn, xid, resource_manager, record_type, record_length, description
FROM wal
WHERE xid IN (SELECT xid FROM wal
              WHERE resource_manager = 'Transaction' AND record_type = 'ABORT')
ORDER BY start_lsn;

-- A linha 99 nunca fica visível: o registro de ABORT invalida a tupla gravada.
-- Para o CDC, transações abortadas são descartadas pelo decoder: nenhum evento é emitido.
SELECT count(*) AS linhas_id_99 FROM demo_wal.conta WHERE id = 99;

-- -----------------------------------------------------------------------------
-- 5. Full page write (FPI) depois de um checkpoint
--   Mesmo UPDATE duas vezes: só o primeiro carrega a imagem da página (fpi_length > 0).
--   Motivo: uma página de 8 KB é gravada pelo SO em blocos menores; se o crash
--   ocorrer no meio da escrita, a página fica parcialmente atualizada. Guardar a
--   página inteira no WAL na 1ª alteração após o checkpoint permite restaurá-la
--   integralmente no replay. Alterações seguintes na mesma página, até o próximo
--   checkpoint, registram só o delta.
--   Consequência prática: checkpoints muito frequentes multiplicam FPIs e inflam o
--   volume de WAL (mais I/O, mais tráfego de replicação, mais retenção por slot).
-- -----------------------------------------------------------------------------
CHECKPOINT;

INSERT INTO marco (chave, lsn) VALUES ('s5_ini', pg_current_wal_insert_lsn());
BEGIN;
UPDATE demo_wal.conta SET saldo = saldo + 1 WHERE id = 1;
INSERT INTO marco (chave, xid) VALUES ('s5_tx1', pg_current_xact_id()::text::xid);
COMMIT;
BEGIN;
UPDATE demo_wal.conta SET saldo = saldo + 1 WHERE id = 1;
INSERT INTO marco (chave, xid) VALUES ('s5_tx2', pg_current_xact_id()::text::xid);
COMMIT;
INSERT INTO marco (chave, lsn) VALUES ('s5_fim', pg_current_wal_flush_lsn());

SELECT CASE WHEN r.xid = (SELECT xid FROM marco WHERE chave = 's5_tx1')
            THEN '1º UPDATE' ELSE '2º UPDATE' END AS execucao,
       r.resource_manager, r.record_type, r.record_length, r.fpi_length
FROM pg_get_wal_records_info((SELECT lsn FROM marco WHERE chave = 's5_ini'),
                             (SELECT lsn FROM marco WHERE chave = 's5_fim')) AS r
WHERE r.xid IN (SELECT xid FROM marco WHERE chave IN ('s5_tx1', 's5_tx2'))
ORDER BY r.start_lsn;

-- -----------------------------------------------------------------------------
-- 6. Tabela UNLOGGED: sem WAL, sem recuperação e sem CDC
--   Mesmo INSERT de 10 mil linhas nas duas tabelas.
--   Na UNLOGGED só o COMMIT vai para o WAL: os dados não são registrados.
--   Consequência: ela é truncada após um crash e não aparece na replicação lógica
--   nem nas réplicas físicas (na réplica a tabela existe, mas vazia/inacessível).
--   Uso típico: staging temporário de cargas, que pode ser refeito a partir da origem.
--   No CDC, qualquer carga em tabela UNLOGGED é invisível para o Debezium.
-- -----------------------------------------------------------------------------
CREATE TABLE demo_wal.evento_logged (id INT, payload TEXT);
CREATE UNLOGGED TABLE demo_wal.evento_unlogged (id INT, payload TEXT);

INSERT INTO marco (chave, lsn) VALUES ('s6_ini', pg_current_wal_insert_lsn());
BEGIN;
INSERT INTO demo_wal.evento_logged
SELECT g, md5(g::text) FROM generate_series(1, 10000) AS g;
INSERT INTO marco (chave, xid) VALUES ('s6_logged', pg_current_xact_id()::text::xid);
COMMIT;
BEGIN;
INSERT INTO demo_wal.evento_unlogged
SELECT g, md5(g::text) FROM generate_series(1, 10000) AS g;
INSERT INTO marco (chave, xid) VALUES ('s6_unlogged', pg_current_xact_id()::text::xid);
COMMIT;
-- Troca de segmento para garantir que todo o WAL do intervalo está em disco
SELECT pg_switch_wal() AS segmento_trocado;
INSERT INTO marco (chave, lsn) VALUES ('s6_fim', pg_current_wal_flush_lsn());

-- LEFT JOIN mantém a tabela no resultado mesmo que nenhum registro seja encontrado
SELECT t.tabela,
       count(r.xid)                                      AS registros_wal,
       pg_size_pretty(coalesce(sum(r.record_length), 0)) AS volume_wal
FROM (SELECT 'evento_logged' AS tabela, xid FROM marco WHERE chave = 's6_logged'
      UNION ALL
      SELECT 'evento_unlogged', xid FROM marco WHERE chave = 's6_unlogged') AS t
LEFT JOIN pg_get_wal_records_info((SELECT lsn FROM marco WHERE chave = 's6_ini'),
                                  (SELECT lsn FROM marco WHERE chave = 's6_fim')) AS r
       ON r.xid = t.xid
GROUP BY t.tabela
ORDER BY t.tabela;

-- -----------------------------------------------------------------------------
-- 7. Checkpoint e recuperação: de onde a recuperação após crash começaria
--   Um checkpoint grava em disco todas as páginas sujas da memória (shared_buffers)
--   e registra no pg_control até onde o WAL deixou de ser necessário.
--   redo_lsn: o replay do WAL parte daqui; segmentos anteriores podem ser reciclados
--   (desde que nenhum slot, wal_keep_size ou arquivamento ainda precise deles).
--   checkpoint_lsn: posição do próprio registro de checkpoint (vem depois do redo_lsn,
--   pois o checkpoint leva tempo para escrever as páginas).
--   wal_a_reaplicar_num_crash: aproximação do trabalho de recuperação; quanto maior,
--   mais demorado o restart após uma queda.
-- -----------------------------------------------------------------------------
SELECT c.checkpoint_lsn,
       c.redo_lsn,
       c.redo_wal_file,
       c.timeline_id,
       c.checkpoint_time,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), c.redo_lsn)) AS wal_a_reaplicar_num_crash
FROM pg_control_checkpoint() AS c;

-- -----------------------------------------------------------------------------
-- 8. Decodificação lógica: do WAL para eventos de linha (base do CDC)
--   O Debezium faz o mesmo com o plugin pgoutput + publicação; aqui o texto é legível
--   (test_decoding). O slot só enxerga o que for escrito DEPOIS da sua criação.
--   Funcionamento: o decoder lê o WAL, agrupa os registros por transação e só emite
--   as mudanças no COMMIT, na ordem de commit. Transações abortadas são descartadas.
--   O slot guarda dois ponteiros:
--     restart_lsn         -> de onde o decoder precisa reler o WAL (retém segmentos);
--     confirmed_flush_lsn -> até onde o consumidor confirmou o recebimento.
-- -----------------------------------------------------------------------------
-- temporary => true: o slot desaparece ao fim da sessão (inclusive em caso de erro)
SELECT slot_name, lsn AS lsn_criacao
FROM pg_create_logical_replication_slot('demo_wal_slot', 'test_decoding', temporary => true);

-- REPLICA IDENTITY DEFAULT (padrão): o "antes" do UPDATE/DELETE só traz a PK
CREATE TABLE demo_wal.cliente_default (id INT PRIMARY KEY, nome TEXT, cidade TEXT);
-- REPLICA IDENTITY FULL (como nas tabelas de origem do lab): o "antes" traz a linha toda.
-- Custo: o WAL de UPDATE/DELETE fica maior, pois carrega a linha antiga completa.
-- Benefício: o consumidor recebe o estado anterior (campo "before" do Debezium).
CREATE TABLE demo_wal.cliente_full (id INT PRIMARY KEY, nome TEXT, cidade TEXT);
ALTER TABLE demo_wal.cliente_full REPLICA IDENTITY FULL;

-- Cada comando em auto-commit é uma transação própria -> um BEGIN/COMMIT por evento
INSERT INTO demo_wal.cliente_default VALUES (1, 'Cliente Demo', 'Cidade X');
INSERT INTO demo_wal.cliente_full    VALUES (1, 'Cliente Demo', 'Cidade X');
UPDATE demo_wal.cliente_default SET cidade = 'Cidade Y' WHERE id = 1;
UPDATE demo_wal.cliente_full    SET cidade = 'Cidade Y' WHERE id = 1;
DELETE FROM demo_wal.cliente_default WHERE id = 1;
DELETE FROM demo_wal.cliente_full    WHERE id = 1;

-- peek: lê as mudanças SEM avançar o slot (pode ser repetido quantas vezes for preciso).
-- No resultado, o UPDATE/DELETE de cliente_default traz só a PK, enquanto o de
-- cliente_full traz o old-key completo.
-- MATERIALIZED evita que o peek seja executado duas vezes pela CTE.
-- O filtro por xid mantém BEGIN/COMMIT das transações de demo_wal e descarta
-- eventos de outras tabelas (ex.: populate ou heartbeat do Debezium).
WITH mudancas AS MATERIALIZED (
    SELECT lsn, xid, data
    FROM pg_logical_slot_peek_changes('demo_wal_slot', NULL, NULL,
                                      'include-xids', '1', 'skip-empty-xacts', '1')
),
xids_demo AS (
    SELECT DISTINCT xid FROM mudancas WHERE data LIKE 'table demo_wal.%'
)
SELECT m.lsn, m.xid, m.data
FROM mudancas m
JOIN xids_demo USING (xid)
ORDER BY m.lsn;

-- Estado do slot antes de consumir (restart_lsn segura o WAL no disco).
-- wal_status: reserved (dentro do normal) -> extended -> unreserved -> lost.
-- safe_wal_size: quanto WAL ainda pode ser escrito antes de o slot ser invalidado.
SELECT slot_name, plugin, slot_type, temporary, wal_status,
       restart_lsn, confirmed_flush_lsn,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS wal_retido,
       pg_size_pretty(safe_wal_size)                                     AS folga_ate_invalidar
FROM pg_replication_slots
WHERE slot_name = 'demo_wal_slot';

-- get: consome as mudanças e avança confirmed_flush_lsn (equivale ao ACK do consumidor).
-- No Debezium, o ACK ocorre quando o offset é confirmado após a escrita no Kafka;
-- por isso a entrega é "at-least-once": uma falha antes do ACK reenvia eventos.
SELECT count(*) AS mudancas_consumidas
FROM pg_logical_slot_get_changes('demo_wal_slot', NULL, NULL);

-- Depois do get, um novo peek não traz mais as mudanças de demo_wal
SELECT count(*) AS mudancas_demo_pendentes
FROM pg_logical_slot_peek_changes('demo_wal_slot', NULL, NULL)
WHERE data LIKE 'table demo_wal.%';

-- -----------------------------------------------------------------------------
-- 9. Retenção: slot parado segura WAL
--   O WAL retido cresce enquanto ninguém consome. max_slot_wal_keep_size (2GB no lab)
--   é o teto: passou dele, o slot é invalidado (wal_status=lost) e o CDC precisa de
--   novo snapshot.
--   Sem esse teto (valor -1, padrão do PostgreSQL), um conector parado pode encher o
--   disco do servidor de origem e derrubar o banco. Monitorar o WAL retido por slot
--   é obrigatório em ambientes com CDC.
-- -----------------------------------------------------------------------------
-- Gera volume de WAL sem consumir o slot
INSERT INTO demo_wal.evento_logged
SELECT g, md5(g::text) FROM generate_series(1, 50000) AS g;
SELECT pg_switch_wal() AS segmento_trocado;

SELECT slot_name, wal_status, restart_lsn, confirmed_flush_lsn,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS wal_retido,
       pg_size_pretty(safe_wal_size)                                     AS folga_ate_invalidar
FROM pg_replication_slots
WHERE slot_name = 'demo_wal_slot';

-- Consome as 50 mil linhas pendentes (1 BEGIN + 50000 INSERT + 1 COMMIT)
SELECT count(*) AS mudancas_consumidas
FROM pg_logical_slot_get_changes('demo_wal_slot', NULL, NULL);

-- Após o get, confirmed_flush_lsn avança na hora, mas restart_lsn não: ele só anda
-- quando o decoder encontra um novo snapshot de transações em execução no WAL
-- (registro RUNNING_XACTS, gerado por checkpoint e pelo bgwriter a cada ~15s).
SELECT slot_name, restart_lsn, confirmed_flush_lsn,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS wal_retido
FROM pg_replication_slots
WHERE slot_name = 'demo_wal_slot';

-- O CHECKPOINT escreve um RUNNING_XACTS; o get seguinte o processa e move restart_lsn
CHECKPOINT;
SELECT count(*) AS mudancas_consumidas
FROM pg_logical_slot_get_changes('demo_wal_slot', NULL, NULL);

-- Depois de CHECKPOINT + novo get, restart_lsn avança e libera o WAL anterior para reciclagem
SELECT slot_name, restart_lsn, confirmed_flush_lsn,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS wal_retido
FROM pg_replication_slots
WHERE slot_name = 'demo_wal_slot';

-- -----------------------------------------------------------------------------
-- 10. Estatísticas acumuladas do WAL (pg_stat_wal, desde o último reset, cluster inteiro)
--   wal_records/wal_bytes: volume total gerado.
--   wal_fpi: quantidade de full page images; proporção alta indica checkpoints
--       frequentes demais.
--   wal_buffers_full: vezes em que o buffer encheu e forçou escrita antecipada;
--       crescimento constante sugere aumentar wal_buffers.
--   wal_write/wal_sync: chamadas de escrita e de fsync no WAL.
--   Reset manual: SELECT pg_stat_reset_shared('wal');
-- -----------------------------------------------------------------------------
SELECT wal_records, wal_fpi, pg_size_pretty(wal_bytes) AS wal_bytes,
       wal_buffers_full, wal_write, wal_sync, stats_reset
FROM pg_stat_wal;

-- -----------------------------------------------------------------------------
-- 11. Limpeza
--   Remove slot, tabela de marcos e schema (com a extensão pg_walinspect).
--   A última consulta confirma que nenhum slot da demo ficou retendo WAL.
-- -----------------------------------------------------------------------------
SELECT pg_drop_replication_slot('demo_wal_slot');
DROP TABLE IF EXISTS pg_temp.marco;
RESET search_path;
DROP SCHEMA demo_wal CASCADE;

SELECT count(*) AS slots_demo_restantes
FROM pg_replication_slots
WHERE slot_name = 'demo_wal_slot';