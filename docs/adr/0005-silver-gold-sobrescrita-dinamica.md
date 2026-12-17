# ADR-0005 — Silver e Gold em Parquet com sobrescrita dinâmica de partição

**Status:** aceito · **Entrega:** 2

## Contexto
A Entrega 2 leva o dado da Bronze para a Silver (limpo e enriquecido) e para a
Gold (agregado), com Spark e orquestração no Airflow. As mesmas exigências da
Bronze valem aqui: **reexecutar não pode duplicar** e **reprocessar um dia não
pode apagar os outros**. O ADR-0003 apontava como alternativa natural um formato
de tabela com *upsert* nativo (Delta/Iceberg/Hudi).

## Decisão
Silver e Gold continuam em **Parquet puro, particionado por `dt`**, escritas com
`mode("overwrite")` + `spark.sql.sources.partitionOverwriteMode=dynamic`: o Spark
substitui **somente** as partições presentes no DataFrame escrito.

Cada execução do DAG processa um dia (`--dates DIA`), então a escrita troca
apenas `dt=DIA`. A deduplicação por `reading_id` na Silver é feita sobre a
**Bronze inteira** antes do filtro de datas, com desempate determinístico
(`ingested_at`, `event_time`, `batch_id`) — senão reprocessar um dia isolado
poderia trazer de volta uma leitura cuja cópia vencedora está em outra partição
(bug pego pelo teste `test_silver_reexecucao_nao_duplica`).

## Consequências
- Reexecutar o DAG para o mesmo dia é idempotente (smoke test da Entrega 2, item 4).
- Nenhuma dependência nova: o dashboard e o Spark leem Parquet diretamente.
- Custo: a partição do dia é recalculada inteira a cada execução, e a
  deduplicação lê a coluna `reading_id` da Bronze toda. Aceitável no volume da
  disciplina (~35 mil leituras/dia).
- Sem *time travel* nem transações ACID: um job que morra no meio da escrita
  pode deixar a partição incompleta até a próxima execução. O DAG mitiga com
  `retries` e com a tarefa `quality_checks`, que reprova a execução se Silver e
  Gold não reconciliarem.

## Alternativas consideradas
| Opção | Por que não, agora |
|---|---|
| Delta Lake / Iceberg com `MERGE` | resolve ACID e *upsert*, mas acrescenta JARs, catálogo de tabelas e versões a casar com o Spark 4; o ganho não aparece no volume atual. Candidato natural se o streaming da Entrega 3 exigir escritas concorrentes. |
| `mode("append")` | duplica a cada reexecução |
| `mode("overwrite")` estático | apagaria todos os outros dias da tabela |
