# ADR-0006 — Spark em modo local dentro do Airflow

**Status:** aceito · **Entrega:** 2

## Contexto
Os jobs Bronze → Silver → Gold precisam rodar com Spark e ser orquestrados pelo
Airflow, num ambiente que sobe com um único `docker compose up` em máquina de
aluno (8–16 GB de RAM).

## Decisão
Uma imagem própria (`airflow/Dockerfile`) estende o `apache/airflow:3.1.8` com
**Java 17 (Temurin), PySpark 4.0.1 e os JARs do conector S3A** (`hadoop-aws`
3.4.1 + SDK AWS v2 2.24.6, as versões que casam com o Hadoop embutido no
PySpark). O Airflow roda em modo `standalone` (LocalExecutor, metadados no
Postgres) e cada tarefa chama o job como um script Python comum, com Spark em
`local[*]`.

## Consequências
- Um contêiner a menos para subir e manter; nada de rede entre driver e
  executores, nada de versões de Spark a casar entre cliente e cluster.
- Os jobs são scripts independentes do Airflow: rodam iguais pela linha de
  comando e nos testes (`tests/test_spark_jobs.py`), o que facilita depurar.
- Os JARs embutidos na imagem eliminam download do Maven em tempo de execução.
- Limite: o processamento fica restrito aos núcleos e à memória de um
  contêiner (`SPARK_DRIVER_MEMORY`, padrão 2g no Compose). Para escalar,
  basta apontar `SPARK_MASTER` para um cluster: o código dos jobs não muda.

## Alternativas consideradas
| Opção | Por que não |
|---|---|
| Cluster Spark standalone (master + workers) e `SparkSubmitOperator` | +2–3 contêineres e ~2 GB de RAM sem ganho no volume da disciplina; exige casar a versão do Spark do cliente e do cluster |
| Pandas/pyarrow em vez de Spark | o enunciado pede Spark; e o Spark remove o limite "o lote cabe na RAM" da Entrega 1 |
| `spark.jars.packages` em tempo de execução | cada tarefa dependeria do Maven Central no ar; mantido só como fallback fora da imagem |
