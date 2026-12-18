# Imagem do Airflow da Entrega 2: Airflow + Java + PySpark + conector S3A.
#
# Os jobs Spark rodam em modo local (local[*]) DENTRO do worker do Airflow:
# um cluster Spark separado não se paga no volume da disciplina (ADR-0006).
# Os JARs do hadoop-aws ficam embutidos na imagem para que nenhuma execução
# dependa de baixar dependências do Maven na hora.
FROM eclipse-temurin:17-jre AS java

FROM apache/airflow:3.1.8-python3.12

# JRE copiado da imagem oficial do Temurin: dispensa apt e repositórios Debian.
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Só o que falta na imagem base; o resto (boto3, pyarrow, jsonschema,
# python-dotenv) já vem com o Airflow e não é reinstalado para não quebrar
# as constraints dele.
RUN pip install --no-cache-dir pyspark==4.0.1 pymongo==4.18.1 confluent-kafka==2.8.0

# hadoop-aws precisa casar com o Hadoop embutido no PySpark 4.0.1 (3.4.1),
# e o bundle do SDK AWS v2 com o que o hadoop-aws 3.4.1 declara (2.24.6).
RUN python - <<'PY'
import os, urllib.request, pyspark
jars = os.path.join(os.path.dirname(pyspark.__file__), "jars")
maven = "https://repo1.maven.org/maven2"
for path, name in [
    ("org/apache/hadoop/hadoop-aws/3.4.1/hadoop-aws-3.4.1.jar", "hadoop-aws-3.4.1.jar"),
    ("software/amazon/awssdk/bundle/2.24.6/bundle-2.24.6.jar", "aws-sdk-bundle-2.24.6.jar"),
]:
    urllib.request.urlretrieve(f"{maven}/{path}", os.path.join(jars, name))
    print("baixado", name)
PY
ENV SPARK_JARS_BAKED=1
