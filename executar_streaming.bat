@echo off
setlocal

echo Remover os topicos:
podman exec -it tcc-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --delete --topic tcc-uniform-100k-v1
if errorlevel 1 goto erro
podman exec -it tcc-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --delete --topic tcc-skewed30-100k-v1
if errorlevel 1 goto erro

echo Criar os topicos:
podman exec -it tcc-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --topic tcc-uniform-100k-v1 --partitions 4 --replication-factor 1
if errorlevel 1 goto erro
podman exec -it tcc-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --topic tcc-skewed30-100k-v1 --partitions 4 --replication-factor 1
if errorlevel 1 goto erro

echo Publicar os dados no topico:
podman exec -it tcc-spark-master python3 /opt/tcc/jobs/producer_kafka.py --input /opt/tcc/data/raw/uniform_kafka_json --topic tcc-uniform-100k-v1 --expected-rows 100000
if errorlevel 1 goto erro
podman exec -it tcc-spark-master python3 /opt/tcc/jobs/producer_kafka.py --input /opt/tcc/data/raw/skewed_kafka_json --topic tcc-skewed30-100k-v1 --expected-rows 100000
if errorlevel 1 goto erro

echo Este arquivo executa cada configuracao de streaming 3 vezes.
echo Os topicos devem existir, ter 4 particoes e conter exatamente 100000 eventos.
echo.
for %%R in (1 2 3) do (
    echo.
    echo ===== Repeticao %%R de 3 =====

    echo Uniforme - padrao:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3 /opt/tcc/jobs/stream_kafka.py --topic tcc-uniform-100k-v1 --distribution uniform --strategy default --expected-rows 100000
    if errorlevel 1 goto erro

    echo Uniforme - 4 particoes sem chave:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3 /opt/tcc/jobs/stream_kafka.py --topic tcc-uniform-100k-v1 --distribution uniform --strategy fixed --partitions 4 --expected-rows 100000
    if errorlevel 1 goto erro

    echo Uniforme - 16 particoes sem chave:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3 /opt/tcc/jobs/stream_kafka.py --topic tcc-uniform-100k-v1 --distribution uniform --strategy fixed --partitions 16 --expected-rows 100000
    if errorlevel 1 goto erro

    echo Uniforme - reparticionamento por customer_id em 4 particoes:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3 /opt/tcc/jobs/stream_kafka.py --topic tcc-uniform-100k-v1 --distribution uniform --strategy by_key --partitions 4 --expected-rows 100000
    if errorlevel 1 goto erro

    echo Uniforme - reparticionamento por customer_id em 16 particoes:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3 /opt/tcc/jobs/stream_kafka.py --topic tcc-uniform-100k-v1 --distribution uniform --strategy by_key --partitions 16 --expected-rows 100000
    if errorlevel 1 goto erro

    echo Assimetrica - padrao:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3 /opt/tcc/jobs/stream_kafka.py --topic tcc-skewed30-100k-v1 --distribution skewed --strategy default --expected-rows 100000
    if errorlevel 1 goto erro

    echo Assimetrica - 4 particoes sem chave:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3 /opt/tcc/jobs/stream_kafka.py --topic tcc-skewed30-100k-v1 --distribution skewed --strategy fixed --partitions 4 --expected-rows 100000
    if errorlevel 1 goto erro

    echo Assimetrica - 16 particoes sem chave:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3 /opt/tcc/jobs/stream_kafka.py --topic tcc-skewed30-100k-v1 --distribution skewed --strategy fixed --partitions 16 --expected-rows 100000
    if errorlevel 1 goto erro

    echo Assimetrica - reparticionamento por customer_id em 4 particoes:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3 /opt/tcc/jobs/stream_kafka.py --topic tcc-skewed30-100k-v1 --distribution skewed --strategy by_key --partitions 4 --expected-rows 100000
    if errorlevel 1 goto erro

    echo Assimetrica - reparticionamento por customer_id em 16 particoes:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3 /opt/tcc/jobs/stream_kafka.py --topic tcc-skewed30-100k-v1 --distribution skewed --strategy by_key --partitions 16 --expected-rows 100000
    if errorlevel 1 goto erro
)

echo Todas as 3 repeticoes dos experimentos foram concluidas.
goto fim

:erro
echo.
echo Uma execucao falhou. Execucao interrompida.
exit /b 1

:fim
pause
