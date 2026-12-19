@echo off
setlocal

for %%R in (1 2 3) do (
    echo.
    echo ===== Repeticao %%R de 3 =====

    echo Uniforme - padrao:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master /opt/tcc/jobs/batch_parquet.py --distribution uniform --strategy default
    if errorlevel 1 goto erro

    echo.
    echo Uniforme - 4 particoes sem chave:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master /opt/tcc/jobs/batch_parquet.py --distribution uniform --strategy fixed --partitions 4
    if errorlevel 1 goto erro

    echo.
    echo Uniforme - 16 particoes sem chave:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master /opt/tcc/jobs/batch_parquet.py --distribution uniform --strategy fixed --partitions 16
    if errorlevel 1 goto erro

    echo.
    echo Uniforme - reparticionamento por customer_id em 4 particoes:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master /opt/tcc/jobs/batch_parquet.py --distribution uniform --strategy by_key --partitions 4
    if errorlevel 1 goto erro

    echo.
    echo Uniforme - reparticionamento por customer_id em 16 particoes:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master /opt/tcc/jobs/batch_parquet.py --distribution uniform --strategy by_key --partitions 16
    if errorlevel 1 goto erro

    echo.
    echo Assimetrica - padrao:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master /opt/tcc/jobs/batch_parquet.py --distribution skewed --strategy default
    if errorlevel 1 goto erro

    echo.
    echo Assimetrica - 4 particoes sem chave:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master /opt/tcc/jobs/batch_parquet.py --distribution skewed --strategy fixed --partitions 4
    if errorlevel 1 goto erro

    echo.
    echo Assimetrica - 16 particoes sem chave:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master /opt/tcc/jobs/batch_parquet.py --distribution skewed --strategy fixed --partitions 16
    if errorlevel 1 goto erro

    echo.
    echo Assimetrica - reparticionamento por customer_id em 4 particoes:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master /opt/tcc/jobs/batch_parquet.py --distribution skewed --strategy by_key --partitions 4
    if errorlevel 1 goto erro

    echo.
    echo Assimetrica - reparticionamento por customer_id em 16 particoes:
    podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master /opt/tcc/jobs/batch_parquet.py --distribution skewed --strategy by_key --partitions 16
    if errorlevel 1 goto erro
)

echo.
echo Todas as 3 repeticoes dos experimentos foram concluidas.
goto fim

:erro
echo.
echo Um experimento falhou. Execucao interrompida.
exit /b 1

:fim
pause
