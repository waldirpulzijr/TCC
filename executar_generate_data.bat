@echo off
setlocal

echo Limpando dados anteriores...
podman exec tcc-spark-master rm -rf /opt/tcc/data/raw/uniform /opt/tcc/data/raw/uniform_kafka_json
if errorlevel 1 goto erro
podman exec tcc-spark-master rm -rf /opt/tcc/data/raw/skewed /opt/tcc/data/raw/skewed_kafka_json
if errorlevel 1 goto erro

echo.
echo Gerar dados uniform:
podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master /opt/tcc/jobs/generate_data.py --rows 100000 --distribution uniform
if errorlevel 1 goto erro

echo.
echo Gerar dados assimetricos:
podman exec -i tcc-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master /opt/tcc/jobs/generate_data.py --rows 100000 --distribution skewed --hot-key-percent 30
if errorlevel 1 goto erro

echo.
echo Arquivos gerados com sucesso.
goto fim

:erro
echo.
echo Um experimento falhou. Execucao interrompida.
exit /b 1

:fim
pause
