## 1. Arquitectura y Estructura del Repositorio

El proyecto despliega un entorno distribuido contenedorizado mediante Docker Compose compuesto por **Hadoop HDFS** (almacenamiento distribuido en capas Bronce, Plata/Oro y *checkpoints*), **Apache Kafka en modo KRaft** (mensajería en tiempo real sin Zookeeper) y **Apache Spark 3.5.3** (procesamiento declarativo *batch* y *streaming*).

```text
5075-lab-spark-sql-Alvarez-Carlos/
├── .gitignore
├── README.md
├── docker-compose.yml
├── hadoop.env
├── sql/
│   └── etl_logistica.sql
├── src/
│   └── streaming_alertas_sql.py
└── docs/
    └── informe_evidencias.pdf
```

---

## 2. Guía de Despliegue y Comandos Ejecutados

### Fase 0: Arranque de infraestructura y preparación de HDFS

1. **Levantar los contenedores del clúster:**
   ```powershell
   docker compose up -d
   docker compose ps
   ```

2. **Crear la jerarquía de directorios en HDFS y subir el dataset inicial a la capa Bronce:**
   ```powershell
   docker exec -it namenode hdfs dfs -mkdir -p /datos/raw /datos/curated /datos/alertas_termicas /checkpoints/alertas_termicas
   docker exec -it namenode hdfs dfs -put -f telemetria_envios.csv /datos/raw/
   docker exec -it namenode hdfs dfs -ls -R /datos /checkpoints
   ```

### Fase 1: Pipeline ETL Batch 100 % Spark SQL

1. **Ejecutar el script `sql/etl_logistica.sql` sobre el clúster Spark:**
   ```powershell
   docker exec -it spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 --conf spark.sql.warehouse.dir=hdfs://namenode:9000/user/hive/warehouse -f sql/etl_logistica.sql
   ```

2. **Verificar las particiones por zona y los ficheros Parquet generados en HDFS:**
   ```powershell
   docker exec -it namenode hdfs dfs -ls -R /datos/curated/resumen_rutas/
   ```

### Fase 2: Pipeline Structured Streaming con Patrón Híbrido (Kafka + `spark.sql()`)

1. **Crear y verificar el *topic* en Apache Kafka:**
   ```powershell
   docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic telemetria-sensores --partitions 3 --replication-factor 1
   docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
   ```

2. **Lanzar la aplicación de *streaming* con `spark-submit`:**
   ```powershell
   docker exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 src/streaming_alertas_sql.py
   ```

3. **Inyectar eventos JSON de prueba mediante el productor de consola:**
   ```powershell
   docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic telemetria-sensores
   ```

4. **Verificar los ficheros Parquet de salida y el control de *offsets* en HDFS:**
   ```powershell
   docker exec -it namenode hdfs dfs -ls -R /datos/alertas_termicas/ /checkpoints/alertas_termicas/
   docker exec -it spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -e "SELECT * FROM parquet.\`hdfs://namenode:9000/datos/alertas_termicas/\`;"
   ```

### Fase 3: Auditoría de Ejecución en Spark Web UI

* **HDFS NameNode Web UI:** `http://localhost:9870`
* **Spark Master Web UI:** `http://localhost:8080`
* **Spark Worker Web UI:** `http://localhost:8081`
* **Spark Application Web UI (Jobs, DAG, Stages):** `http://localhost:4040`

---

## 3. Conclusiones Técnicas

* **Unificación declarativa entre Batch y Streaming:** El optimizador Catalyst compila tanto las consultas ejecutadas en `spark-sql` como las expresiones `spark.sql()` dentro de Structured Streaming hacia el mismo plan físico optimizado, manteniendo la lógica de negocio en SQL estándar.
* **Optimización del almacenamiento en HDFS:** Materializar la capa curada en formato columnar Parquet particionado por `zona` habilita *partition pruning* y lectura selectiva de columnas, reduciendo drásticamente el volumen de entrada/salida frente a CSV.
* **Tolerancia a fallos y garantías *exactly-once*:** El uso de `checkpointLocation` en HDFS almacena los *offsets* procesados de Kafka y los metadatos de *commit*, permitiendo reanudar el flujo tras cualquier caída sin pérdida ni duplicación de alertas térmicas.