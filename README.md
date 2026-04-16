# medicamentos_kafka
Proyecto Medicamentos con Kafka y PySpark. Incluye un productor en Python que simula eventos en tiempo real, un consumidor de Structured Streaming con ventanas de agregación y un proceso Batch para limpieza y transformación de datos históricos. Ideal para demostrar habilidades en procesamiento distribuido y arquitecturas Big Data.

Productor: Simula eventos en tiempo real.
Streaming: Consumo con ventanas de agregación.
Batch: Limpieza y ETL histórico en batch_medicamentos.py.


Ejecución
# 1. Activar entorno (Consola 1 | Consola 2)
source kafka_env/bin/activate
# 2. Ejecutar batch (Consola 1)
python3 batch_medicamentos.py
# 3. Ejecutar productor (Consola 1)
python3 producer_medicamentos.py
# 4. Ejecutar procesamiento (Consola 2)
spark-submit streaming_medicamentos.py


