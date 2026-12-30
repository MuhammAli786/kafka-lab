# kafka-lab

Small exercises from learning Kafka from scratch. The finished project that came out of it is [kafka-fraud-detector](https://github.com/MuhammAli786/kafka-fraud-detector).

| File | What it practises |
|---|---|
| `docker-compose.yml` | 3 brokers in KRaft mode, Schema Registry, Postgres and Kafka Connect |
| `producer.py` | keyed messages and an idempotent producer |
| `consumer.py` | consumer groups and manual commits |
| `fraud.py` | read, check and write inside one Kafka transaction |
| `avro_producer.py` | Avro messages with a registered schema |
| `bank-connector.json` | Debezium change data capture from Postgres |

`consumer.py` and `fraud.py` come from the earlier single-broker lessons and connect to `localhost:9092`. To use them with this compose file, change that to `localhost:19092`.

The passwords here are throwaway values for local containers.
