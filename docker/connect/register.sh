#!/bin/sh
# Enregistre (ou met à jour) le connecteur Debezium ; idempotent.
set -e
until curl -sf http://connect:8083/connectors >/dev/null; do sleep 2; done
# Topics créés d'avance : le flux Spark échoue si un topic n'existe pas encore.
# Rétention : 7 jours pour les courses, 24 h pour les chauffeurs (données personnelles).
# segment.ms : Kafka ne purge que les segments fermés (7 jours par défaut).
topic() {
  KAFKA_HEAP_OPTS=-Xmx128m /kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists \
    --topic "$1" --partitions "$2" --replication-factor 1 --config retention.ms="$3" --config segment.ms="$4"
}
topic taxi.ops.trips_live 3 604800000 86400000
topic taxi.ops.drivers 1 86400000 3600000
curl -sSf -X PUT -H 'Content-Type: application/json' http://connect:8083/connectors/taxi-postgres/config -d @- >/dev/null <<JSON
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "database.hostname": "postgres", "database.port": "5432", "database.dbname": "taxi",
  "database.user": "debezium", "database.password": "$DEBEZIUM_PASSWORD",
  "topic.prefix": "taxi", "table.include.list": "ops.trips_live,ops.drivers",
  "plugin.name": "pgoutput", "slot.name": "taxi_slot",
  "publication.name": "taxi_pub", "publication.autocreate.mode": "disabled",
  "decimal.handling.mode": "string", "time.precision.mode": "connect",
  "max.batch.size": "8192", "max.queue.size": "16384", "poll.interval.ms": "200",
  "transforms": "unwrap",
  "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
  "transforms.unwrap.delete.tombstone.handling.mode": "rewrite",
  "transforms.unwrap.add.fields": "op,ts_ms",
  "key.converter": "org.apache.kafka.connect.json.JsonConverter", "key.converter.schemas.enable": "false",
  "value.converter": "org.apache.kafka.connect.json.JsonConverter", "value.converter.schemas.enable": "false"
}
JSON
echo "connecteur enregistré"
