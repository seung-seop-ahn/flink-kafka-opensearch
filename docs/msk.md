# MSK

## Connector Config

```shell
{
  "connector.class": "io.debezium.connector.mysql.MySqlConnector",
  "key.converter": "org.apache.kafka.connect.storage.StringConverter",
  "value.converter": "org.apache.kafka.connect.json.JsonConverter",
  "use.latest.version": "true",
  "csfle.enabled": "false",
  "tasks.max": "1",
  
  "connect.keep.alive": "true",
  "connect.timeout.ms": "30000",
  "binlog.buffer.size": "0",
  "max.batch.size": "2048",
  "max.queue.size": "8192",
  "poll.interval.ms": "500",
  "heartbeat.interval.ms": "0",
  "source.struct.version": "v2",
  "inconsistent.schema.handling.mode": "fail",
  "enable.time.adjuster": "true",
  "min.row.count.to.stream.results": "1000",
  "errors.max.retries": "-1",
  "provide.transaction.metadata": "false",
  "tombstones.on.delete": "true",
  "decimal.handling.mode": "precise",
  "binary.handling.mode": "Bytes",
  "bigint.unsigned.handling.mode": "long",
  "max.queue.size.in.bytes": "0",
  "time.precision.mode": "adaptive_time_microseconds",
  "event.deserialization.failure.handling.mode": "fail",
  "read.only": "false",
  "event.processing.failure.handling.mode": "fail",
  
  "skip.messages.without.change": "false",
  "field.name.adjustment.mode": "none",
  
  "incremental.snapshot.chunk.size": "1024",
  "incremental.snapshot.allow.schema.changes": "false",
  
  "snapshot.max.threads": "1",
  "snapshot.locking.mode": "minimal",
  "snapshot.lock.timeout.ms": "10000",
  "snapshot.tables.order.by.row.count": "disabled",
  "snapshot.mode": "initial",
  
  "topic.transaction": "transaction",
  "topic.heartbeat.prefix": "__debezium-heartbeart",
  "topic.creation.default.partitions": "-1",
  "topic.creation.default.replication.factor": "1",
  "topic.naming.strategy": "io.debezium.schema.DefaultTopicNamingStrategy",
  "topic.delimiter": ".",
  "topic.cache.size": "10000",
  "topic.prefix": "<topic.prefix>",
  
  "signal.enabled.channels": "source",
  "signal.kafka.poll.timeout.ms": "100"
  "signal.kafka.topic": "<topic>.signal",
  "signal.kafka.groupId": "kafka-signal",

  "schema.name.adjustment.mode": "avro",
  "auto.register.schemas": "true",
  
  "schema.history.internal.kafka.topic": "debezium.schema.history",
  "schema.history.internal.store.only.captured.tables.ddl": "false",
  "schema.history.internal.store.only.captured.databases.ddl": "false",
  "schema.history.internal.skip.unparseable.ddl": "false",
  "schema.history.internal.kafka.recovery.attempts": "100",
  "schema.history.internal.kafka.create.timeout.ms": "30000",
  "schema.history.internal.kafka.query.timeout.ms": "3000",
  "schema.history.internal.kafka.recovery.poll.interval.ms": "100",
  "schema.history.internal.kafka.bootstrap.servers": "<broker.urls>",
  
  "signal.kafka.bootstrap.servers": "<broker.urls>",
  
  "database.hostname": "<database.endpoint>",
  "database.ssl.mode": "disabled",
  "database.include.list": "<database>",
  "database.port": "3306",
  "database.user": "<database.user>",
  "database.password": "<database.password>",
  "database.server.id": "5400",
  "table.include.list": "<database.table>",
  "table.ignore.builtin": "true",
  
  "include.schema.changes": "true",
  "include.schema.comments": "false",
  "include.query": "false",
}
```
