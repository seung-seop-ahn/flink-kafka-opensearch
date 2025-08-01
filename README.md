# flink-kafka-opensearch

> Realtime CDC log & Event-time based join (AWS Managed Apache Flink)
```shell
Timeline:
  Database Time:    10:00:01    10:00:02    10:00:03
                       A           B           C
  Arrival Time:     10:00:06    10:00:07    10:00:05
                       A           B           C
  Without Event-Time:
  Flink processes:     C           A           B    (Event-time based ❌)
  With Event-Time:
  Flink processes:     A           B           C    (Event-time based ✅)
```

## Architecture

RDS > Debezium > MSK > Flink > OpenSearch

## Install

- [MSK Connector](./docs/msk.md)
- [S3 Connector](./docs/s3.md)
- [MySQL](./docs/mysql.md)

## Run

```shell
./gradlew clean shadowJar
```

## Test

- IntelliJ AWSToolKit Plugin
- IntelliJ Kafka Plugin

## AWS Managed Apache Flink

- flink-application-properties-dev.json > Flink Application Run Environments