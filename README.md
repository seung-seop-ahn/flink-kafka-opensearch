# flink-kafka-opensearch

> AWS Managed Apache Flink Application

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