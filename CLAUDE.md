# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is an AWS Managed Apache Flink application that implements a real-time data pipeline: RDS → Debezium → MSK → Flink → OpenSearch. The application processes CDC (Change Data Capture) events from MySQL via Kafka and joins user data streams before indexing to OpenSearch.

## Development Commands

```bash
# Build the application and create fat JAR
./gradlew clean shadowJar

# Run application locally (requires environment=local in gradle.properties)
./gradlew run

# Build without cleaning
./gradlew shadowJar
```

## Architecture

### Core Components
- **FlinkMain**: Entry point that sets up Kafka sources, joins user streams, and sinks to OpenSearch
- **DebeziumDeserializationSchema**: Handles Debezium CDC message deserialization
- **KafkaConnectorFactory**: Creates Kafka sources with MSK IAM authentication
- **OpenSearchSink**: Custom sink for indexing joined data to OpenSearch
- **FlinkJoinFunction**: Joins User and UserContact streams by user ID

### Key Packages
- `com.example.kafka`: Kafka configuration and connector factory
- `com.example.debezium`: Debezium CDC message handling
- `com.example.opensearch`: OpenSearch configuration and sink
- `com.example.pojo`: Data models (User, UserContact, JoinedUser)
- `com.example.common`: Utilities for properties loading and logging

### Configuration
- Environment controlled by `gradle.properties` (`environment=local` vs production)
- Flink application properties in `src/main/resources/flink-application-properties-dev.json`
- Uses AWS MSK IAM authentication for Kafka connections
- OpenSearch endpoint and credentials configured via application properties

### Dependencies
- Apache Flink 1.20.0 with Kafka connector
- AWS MSK IAM authentication library
- OpenSearch client libraries
- Lombok for POJOs

## Testing

Testing is done using IntelliJ plugins:
- AWS Toolkit Plugin for Flink application testing
- Kafka Plugin for message inspection

## Deployment

The application is packaged as a fat JAR (`flink-1.0.0.jar`) for deployment to AWS Managed Apache Flink service.