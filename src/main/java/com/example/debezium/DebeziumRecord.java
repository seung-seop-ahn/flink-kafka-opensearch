package com.example.debezium;

import lombok.Getter;

@Getter
public class DebeziumRecord<T> {
    private final T data;
    private final long timestamp;

    public DebeziumRecord(T data, long timestamp) {
        this.data = data;
        this.timestamp = timestamp;
    }
}
