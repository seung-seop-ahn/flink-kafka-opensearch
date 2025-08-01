package com.example.debezium;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;
import java.util.Map;

public class DebeziumData<T> {
    public Schema schema;
    public Payload<T> payload;

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Schema {
        public String type;
        public List<Field> fields;
        public boolean optional;
        public String name;
        public int version;

        @JsonIgnoreProperties(ignoreUnknown = true)
        public static class Field {
            public String type;
            public boolean optional;
            public String field;
            public String name;
            public int version;
            public Map<String, Object> parameters;
            public List<Field> fields;
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public static class Payload<T> {
        public T before;
        public T after;
        public Source source;
        public String op;

        @JsonProperty("ts_ms")
        public long tsMs;

        @JsonProperty("ts_us")
        public Long tsUs;

        @JsonProperty("ts_ns")
        public Long tsNs;

        public Transaction transaction;

        public static class Source {
            public String version;
            public String connector;
            public String name;

            @JsonProperty("ts_ms")
            public long tsMs;

            @JsonProperty("ts_us")
            public Long tsUs;

            @JsonProperty("ts_ns")
            public Long tsNs;

            public String snapshot;
            public String db;
            public String sequence;
            public String table;

            @JsonProperty("server_id")
            public long serverId;

            @JsonProperty("gtid")
            public String gtid;

            public String file;
            public long pos;
            public int row;
            public Long thread;
            public String query;
        }

        public static class Transaction {
            public String id;

            @JsonProperty("total_order")
            public long totalOrder;

            @JsonProperty("data_collection_order")
            public long dataCollectionOrder;
        }
    }
}
