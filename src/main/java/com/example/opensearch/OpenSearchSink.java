package com.example.opensearch;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;

public class OpenSearchSink<T> implements Sink<T> {
    private final OpenSearchConfig config;

    public OpenSearchSink(OpenSearchConfig config) {
        this.config = config;
    }

    @Override
    @Deprecated
    public SinkWriter<T> createWriter(InitContext context) {
        return createWriter((WriterInitContext) context);
    }

    @Override
    public SinkWriter<T> createWriter(WriterInitContext context) {
        return new OpenSearchRestSink<>(config);
    }
}
