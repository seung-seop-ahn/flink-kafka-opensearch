package com.example.debezium;

import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import java.io.IOException;

public class DebeziumDeserializationSchemaWithTimestamp<T> implements DeserializationSchema<DebeziumRecord<T>> {
    private final ObjectMapper mapper = new ObjectMapper();
    private final Class<T> clazz;

    public DebeziumDeserializationSchemaWithTimestamp(Class<T> clazz) {
        this.clazz = clazz;
    }

    @Override
    public DebeziumRecord<T> deserialize(byte[] message) throws IOException {
        JavaType wrapperType = mapper.getTypeFactory()
                .constructParametricType(DebeziumData.class, clazz);
        DebeziumData<T> wrapper = mapper.readValue(message, wrapperType);
        
        T data = wrapper.payload.after;
        long timestamp = wrapper.payload.tsMs;
        
        return new DebeziumRecord<>(data, timestamp);
    }

    @Override
    public boolean isEndOfStream(DebeziumRecord<T> nextElement) {
        return false;
    }

    @Override
    public TypeInformation<DebeziumRecord<T>> getProducedType() {
        return new TypeHint<DebeziumRecord<T>>() {}.getTypeInfo();
    }
}