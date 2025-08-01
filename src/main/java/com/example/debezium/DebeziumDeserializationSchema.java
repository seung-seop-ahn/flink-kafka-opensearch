package com.example.debezium;

import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import java.io.IOException;

public class DebeziumDeserializationSchema<T> implements DeserializationSchema<T> {
    private final ObjectMapper mapper = new ObjectMapper();
    private final Class<T> clazz;

    public DebeziumDeserializationSchema(Class<T> clazz) {
        this.clazz = clazz;
    }

    @Override
    public T deserialize(byte[] message) throws IOException {
        JavaType wrapperType = mapper.getTypeFactory()
                .constructParametricType(DebeziumData.class, clazz);
        DebeziumData<T> wrapper = mapper.readValue(message, wrapperType);
        return wrapper.payload.after;
    }


    @Override
    public boolean isEndOfStream(T nextElement) {
        return false;
    }

    @Override
    public TypeInformation<T> getProducedType() {
        return TypeInformation.of(clazz);
    }
}
