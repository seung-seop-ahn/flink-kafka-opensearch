package com.example.opensearch;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

public class OpenSearchRestSink<T> implements SinkWriter<T> {

    private final ObjectMapper objectMapper;
    private final CloseableHttpClient httpClient;
    private final String endpoint;
    private final String authHeader;

    public OpenSearchRestSink(OpenSearchConfig config) {
        this.objectMapper = new ObjectMapper();
        this.httpClient = HttpClients.createDefault();
        this.endpoint = config.getReqEndpoint();
        this.authHeader = "Basic " + Base64.getEncoder().encodeToString(
                (config.getUser() + ":" + config.getPassword()).getBytes(StandardCharsets.UTF_8)
        );
    }

    @Override
    public void write(T element, Context context) throws IOException {
        String id = extractId(element);
        String json = objectMapper.writeValueAsString(element);

        HttpPut request = new HttpPut(endpoint + "/" + id);
        request.setHeader("Content-Type", "application/json");
        request.setHeader("Authorization", authHeader);
        request.setEntity(new StringEntity(json, StandardCharsets.UTF_8));

        var response = httpClient.execute(request);
        int status = response.getStatusLine().getStatusCode();
        if (status >= 300) {
            System.err.println("Failed to POST to OpenSearch: " + status + " - " + json);
        }
        response.close();
    }

    @Override
    public void flush(boolean endOfInput) {
    }

    @Override
    public void close() throws Exception {
        httpClient.close();
    }

    private String extractId(T element) {
        for (Field field : element.getClass().getDeclaredFields()) {
            if (field.isAnnotationPresent(OpenSearchKey.class)) {
                try {
                    field.setAccessible(true);
                    Object result = field.get(element);
                    if (result != null) return result.toString();
                } catch (Exception ignored) {
                }
            }
        }

        throw new IllegalArgumentException("OPENSEARCH_KEY_REQUIRED: " + element.getClass().getSimpleName());
    }
}
