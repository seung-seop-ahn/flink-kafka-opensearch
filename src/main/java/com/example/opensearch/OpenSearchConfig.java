package com.example.opensearch;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.Setter;

import java.io.Serializable;
import java.util.Properties;

@Setter
@Getter
@AllArgsConstructor
public class OpenSearchConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private String user;
    private String password;
    private String index;
    private String endpoint;
    private String reqEndpoint;

    public OpenSearchConfig(Properties properties) {
        this.user = properties.getProperty("user");
        this.password = properties.getProperty("password");
        this.index = properties.getProperty("index");
        this.endpoint = properties.getProperty("endpoint");

        this.reqEndpoint = endpoint + "/" + index + "/_doc";
    }

    public static OpenSearchConfig getByProperties(Properties properties) {
        return new OpenSearchConfig(properties);
    }
}
