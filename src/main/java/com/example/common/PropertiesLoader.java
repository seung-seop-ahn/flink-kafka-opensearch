package com.example.common;

import com.amazonaws.services.kinesisanalytics.runtime.KinesisAnalyticsRuntime;
import org.apache.flink.streaming.api.environment.LocalStreamEnvironment;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.logging.log4j.Logger;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URL;
import java.util.Map;
import java.util.Properties;

public class PropertiesLoader {
    private static final Logger LOGGER = LoggerProvider.getLogger();
    private static final String LOCAL_APPLICATION_PROPERTIES_RESOURCE = "flink-application-properties-dev.json";

    private PropertiesLoader() {
    }

    public static boolean isLocal(StreamExecutionEnvironment env) {
        return env instanceof LocalStreamEnvironment;
    }

    public static Properties merge(Properties t1, Properties t2) {
        t1.putAll(t2);
        return t1;
    }

    public static Map<String, Properties> load(StreamExecutionEnvironment env) throws IOException {
        if (isLocal(env)) {
            LOGGER.info("PROPERTIES: '{}'", LOCAL_APPLICATION_PROPERTIES_RESOURCE);
            URL resource = PropertiesLoader.class.getClassLoader().getResource(LOCAL_APPLICATION_PROPERTIES_RESOURCE);

            if (resource == null) {
                throw new FileNotFoundException("RESOURCE_NOT_FOUND");
            }

            return KinesisAnalyticsRuntime.getApplicationProperties(resource.getPath());
        }

        return KinesisAnalyticsRuntime.getApplicationProperties();
    }
}
