package com.example;

import com.example.common.PropertiesLoader;
import com.example.debezium.DebeziumDeserializationSchemaWithTimestamp;
import com.example.debezium.DebeziumRecord;
import com.example.kafka.KafkaConfig;
import com.example.kafka.KafkaConnectorFactory;
import com.example.opensearch.OpenSearchConfig;
import com.example.opensearch.OpenSearchSink;
import com.example.pojo.JoinedUser;
import com.example.pojo.User;
import com.example.pojo.UserContact;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;

import java.time.Duration;
import java.util.Map;
import java.util.Properties;

public class FlinkMain {
    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(1000);

        Map<String, Properties> applicationProperties = PropertiesLoader.load(env);
        Properties authProperties = applicationProperties.getOrDefault("AuthProperties", new Properties());

        // Source Properties
        Properties userProperties = PropertiesLoader.merge(applicationProperties.get("SourceUsers"), authProperties);
        Properties userContactProperties = PropertiesLoader.merge(applicationProperties.get("SourceUserContacts"), authProperties);
        Properties openSearchProperties = applicationProperties.get("OpenSearch");

        // User
        KafkaSource<DebeziumRecord<User>> userSource = KafkaConnectorFactory.createSource(
                KafkaConfig.getByProperties(userProperties),
                new DebeziumDeserializationSchemaWithTimestamp<>(User.class)
        );
        DataStream<DebeziumRecord<User>> userRecordStream = env.fromSource(
                userSource,
                WatermarkStrategy.<DebeziumRecord<User>>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner((record, timestamp) -> record.getTimestamp()),
                "source-users"
        );
        DataStream<User> userStream = userRecordStream.map(DebeziumRecord::getData)
                .returns(TypeInformation.of(User.class));

        // UserContact
        KafkaSource<DebeziumRecord<UserContact>> userContatctSource = KafkaConnectorFactory.createSource(
                KafkaConfig.getByProperties(userContactProperties),
                new DebeziumDeserializationSchemaWithTimestamp<>(UserContact.class)
        );
        DataStream<DebeziumRecord<UserContact>> userContactRecordStream = env.fromSource(
                userContatctSource,
                WatermarkStrategy.<DebeziumRecord<UserContact>>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner((record, timestamp) -> record.getTimestamp()),
                "source-user-contacts"
        );
        DataStream<UserContact> userContactStream = userContactRecordStream.map(DebeziumRecord::getData)
                .returns(TypeInformation.of(UserContact.class));

        // JoinedUser - Event Time Based Join
        DataStream<JoinedUser> joinedUserStream = userStream
                .keyBy(User::getId)
                .connect(userContactStream.keyBy(UserContact::getUserId))
                .process(new FlinkJoinFunction());

        // Debug: Print with labels and timestamps
        userStream.print("USER-STREAM");
        userContactStream.print("USERCONTACT-STREAM");
        joinedUserStream.print("JOINED-USER-STREAM");
        
        // Add debugging for record processing
        userRecordStream.map(record -> {
            System.out.println("USER RECORD - ID: " + record.getData().getId() + 
                             ", Timestamp: " + record.getTimestamp() + 
                             ", Data: " + record.getData());
            return record;
        });
        
        userContactRecordStream.map(record -> {
            System.out.println("USERCONTACT RECORD - UserID: " + record.getData().getUserId() + 
                             ", Timestamp: " + record.getTimestamp() + 
                             ", Data: " + record.getData());
            return record;
        });

        // OpenSearch Sink
        joinedUserStream.sinkTo(new OpenSearchSink<>(OpenSearchConfig.getByProperties(openSearchProperties)));

        env.execute("example-test");
    }
}
