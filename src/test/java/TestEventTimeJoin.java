import com.example.debezium.DebeziumRecord;
import com.example.pojo.User;
import com.example.pojo.UserContact;
import com.example.FlinkJoinFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

public class TestEventTimeJoin {
    
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1); // For easier debugging
        
        // Create test data sources
        DataStream<DebeziumRecord<User>> userRecordStream = env
            .addSource(new TestUserSource())
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<DebeziumRecord<User>>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                    .withTimestampAssigner((record, timestamp) -> record.getTimestamp())
            );
            
        DataStream<DebeziumRecord<UserContact>> userContactRecordStream = env
            .addSource(new TestUserContactSource())
            .assignTimestampsAndWatermarks(
                WatermarkStrategy.<DebeziumRecord<UserContact>>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                    .withTimestampAssigner((record, timestamp) -> record.getTimestamp())
            );
        
        // Extract data streams
        DataStream<User> userStream = userRecordStream.map(DebeziumRecord::getData);
        DataStream<UserContact> userContactStream = userContactRecordStream.map(DebeziumRecord::getData);
        
        // Test the join
        DataStream<JoinedUser> joinedStream = userStream
            .keyBy(User::getId)
            .connect(userContactStream.keyBy(UserContact::getUserId))
            .process(new FlinkJoinFunction());
        
        // Print results
        userRecordStream.print("USER-WITH-TIMESTAMP");
        userContactRecordStream.print("CONTACT-WITH-TIMESTAMP");
        joinedStream.print("JOINED-RESULT");
        
        env.execute("Test Event Time Join");
    }
    
    static class TestUserSource implements SourceFunction<DebeziumRecord<User>> {
        private volatile boolean running = true;
        
        @Override
        public void run(SourceContext<DebeziumRecord<User>> ctx) throws Exception {
            long baseTime = System.currentTimeMillis();
            
            // Emit test data with specific timestamps
            ctx.collect(new DebeziumRecord<>(
                new User(1L, "John", "john@example.com", "2024-01-01T10:00:00Z"), 
                baseTime + 1000  // timestamp: +1 second
            ));
            
            TimeUnit.SECONDS.sleep(2);
            
            ctx.collect(new DebeziumRecord<>(
                new User(2L, "Jane", "jane@example.com", "2024-01-01T10:00:05Z"), 
                baseTime + 5000  // timestamp: +5 seconds
            ));
            
            TimeUnit.SECONDS.sleep(10); // Keep running for joins to complete
        }
        
        @Override
        public void cancel() { running = false; }
    }
    
    static class TestUserContactSource implements SourceFunction<DebeziumRecord<UserContact>> {
        private volatile boolean running = true;
        
        @Override
        public void run(SourceContext<DebeziumRecord<UserContact>> ctx) throws Exception {
            long baseTime = System.currentTimeMillis();
            
            TimeUnit.SECONDS.sleep(1); // Delay to test out-of-order
            
            // Emit contact data with different timestamps
            ctx.collect(new DebeziumRecord<>(
                new UserContact(10L, 1L, "555-1234", "123 Main St"), 
                baseTime + 2000  // timestamp: +2 seconds (after user 1)
            ));
            
            TimeUnit.SECONDS.sleep(1);
            
            ctx.collect(new DebeziumRecord<>(
                new UserContact(20L, 2L, "555-5678", "456 Oak Ave"), 
                baseTime + 4000  // timestamp: +4 seconds (before user 2)
            ));
            
            TimeUnit.SECONDS.sleep(10);
        }
        
        @Override
        public void cancel() { running = false; }
    }
}