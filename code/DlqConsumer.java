import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

// 2회차 실습 11 — jobs 토픽을 처리한다. 값에 bad 가 들어 있으면 처리 실패
//   java -cp "$HOME/kafka/libs/*" DlqConsumer.java            <- 1초 간격으로 두 번 더 재시도하고, 그래도 실패하면 jobs-dlt 로 보내고 다음 건
//   java -cp "$HOME/kafka/libs/*" DlqConsumer.java forever    <- DLQ 없이 될 때까지 다시 (그 파티션이 멈춘다)
// 레코드마다 처리(또는 DLQ 로 옮김)한 뒤 커밋한다. 그룹 이름은 jobs-worker
public class DlqConsumer {
    static volatile boolean stopping = false;

    public static void main(String[] args) throws Exception {
        boolean forever = args.length > 0 && args[0].equals("forever");
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("group.id", "jobs-worker");
        props.put("auto.offset.reset", "earliest");
        props.put("enable.auto.commit", "false");
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        Properties pp = new Properties();
        pp.put("bootstrap.servers", "localhost:9092");
        pp.put("key.serializer", StringSerializer.class.getName());
        pp.put("value.serializer", StringSerializer.class.getName());

        try (var consumer = new KafkaConsumer<String, String>(props); var dlq = new KafkaProducer<String, String>(pp)) {
            consumer.subscribe(List.of("jobs"));
            var main = Thread.currentThread();
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {   // Ctrl+C · kill -> close 로 그룹에서 바로 나간다
                stopping = true;
                consumer.wakeup();
                try {
                    main.join(5000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
            try {
                work(consumer, dlq, forever);
            } catch (WakeupException e) {
                // 끄는 중 — try 를 나가며 close() 가 그룹에서 나간다
            }
        }
    }

    static void work(KafkaConsumer<String, String> consumer, KafkaProducer<String, String> dlq, boolean forever)
            throws Exception {
        while (!stopping) {
            for (var r : consumer.poll(Duration.ofMillis(500))) {
                for (int attempt = 1; ; attempt++) {
                    try {
                        process(r.value());
                        System.out.printf("done  %s%n", r.value());
                        break;
                    } catch (Exception e) {
                        System.out.printf("fail  %s (attempt %d) %s%n", r.value(), attempt, e.getMessage());
                        if (!forever && attempt == 3) {                       // 세 번 해 봐도 안 되면 DLQ 로
                            var out = new ProducerRecord<>("jobs-dlt", r.key(), r.value());
                            out.headers().add("kafka_dlt-original-topic", bytes(r.topic()));
                            out.headers().add("kafka_dlt-original-partition", bytes("" + r.partition()));
                            out.headers().add("kafka_dlt-original-offset", bytes("" + r.offset()));
                            out.headers().add("kafka_dlt-exception-message", bytes(e.getMessage()));
                            dlq.send(out).get();
                            System.out.printf("  ->  jobs-dlt (from offset %d)%n", r.offset());
                            break;
                        }
                        if (stopping) {
                            return;                                           // 끄는 중이면 커밋하지 않고 나감
                        }
                        Thread.sleep(1000);
                    }
                }
                consumer.commitSync(Map.of(new TopicPartition(r.topic(), r.partition()),
                        new OffsetAndMetadata(r.offset() + 1)));
            }
        }
    }

    static void process(String value) {
        if (value.contains("bad")) {
            throw new IllegalArgumentException("cannot parse '" + value + "'");
        }
    }

    static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
