import java.io.FileWriter;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

// 2회차 실습 8 — pay 토픽을 한 건씩 '처리'(~/done-<방식>.txt 에 값 한 줄)하고 커밋한다. 둘째 값을 주면 그 값에서 죽는다
//   java -cp "$HOME/kafka/libs/*" CommitDemo.java auto 4      <- 자동 커밋(5초마다) · 값 4 를 처리하고 죽음
//   java -cp "$HOME/kafka/libs/*" CommitDemo.java after 4     <- 처리한 뒤 커밋 · 값 4 를 처리하고 커밋 전에 죽음
//   java -cp "$HOME/kafka/libs/*" CommitDemo.java before 4    <- 커밋한 뒤 처리 · 값 4 를 커밋하고 처리 전에 죽음
// 죽는 것은 Runtime.halt — kill -9 처럼 정리(커밋 · 그룹에서 나가기) 없이 끝난다. 그룹 이름은 pay-<방식>
public class CommitDemo {
    public static void main(String[] args) throws Exception {
        String mode = args[0];
        String crashAt = args.length > 1 ? args[1] : null;
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("group.id", "pay-" + mode);
        props.put("auto.offset.reset", "earliest");
        props.put("enable.auto.commit", mode.equals("auto") ? "true" : "false");
        props.put("session.timeout.ms", "10000");   // 죽은 컨슈머를 10초 만에 그룹에서 뺀다 (기본 45초)
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());

        String file = System.getProperty("user.home") + "/done-" + mode + ".txt";
        try (var consumer = new KafkaConsumer<String, String>(props); var done = new FileWriter(file, true)) {
            consumer.subscribe(List.of("pay"));
            while (true) {
                for (var r : consumer.poll(Duration.ofMillis(500))) {
                    var next = Map.of(new TopicPartition(r.topic(), r.partition()), new OffsetAndMetadata(r.offset() + 1));
                    boolean crash = r.value().equals(crashAt);

                    if (mode.equals("before")) {                 // 커밋 먼저
                        consumer.commitSync(next);
                        System.out.printf("commit    next=%d%n", r.offset() + 1);
                        if (crash) {
                            die("before processing " + r.value());
                        }
                    }
                    done.write(r.value() + "\n");                // '처리' = 파일에 한 줄
                    done.flush();
                    System.out.printf("processed %s  (offset %d)%n", r.value(), r.offset());
                    if (crash && !mode.equals("before")) {
                        die(mode.equals("after") ? "before commit" : "auto commit not yet");
                    }
                    if (mode.equals("after")) {                  // 처리한 뒤 커밋
                        consumer.commitSync(next);
                        System.out.printf("commit    next=%d%n", r.offset() + 1);
                    }
                }
            }
        }
    }

    static void die(String where) {
        System.out.println("!! crash: " + where);
        Runtime.getRuntime().halt(1);
    }
}
