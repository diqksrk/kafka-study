import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import java.util.TreeSet;

import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

// 2회차 실습 10 — rb 토픽(파티션 3)을 그룹으로 읽으며, 파티션을 할당받고 반납할 때마다 찍는다
//   java -cp "$HOME/kafka/libs/*" RebalanceDemo.java A eager     <- 탭 ① · 다 내려놓고 다시 나누기 (RangeAssignor)
//   java -cp "$HOME/kafka/libs/*" RebalanceDemo.java B eager     <- 탭 ② · 같은 그룹에 하나 더
//   방식: eager (classic · RangeAssignor) · coop (classic · CooperativeStickyAssignor) · new (group.protocol=consumer)
//   셋째 값 = 레코드 한 건 처리에 걸리는 초 (느린 처리 · 이때 max.poll.interval.ms 는 10초)
// 그룹 이름은 rb-<방식> — 방식마다 다른 그룹
public class RebalanceDemo {
    static final TreeSet<String> owned = new TreeSet<>();
    static volatile boolean stopping = false;

    public static void main(String[] args) throws Exception {
        String name = args[0];
        String mode = args[1];
        int slow = args.length > 2 ? Integer.parseInt(args[2]) : 0;
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("group.id", "rb-" + mode);
        props.put("client.id", name);
        props.put("auto.offset.reset", "earliest");
        props.put("enable.auto.commit", "false");
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        if (mode.equals("eager")) {
            props.put("partition.assignment.strategy", "org.apache.kafka.clients.consumer.RangeAssignor");
        } else if (mode.equals("coop")) {
            props.put("partition.assignment.strategy", "org.apache.kafka.clients.consumer.CooperativeStickyAssignor");
        } else {
            props.put("group.protocol", "consumer");
        }
        if (slow > 0) {
            props.put("max.poll.interval.ms", "10000");
        }

        try (var consumer = new KafkaConsumer<String, String>(props)) {
            consumer.subscribe(List.of("rb"), new ConsumerRebalanceListener() {
                public void onPartitionsRevoked(Collection<TopicPartition> parts) {
                    show(name, "revoked ", parts, false);
                }

                public void onPartitionsAssigned(Collection<TopicPartition> parts) {
                    show(name, "assigned", parts, true);
                }

                public void onPartitionsLost(Collection<TopicPartition> parts) {
                    show(name, "lost    ", parts, false);
                }
            });
            var main = Thread.currentThread();
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {   // Ctrl+C -> poll 을 깨워 close 로 그룹에서 바로 나간다
                stopping = true;
                consumer.wakeup();
                try {
                    main.join(5000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
            try {
                while (!stopping) {
                    var records = consumer.poll(Duration.ofMillis(1000));
                    for (var r : records) {
                        System.out.printf("[%s] rb-%d offset=%d value=%s%n", name, r.partition(), r.offset(), r.value());
                        Thread.sleep(slow * 1000L);
                        if (stopping) {
                            break;
                        }
                    }
                    if (!records.isEmpty()) {
                        try {
                            consumer.commitSync();
                        } catch (CommitFailedException e) {
                            System.out.printf("[%s] commit failed - %s%n", name, e.getClass().getSimpleName());
                        }
                    }
                }
            } catch (WakeupException e) {
                // Ctrl+C 로 끄는 중 — try 를 나가며 close() 가 그룹에서 나간다
            }
        }
    }

    static void show(String name, String what, Collection<TopicPartition> parts, boolean add) {
        var names = new TreeSet<String>();
        parts.forEach(p -> names.add(p.toString()));
        if (add) {
            owned.addAll(names);
        } else {
            owned.removeAll(names);
        }
        System.out.printf("[%s] %s %s -> now %s%n", name, what, names, owned);
    }
}
