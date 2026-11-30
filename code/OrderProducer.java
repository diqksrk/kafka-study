import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

public class OrderProducer {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());

        try (var producer = new KafkaProducer<String, String>(props)) {
            var record = new ProducerRecord<>("orders", "kang", "cart");
            producer.send(record, (meta, e) -> {
                if (e != null) { System.out.println("failed: " + e); return; }
                System.out.printf("partition=%d offset=%d%n",
                        meta.partition(), meta.offset());
            });
            System.out.println("send() returned");
        }
    }
}
