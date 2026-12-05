import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

// 2회차 실습 9 — tx 토픽에 트랜잭션으로 보낸다
//   java -cp "$HOME/kafka/libs/*" TxDemo.java          <- a1 a2 a3 을 보내고 어보트(abort) → c1 c2 c3 을 보내고 트랜잭션 커밋(commit)
//   java -cp "$HOME/kafka/libs/*" TxDemo.java open     <- o1 을 보내고 커밋하지 않은 채 기다림 · Enter 를 치면 어보트(abort)
public class TxDemo {
    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("transactional.id", "tx-demo");
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        boolean open = args.length > 0 && args[0].equals("open");
        if (open) {
            props.put("transaction.timeout.ms", "600000");   // 열어 둔 채 10분까지 (기본 1분이면 코디네이터가 먼저 어보트)
        }

        var producer = new KafkaProducer<String, String>(props);
        producer.initTransactions();

        if (open) {
            producer.beginTransaction();
            producer.send(new ProducerRecord<>("tx", "o1"));
            producer.flush();
            System.out.println("sent o1 - not committed yet. press Enter to abort");
            System.in.read();
            producer.abortTransaction();
            System.out.println("abort");
            producer.close();
            return;
        }

        producer.beginTransaction();
        for (String v : new String[] {"a1", "a2", "a3"}) {
            producer.send(new ProducerRecord<>("tx", v));
        }
        producer.flush();
        System.out.println("sent a1 a2 a3");
        producer.abortTransaction();
        System.out.println("abort");

        producer.beginTransaction();
        for (String v : new String[] {"c1", "c2", "c3"}) {
            producer.send(new ProducerRecord<>("tx", v));
        }
        producer.flush();
        System.out.println("sent c1 c2 c3");
        producer.commitTransaction();
        System.out.println("commit");
        producer.close();
    }
}
