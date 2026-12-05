import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

// 2회차 실습 7 — 1초에 한 건씩 ticks 토픽에 보내고, 결과를 콜백으로 찍는다 (ok = 브로커 ack · FAIL = 최종 전송 실패)
//   java -cp "$HOME/kafka/libs/*" ~/code/TickProducer.java 60                     <- 기본 설정 그대로
//   java -cp "$HOME/kafka/libs/*" ~/code/TickProducer.java 60 max.block.ms=5000   <- send() 가 기다리는 시간을 5초로
// 둘째 값부터는 '이름=값' 으로 준 프로듀서 설정을 더한다
public class TickProducer {
    public static void main(String[] args) throws Exception {
        int count = Integer.parseInt(args[0]);
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        for (int i = 1; i < args.length; i++) {
            String[] kv = args[i].split("=", 2);
            props.put(kv[0], kv[1]);
        }

        try (var producer = new KafkaProducer<String, String>(props)) {
            for (int i = 1; i <= count; i++) {
                String value = "tick-" + i;
                try {
                    producer.send(new ProducerRecord<>("ticks", value), (meta, e) -> {
                        if (e == null) {
                            System.out.printf("%s ok   %s offset=%d%n", now(), value, meta.offset());
                        } else {                                  // 시간 상한(max.block.ms · delivery.timeout.ms)을 넘김
                            System.out.printf("%s FAIL %s %s%n", now(), value, e.getClass().getSimpleName());
                        }
                    });
                } catch (Exception e) {                           // send() 가 바로 던지는 오류 (4.4 에서는 시간 초과도 콜백으로 옴)
                    System.out.printf("%s FAIL %s send() %s%n", now(), value, e.getClass().getSimpleName());
                }
                Thread.sleep(1000);
            }
        }
    }

    static String now() {
        return LocalTime.now().format(DateTimeFormatter.ofPattern("HH:mm:ss"));
    }
}
