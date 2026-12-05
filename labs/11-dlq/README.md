# 실습 11. 실패한 레코드를 DLQ 로

처리하다 실패한 레코드를 세 번까지 시도하고, 그래도 안 되면 DLQ 토픽 `jobs-dlt` 로 옮기는 프로그램을 돌립니다. DLQ 에 무엇이 남는지 보고, 고친 값으로 재처리(redrive)합니다. 탭 ① 에 처리 프로그램을 켜 두고 탭 ② 에서 칩니다.

명령은 모두 **내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다. 아직 서버에 안 들어갔으면 [접속 가이드](../../docs/CONNECT.md) 부터. 단계마다 **할 일 → 명령 → 나와야 할 화면(예시) → 확인** 순서이고, 명령 아래 **명령 풀이** 표(조각마다 뜻 · 이렇게 치는 이유)가 있습니다. 화면의 오프셋 · ID · 시각은 사람마다 다릅니다.

> **처음이거나 서버가 새것이면** — 내 서버에서 아래 세 줄로 자바 · 카프카 · 브로커 · 2회차 코드를 갖춘 뒤 실습 11 을 시작합니다([solutions/ready-2.sh](../../solutions/ready-2.sh) · 이미 있는 것은 건너뜀).
>
> ```bash
> curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/ready-2.sh
> bash ready-2.sh
> source ~/.bashrc
> ```

### ① 실패하면 DLQ 로

jobs 와 DLQ 토픽 jobs-dlt 를 만들고 세 건을 보낸 뒤, 처리 프로그램을 탭 ① 에 켜 둡니다.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic jobs --partitions 1
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic jobs-dlt --partitions 1   # DLQ
printf "job-1\nbad-2\njob-3\n" | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic jobs
java -cp "$HOME/kafka/libs/*" ~/code/DlqConsumer.java              # 탭 ① · 켜 둔 채 다음 단계
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--create --topic jobs-dlt` | 처리 못 한 레코드를 모아 둘 토픽(DLQ)을 미리 만듭니다. 이름은 Spring Kafka 기본 규칙 `<원래 토픽>-dlt` 를 따랐습니다. 없는 토픽에 보내면 브로커가 기본값(파티션 1)으로 저절로 만들지만, 토픽은 먼저 만듭니다(1회차 실습 6 의 장애 3). |
| `printf "job-1\nbad-2\njob-3\n" \| …` | 세 건을 보냅니다. 처리 프로그램은 값에 bad 가 들어 있으면 실패하게 만들어 두었습니다 — 둘째 건이 '몇 번을 해도 실패하는 레코드'(영구적 실패). |
| `DlqConsumer.java` | 그룹 `jobs-worker` 로 `jobs` 를 한 건씩 처리하고 오프셋을 커밋합니다. 실패하면 1초 간격으로 두 번 더 재시도하고(모두 세 번), 그래도 안 되면 `jobs-dlt` 에 원래 값과 헤더(원래 토픽 · 파티션 · 오프셋 · 에러)를 붙여 보낸 뒤 그 레코드의 오프셋을 커밋하고 다음 건으로 갑니다. |

나와야 할 화면 (예시)

```text
done  job-1
fail  bad-2 (attempt 1) cannot parse 'bad-2'
fail  bad-2 (attempt 2) …   fail  bad-2 (attempt 3) …     ← 1초 간격으로 다시
  ->  jobs-dlt (from offset 1)                  ← 세 번 해도 안 되면 DLQ 로
done  job-3                                     ← 뒤의 레코드는 그대로 처리
```

**확인** — bad-2 가 세 번 실패해 jobs-dlt 로 간 뒤 job-3 이 done 이면 됩니다. 실패한 한 건 때문에 뒤가 멈추지 않았습니다.

**막히면** — 첫 줄까지 몇 초는 컴파일 · 탭 ① 은 끄지 않고 다음 단계는 탭 ② 에서.

### ② DLQ 에 무엇이 남았나

탭 ② 에서 jobs-dlt 를 헤더까지 읽고, 처리 그룹 jobs-worker 가 끝까지 갔는지 봅니다.

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic jobs-dlt --from-beginning \
  --formatter-property print.headers=true                       # 한 건 보이면 Ctrl+C
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group jobs-worker
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--formatter-property print.headers=true` | 값 앞에 헤더를 `이름:값` 으로 같이 찍습니다. DLQ 레코드는 헤더에 '어디서 왜 왔나' 가 들어 있어 이것부터 봅니다. |
| `--describe --group jobs-worker` | 흐름이 블로킹되지 않았는지 봅니다 — 커밋된 오프셋이 LEO(3)까지 갔고 LAG 가 0 이면 실패한 건을 넘어 끝까지 처리한 것. |

나와야 할 화면 (예시)

```text
kafka_dlt-original-topic:jobs,kafka_dlt-original-partition:0,kafka_dlt-original-offset:1,
kafka_dlt-exception-message:cannot parse 'bad-2'      bad-2    ← 실제로는 한 줄 · 헤더 다음에 값
^CProcessed a total of 1 messages
GROUP        TOPIC  PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID …
jobs-worker  jobs   0          3               3               0    consumer-jobs-worker-1-…
```

**확인** — 헤더에 원래 토픽 · 파티션 · 오프셋 · 에러가 있고 LAG 가 0 이면 됩니다. 실패한 것은 따로 남고 흐름은 끝까지 갔습니다.

### ③ 고쳐서 재처리(redrive)

원인을 고쳤다고 치고, DLQ 의 레코드를 고친 값으로 jobs 에 다시 씁니다(redrive). 탭 ① 을 봅니다.

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic jobs-dlt --from-beginning \
  --max-messages 1 | sed 's/bad/fixed/' \
  | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic jobs     # 탭 ②
kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic jobs-dlt
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--max-messages 1` | 한 건만 읽고 저절로 끝납니다. 앞이 끝나야 파이프(`\|`) 뒤의 프로듀서도 입력이 끝나 같이 끝납니다. |
| `sed 's/bad/fixed/'` | 읽은 값의 bad 를 fixed 로 바꿉니다 — '원인을 고친 값' 대신입니다. 실제로는 원인(코드 · 데이터)을 고친 뒤 값은 그대로 재처리(redrive)하는 일이 많습니다. |
| `\| kafka-console-producer.sh --topic jobs` | 고친 값을 원래 토픽에 다시 씁니다(DLQ 재처리 · redrive). DLQ 의 레코드는 지워지지 않고 남아, 누가 언제 재처리했는지는 따로 적어 둡니다. |

나와야 할 화면 (예시)

```text
Processed a total of 1 messages
done  fixed-2                                   ← 탭 ① · redrive 한 것을 처리
jobs-dlt:0:1                                    ← DLQ 의 원본은 그대로 남음
```

**확인** — 탭 ① 에 done fixed-2 가 나오면 됩니다. DLQ 재처리(redrive)는 DLQ 를 읽어 원래 토픽에 다시 쓰는 일이고, DLQ 원본은 남습니다.

**막히면** — 탭 ① 을 껐으면 다시 켜면 처리함 · 끝나면 탭 ① 은 Ctrl+C.

[← 실습 10](../10-rebalance/README.md) · [전체 한 장으로 보기 — HANDS_ON_2.md](../../HANDS_ON_2.md) · [실습 12 →](../12-fix-it/README.md)
