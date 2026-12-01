# 실습 3. 키와 파티션

키가 없을 때와 있을 때 레코드가 어느 파티션으로 가는지, 파티션 수를 늘리면 같은 키가 어디로 가는지 봅니다.

명령은 모두 **내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다. 아직 서버에 안 들어갔으면 [접속 가이드](../../docs/CONNECT.md) 부터. 단계마다 **할 일 → 명령 → 나와야 할 화면(예시) → 확인** 순서이고, 명령 아래 **명령 풀이** · **왜 이렇게 치나** 가 있습니다. 화면의 오프셋 · ID · 시각은 사람마다 다릅니다.

> **뒤처졌으면** — 내 서버에서 아래 세 줄을 치면 앞 실습을 한 번에 해 두어 실습 3 부터 할 수 있습니다([solutions/catch-up.sh](../../solutions/catch-up.sh) · 이미 한 것은 건너뜀).
>
> ```bash
> curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/catch-up.sh
> bash catch-up.sh 3
> source ~/.bashrc
> ```

### ① 키 없이 열 줄

1 부터 10 까지 열 줄을 키 없이 보내고, 파티션마다 몇 건이 됐는지 봅니다.

```bash
seq 1 10 | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders     # 1~10 을 키 없이
kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic orders
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `seq 1 10 \|` | 1 ~ 10 을 한 줄씩 만들어 넘김 |

**왜 이렇게 치나**

- **seq 를 파이프로 넘기는 이유** — 열 줄을 손으로 치는 대신 `seq 1 10` 이 만든 줄을 프로듀서에 넘깁니다. 줄이 끝나면 프로듀서도 저절로 끝납니다.
- **한 파티션에 몰리는 이유** — 키가 없으면 16KB(batch.size)를 보낼 때까지 한 파티션에 붙어 있다가 다른 파티션으로 옮깁니다. 열 줄은 16KB 가 안 됩니다.

나와야 할 화면 (예시)

```text
[ec2-user@user1 ~]$ kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic orders
orders:0:10                   ← 열 줄이 한 파티션으로 (어느 쪽인지는 사람마다)
orders:1:3
orders:2:0
```

**확인** — 열 줄이 한 파티션에 몰리면 됩니다. 키가 없으면 그 파티션에 16KB(batch.size)를 보낼 때까지 붙어 있습니다.

### ② 키를 붙여서

'키:값' 으로 읽게 하는 설정을 만들고, kang · han · kim 의 cart · pay 를 보낸 뒤 키 있는 것만 읽습니다.

```bash
printf "parse.key=true\nkey.separator=:\n" > ~/key.properties        # "키:값" 으로 읽게
printf "kang:cart\nhan:cart\nkim:cart\nkang:pay\nhan:pay\nkim:pay\n" | \
  kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders \
  --reader-config ~/key.properties                    # 읽기 설정 — '키:값' 을 나눠 보냄
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning \
  --formatter-config ~/show.properties | grep -v null    # 키 있는 것만 · 다 보이면 Ctrl+C
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `--reader-config ~/key.properties` | 읽기 설정 — '키:값' 을 나눠 보냄 |

**왜 이렇게 치나**

- **key.properties 를 만드는 이유** — `parse.key=true` · `key.separator=:` 가 있어야 한 줄을 ':' 앞(키)과 뒤(값)로 나눕니다. 없으면 kang:cart 전체가 값이고 키는 null.
- **같은 키가 같은 파티션인 이유** — 파티션 = 키의 해시를 파티션 수로 나눈 나머지. 계산이라 누가 해도 kang 은 0 입니다.
- **| grep -v null** — ① 에서 키 없이 보낸 줄(키 null)을 빼고 키 있는 것만 봅니다.

나와야 할 화면 (예시)

```text
Partition:2     Offset:0        kim     cart
Partition:2     Offset:1        kim     pay
Partition:1     Offset:3        han     cart
Partition:1     Offset:4        han     pay
Partition:0     Offset:10       kang    cart
Partition:0     Offset:11       kang    pay
```

**확인** — kang 은 0, han 은 1, kim 은 2 — 누가 해도 같은 파티션이고, 키마다 cart → pay 순서 그대로면 됩니다.

**막히면** — 오프셋 숫자와 줄 순서는 사람마다 다릅니다 · 파티션 번호만 맞으면 됩니다.

### ③ 파티션을 늘리면 (1)

새 토픽 resize(파티션 3)에 kang · han · kim 을 한 번 보내고, 파티션을 4개로 늘립니다.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic resize --partitions 3
printf "kang:1\nhan:1\nkim:1\n" | kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic resize --reader-config ~/key.properties
kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic resize --partitions 4    # 3 → 4
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic resize | head -1
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `--alter --partitions 4` | 파티션 수 바꾸기 (늘리기만 됨) |
| `\| head -1` | 첫 줄만 |

**왜 이렇게 치나**

- **새 토픽 resize 를 쓰는 이유** — 늘리기 전 · 뒤를 깨끗이 비교하려고 빈 토픽에서 합니다. orders 는 실습 4 에서 그대로 씁니다.
- **--alter --partitions 4** — 파티션 수를 바꿉니다. 늘리기만 됩니다(④ 에서 줄여 봄).
- **| head -1** — `--describe` 의 첫 줄(토픽 요약 · PartitionCount)만 봅니다.

나와야 할 화면 (예시)

```text
Created topic resize.
Topic: resize  TopicId: …  PartitionCount: 4  ReplicationFactor: 1  Configs: …
```

**확인** — PartitionCount: 4 가 보이면 됩니다. 이미 들어 있는 레코드는 원래 파티션에 그대로 있습니다.

### ④ 파티션을 늘리면 (2)

같은 키를 한 번 더 보내고 처음부터 읽습니다. 그리고 파티션을 2개로 줄여 봅니다.

```bash
printf "kang:2\nhan:2\nkim:2\n" | kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic resize --reader-config ~/key.properties
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic resize --from-beginning \
  --formatter-config ~/show.properties --max-messages 6
kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic resize --partitions 2      # 줄여 보기
```

**왜 이렇게 치나**

- **같은 키를 다시 보내는 이유** — 파티션 수가 3 → 4 로 바뀌면 '해시 ÷ 파티션 수' 의 나머지가 바뀌어 키의 자리가 옮겨집니다. 이미 있는 레코드는 옮기지 않아서 한 키가 두 파티션에 나뉩니다.
- **그래서 생기는 일** — 키마다 지키던 순서가 깨질 수 있습니다. 그래서 파티션 수는 처음에 넉넉히 정합니다.
- **줄여 보는 이유** — 안 된다는 것을 직접 봅니다. 줄이면 없어질 파티션의 레코드를 둘 곳이 없어 카프카는 줄이기를 받지 않습니다.

나와야 할 화면 (예시)

```text
Partition:0     Offset:0        kang    1
Partition:0     Offset:1        han     2              ← han: 1 → 0
Partition:1     Offset:0        han     1
Partition:1     Offset:1        kang    2             ← kang: 0 → 1
Partition:1     Offset:2        kim     2              ← kim: 2 → 1
Partition:2     Offset:0        kim     1
Error while executing topic command : The topic resize currently has 4 partition(s); 2 would not be an increase.
[…] ERROR …InvalidPartitionsException: … (TopicCommand)    ← 같은 거절의 로그 두 줄 · 정상
```

**확인** — 같은 키의 1 과 2 가 다른 파티션에 있으면 됩니다. 늘리면 키의 자리가 바뀌고, 줄이기는 아예 안 됩니다.

### ⑤ 많이 보내 보기 (먼저 끝났으면)

새 토픽 spread 에 키 없이 3만 건을 한꺼번에 보내고, 파티션마다 몇 건이 됐는지 봅니다.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic spread --partitions 3
kafka-producer-perf-test.sh --topic spread --num-records 30000 --record-size 100 --throughput -1 \
  --command-property bootstrap.servers=localhost:9092
kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic spread
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `kafka-producer-perf-test.sh` | 많이 보내 보는 성능 시험 도구 |
| `--num-records · --record-size` | 몇 건 · 한 건 몇 바이트 |
| `--throughput -1` | 속도 제한 없이 |
| `--command-property bootstrap.servers=…` | 브로커 주소를 프로듀서 설정으로 줌 (--bootstrap-server 도 됨) |

**왜 이렇게 치나**

- **perf-test 를 쓰는 이유** — 콘솔 프로듀서로 3만 줄을 칠 수는 없으니, 같은 크기의 레코드를 정한 수만큼 최대 속도로 보내고 속도 · 지연을 알려 주는 도구를 씁니다.
- **bootstrap.servers 를 이렇게 주는 이유** — 이 도구는 프로듀서 설정 이름을 그대로 받습니다(`--bootstrap-server` 도 됨).
- **비슷하게 나뉘는 이유** — 키가 없으면 16KB 를 보낼 때마다 다음 파티션으로 옮기므로, 많이 보내면 고르게 퍼집니다.

나와야 할 화면 (예시)

```text
30000 records sent, 19404.915912 records/sec (1.85 MB/sec), 33.13 ms avg latency, 592.00 ms max latency, …
spread:0:10289
spread:1:8857
spread:2:10854
```

**확인** — 초당 만 건 넘게 나가고 세 파티션이 비슷하게 나뉘면 됩니다. 키가 없으면 16KB 씩 보내고 다음 파티션으로 옮깁니다.

**막히면** — 숫자는 서버마다 다릅니다 · 비슷하게만 나뉘면 됩니다.

[← 실습 2](../02-topic/README.md) · [전체 한 장으로 보기 — HANDS_ON_1.md](../../HANDS_ON_1.md) · [실습 4 →](../04-group/README.md)
