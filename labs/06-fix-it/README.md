# 실습 6. 고장 찾기

고장을 띄우고, 왜 안 오는지 **원인을 각자 찾습니다.** 보는 순서는 아래 '안 올 때 보는 순서' 에 있습니다. 원인을 한 줄로 말할 수 있으면 성공이고, 고치기까지 해 보면 더 좋습니다. 고장 3 은 1 · 2 를 먼저 끝냈을 때 해 봅니다. 탭 셋을 그대로 씁니다.

명령은 모두 **내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다. 아직 서버에 안 들어갔으면 [접속 가이드](../../docs/CONNECT.md) 부터. 단계마다 **할 일 → 명령 → 나와야 할 화면(예시) → 확인** 순서이고, 원인을 직접 찾는 실습이라 명령 풀이 · 왜 이렇게 치나 는 싣지 않습니다. 화면의 오프셋 · ID · 시각은 사람마다 다릅니다.

> **뒤처졌으면** — 내 서버에서 아래 세 줄을 치면 앞 실습을 한 번에 해 두어 실습 6 부터 할 수 있습니다([solutions/catch-up.sh](../../solutions/catch-up.sh) · 이미 한 것은 건너뜀).
>
> ```bash
> curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/catch-up.sh
> bash catch-up.sh 6
> source ~/.bashrc
> ```

### 고장 1 보냈는데 안 와요 (원인은 각자)

events 토픽에 다섯 건을 보낸 뒤 새 그룹 report 로 읽습니다. 왜 안 오는지 찾고, 오게 고칩니다.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic events --partitions 3
seq 1 5 | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic events
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic events --group report \
  --formatter-config ~/show.properties                  # 10초 봐도 안 옴 → Ctrl+C
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group report        # 원인 찾기
```

나와야 할 화면 (예시)

```text
^CProcessed a total of 0 messages
GROUP   TOPIC   PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID  HOST  CLIENT-ID
report  events  0          5               5               0    -            -     -
report  events  1          0               0               0    -            -     -
report  events  2          0               0               0    -            -     -
```

**확인** — CURRENT-OFFSET 이 처음부터 LOG-END 와 같다는 것을 보면 원인을 찾은 것입니다. 고친 뒤 다섯 건이 오면 성공.

**막히면** — 새 그룹은 어디부터 읽기 시작하나? · 읽은 자리를 옮기는 명령은 실습 4 ⑥ 에 있습니다.

### 고장 2 둘 중 하나만 일해요 (원인은 각자)

alerts 토픽을 같은 그룹 ops 의 컨슈머 둘로 읽고 세 건을 보냅니다. 한쪽에만 오는 이유를 찾습니다.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic alerts                  # 탭 ③
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic alerts --group ops \
  --formatter-config ~/show.properties                                   # 탭 ① 과 탭 ② 에서
printf "kang:a1\nhan:a2\nkim:a3\n" | kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic alerts --reader-config ~/key.properties                        # 탭 ③
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group ops --members  # 원인
```

나와야 할 화면 (예시)

```text
탭1   Partition:0  kang a1  ·  han a2  ·  kim a3      탭2   (아무것도 안 옴)
GROUP  CONSUMER-ID              HOST        CLIENT-ID         #PARTITIONS
ops    console-consumer-26eb…   /127.0.0.1  console-consumer  1
ops    console-consumer-af20…   /127.0.0.1  console-consumer  0
```

**확인** — #PARTITIONS 가 1 과 0 이면 원인 근처입니다. 왜 하나뿐인지는 --describe --topic alerts 에 있습니다.

**막히면** — 토픽을 만들 때 무엇을 안 적었나? · 고친 뒤에는 탭 ① · ② 를 껐다 켜야 다시 나눕니다.

### 고장 3 보낸 것이 사라졌어요 (먼저 끝났으면 · 원인은 각자)

탭 ① 에서 orders 를 읽는 동안 탭 ③ 에서 환불 한 건을 보냅니다. 탭 ① 에 안 오는 이유를 찾습니다.

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --group shop \
  --formatter-config ~/show.properties                                   # 탭 ①
echo "kim:refund" | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic oders \
  --reader-config ~/key.properties                                       # 탭 ③
kafka-topics.sh --bootstrap-server localhost:9092 --list                                  # 원인 찾기
```

나와야 할 화면 (예시)

```text
WARN [Producer clientId=console-producer] … {oders=UNKNOWN_TOPIC_OR_PARTITION} …
__consumer_offsets
alerts
events
oders
orders
resize · spread              ← 실제로는 한 줄에 하나씩 · spread 는 실습 3 ⑤ 를 했을 때만
```

**확인** — --list 에 만든 적 없는 토픽이 보이면 원인을 찾은 것입니다. 그 토픽의 파티션 수도 봅니다.

**막히면** — WARN 줄을 다시 읽어 보기 · 탭 ① 의 토픽 이름과 탭 ③ 의 토픽 이름을 한 글자씩 비교.

## 안 올 때 보는 순서

보내는 쪽에서 받는 쪽으로 네 군데를 차례로 봅니다.

| 순서 | 묻는 것 | 명령 (앞에 `--bootstrap-server localhost:9092`) | 볼 곳 |
|---|---|---|---|
| 1 | 토픽이 있나? 파티션은 몇 개? | `kafka-topics.sh --list` · `--describe --topic <이름>` | 이름 오타 · `PartitionCount` |
| 2 | 레코드가 들어왔나? | `kafka-get-offsets.sh --topic <이름>` | 파티션마다 끝 오프셋이 늘었나 |
| 3 | 그룹이 어디까지 읽었나? | `kafka-consumer-groups.sh --describe --group <그룹>` | `CURRENT-OFFSET` · `LOG-END-OFFSET` · `LAG` |
| 4 | 컨슈머가 붙어 있나? | `kafka-consumer-groups.sh --describe --group <그룹> --members` | `#PARTITIONS` 가 0 이면 노는 컨슈머 |

자주 보는 말

| 화면 | 뜻 |
|---|---|
| `Connection to node -1 (localhost/127.0.0.1:9092) could not be established` | 브로커가 꺼져 있음 — 실습 1 ⑥ 으로 다시 켜기 |
| `UNKNOWN_TOPIC_OR_PARTITION` | 없는 토픽 이름 — 오타인지 보기 (보내는 쪽이면 토픽이 저절로 생길 수 있음) |
| `GroupIdNotFoundException … Group … not found` | 그 이름의 그룹이 아직 없음 — 컨슈머가 켜지는 중이거나 이름 오타 |
| `Assignments can only be reset if the group … is inactive` | 그룹의 컨슈머가 켜져 있음 — 모두 끈 뒤에 되돌리기 |
| `… would not be an increase` | 파티션은 줄일 수 없음 |
| `curl: (22) The requested URL returned error: 404` | 받을 주소가 바뀜 — 실습 1 ② 의 '막히면' |

원인과 고치는 법은 스터디 때 같이 봅니다. 먼저 위 순서대로 직접 찾아 보세요.

[← 실습 5](../05-together/README.md) · [전체 한 장으로 보기 — HANDS_ON_1.md](../../HANDS_ON_1.md)
