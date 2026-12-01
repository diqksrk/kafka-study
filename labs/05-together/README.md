# 실습 5. 다 같이 한 그룹 — kafka-host 서버에 붙기

이번에는 모두가 `kafka-host` 서버의 브로커 하나에 같은 그룹으로 붙습니다. **② · ④ 는 각자 칩니다.** ① · ③ · ⑤ 는 `kafka-host` 서버에서만 치는 단계라 화면을 같이 봅니다. ④ 에서는 내 서버에서 `kafka-host` 의 브로커에게 그룹을 물어, 맞힌 대로 나뉘었나 봅니다.

명령은 모두 **내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다. 아직 서버에 안 들어갔으면 [접속 가이드](../../docs/CONNECT.md) 부터. 단계마다 **할 일 → 명령 → 나와야 할 화면(예시) → 확인** 순서이고, 명령 아래 **명령 풀이** 표(조각마다 뜻 · 이렇게 치는 이유)가 있습니다. 화면의 오프셋 · ID · 시각은 사람마다 다릅니다.

> **뒤처졌으면** — 내 서버에서 아래 세 줄을 치면 앞 실습을 한 번에 해 두어 실습 5 부터 할 수 있습니다([solutions/catch-up.sh](../../solutions/catch-up.sh) · 이미 한 것은 건너뜀).
>
> ```bash
> curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/catch-up.sh
> bash catch-up.sh 5
> source ~/.bashrc
> ```

### ① 다른 서버에서도 붙게 (kafka-host 서버에서만 — 화면을 같이 봄)

kafka-host 브로커가 알려 줄 주소를 kafka-host:9092 로 바꾸고 토픽 study(파티션 6)를 만듭니다.

```bash
sed -i 's|PLAINTEXT://localhost:9092|PLAINTEXT://kafka-host:9092|' ~/kafka/config/server.properties
kafka-server-stop.sh; while pgrep -f kafka.Kafka > /dev/null; do sleep 1; done      # 다 꺼질 때까지
kafka-server-start.sh -daemon ~/kafka/config/server.properties; sleep 10
kafka-broker-api-versions.sh --bootstrap-server kafka-host:9092 | head -1    # 새 주소로 답하나
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic study --partitions 6
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `sed -i 's\|PLAINTEXT://localhost:9092\|…\|'` | kafka-host 서버에서만 칩니다(내 서버에서 치면 내 브로커의 설정이 바뀜). `PLAINTEXT://localhost:9092` 가 든 줄은 advertised.listeners 하나뿐입니다 — listeners 는 `PLAINTEXT://:9092`. |
| `PLAINTEXT://kafka-host:9092` | 클라이언트에게 알려 줄 주소(advertised.listeners)입니다. 클라이언트는 `--bootstrap-server` 로 먼저 붙어 브로커 주소를 받고, 받은 주소로 다시 붙습니다. localhost:9092 를 받으면 다른 서버의 클라이언트는 자기 서버로 가 버립니다. |
| `kafka-server-stop.sh` | 브로커를 끕니다. 설정은 켤 때만 읽어서 껐다 켭니다. '꺼져라' 신호만 보내고 바로 끝나는데, 브로커는 정리하느라 몇 초 더 삽니다. |
| `while pgrep -f … ; do sleep 1; done` | 브로커(명령줄에 kafka.Kafka 가 든 프로세스)가 사라질 때까지 1초씩 기다립니다. 바로 켜면 옛 브로커가 9092 포트와 데이터 폴더를 쥐고 있어 실패합니다. `> /dev/null` 은 찍히는 번호(PID)를 버립니다. |
| `-daemon · sleep 10` | 실습 1 ⑥ 과 같습니다 — 뒤에서 켜고 프롬프트를 바로 돌려받은 뒤, 뜨는 데 몇 초 걸려서 10초 기다립니다. |
| `kafka-broker-api-versions.sh` | 브로커 판 정보를 봅니다. 첫 줄(`\| head -1`)이 브로커가 알려 주는 주소를 글자 그대로 보여 줍니다. `kafka-topics.sh --list` 로는 kafka-host 자기 자신에서 주소가 틀려도(localhost) 붙어서 확인이 안 됩니다. |
| `--partitions 6` | 여럿이 한 그룹으로 나눠 맡을 몫입니다. 셋이면 둘씩 맡습니다. |

나와야 할 화면 (예시)

```text
WARNING: kafka-broker-api-versions.sh is deprecated …          ← 안내 · 넘어가도 됨
kafka-host:9092 (id: 1 rack: null isFenced: false) -> (        ← 브로커가 kafka-host 로 답함
Created topic study.
```

**확인** — kafka-host:9092 (id: 1 … 로 시작하는 줄이 보이고 study 토픽이 생기면 됩니다.

**막히면** — 그 줄이 localhost:9092 로 시작하면 sed 가 안 먹은 것 · 아무것도 안 나오면 브로커가 아직 안 뜬 것 — 10초 뒤 다시.

### ② 다 같이 한 그룹으로

내 서버의 탭 ① 에서 kafka-host 서버의 study 토픽을 같은 그룹 study-room 으로 읽습니다.

```bash
kafka-console-consumer.sh --bootstrap-server kafka-host:9092 --topic study --group study-room \
  --formatter-config ~/show.properties --command-property client.id=$(hostname)       # 탭 ①
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--bootstrap-server kafka-host:9092` | 다 같이 붙는 kafka-host 서버의 브로커입니다. 내 서버의 브로커(localhost)가 아니라 이 브로커 하나에 모두가 붙어야 한 그룹이 됩니다. |
| `--group study-room` | 서버가 달라도 같은 브로커 · 같은 그룹 이름이면 한 그룹이라 파티션 6개를 나눠 맡습니다. 새 그룹이라 켜진 순간의 끝부터 읽어서, kafka-host 가 보낼 때까지 아무것도 안 나오는 게 정상입니다. |
| `client.id=$(hostname)` | `$( )` 안 명령의 결과(내 서버 이름 user1 …)가 이름표로 들어갑니다. 고쳐 칠 것 없이 사람마다 이름표가 달라집니다. |

나와야 할 화면 (예시)

```text
The consumer rebalance protocol (KIP-848) is production-ready! Set group.protocol=consumer to try it out. …
                              ← 에러 없이 기다리면 됨 (kafka-host 에서 보낼 때까지)
```

**확인** — 에러 없이 기다리면 됩니다. 내 서버의 브로커가 아니라 kafka-host 서버의 브로커에 붙은 것입니다.

**막히면** — could not be established 가 계속 나오면 Ctrl+C 후 getent hosts kafka-host 로 주소부터 확인.

### ③ kafka-host 가 보내면 (kafka-host 서버에서만 — 화면을 같이 봄)

kafka-host 서버에서 키 k1 ~ k60 으로 60건을 보냅니다. 각자 탭 ① 에 몇 번 파티션 것이 오나 봅니다.

```bash
for i in $(seq 1 60); do echo "k$i:msg-$i"; done | \
  kafka-console-producer.sh --bootstrap-server localhost:9092 --topic study --reader-config ~/key.properties
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `for i in $(seq 1 60)` | `k1:msg-1` 꼴의 60줄을 만들어 프로듀서에 넘깁니다(key.properties 가 ':' 로 키와 값을 나눔). 키가 k1 ~ k60 으로 달라 여섯 파티션에 퍼집니다 — 키가 없으면 한 파티션에 몰려 한 사람만 받습니다(실습 3 ①). |
| `--bootstrap-server localhost:9092` | 여기는 kafka-host 서버 자기 자신이라 localhost:9092 가 바로 그 브로커입니다. |

나와야 할 화면 (예시)

```text
탭1   Partition:4        Offset:0        k3      msg-3
탭1   Partition:4        Offset:1        k4      msg-4
…
탭1   Partition:5        Offset:0        k1      msg-1
탭1   Partition:5        Offset:1        k16     msg-16
…            ← 예: user2 라면 파티션 4 · 5 것만 (사람마다 다름)
```

**확인** — 내 탭 ① 에 몇몇 파티션의 레코드만 오면 됩니다. Partition 숫자를 봐 두세요 — 다음 단계에서 맞춰 봅니다.

**막히면** — 아무것도 안 오면 ② 가 아직 붙는 중이었거나, 사람이 파티션(6)보다 많은 것 — 다음 단계 화면에서 확인.

### ④ 내 서버에서 그룹 보기

내 탭 ② 에서 kafka-host 의 브로커에게 그룹 study-room 을 묻고, 맞힌 대로 나뉘었나 봅니다.

```bash
kafka-consumer-groups.sh --bootstrap-server kafka-host:9092 --describe --group study-room      # 탭 ②
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--bootstrap-server kafka-host:9092` | kafka-host 의 브로커에게 묻습니다. 그룹이 누구에게 무엇을 맡겼는지는 브로커가 알아서, 어느 서버에서든 같은 브로커에 물으면 같은 답이 나옵니다. |
| `--describe --group study-room` | 그룹 study-room 의 파티션마다 누가 맡았고 어디까지 읽었나를 봅니다. LAG 0 은 ③ 에서 받은 것을 다 읽었다는 뜻입니다. |
| `# 탭 ②` | 탭 ① 은 컨슈머가 차지하고 있어서 탭 ② 에서 칩니다. 탭 ② 가 없으면 새 탭에서 ssh 로 들어갑니다. |

나와야 할 화면 (예시)

```text
GROUP       TOPIC  PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID    HOST           CLIENT-ID
study-room  study  0          10              10              0    host-9421…     /172.31.1.0    host
study-room  study  1          9               9               0    host-9421…     /172.31.1.0    host
study-room  study  2          13              13              0    user1-e2c6…    /172.31.7.19   user1
study-room  study  3          6               6               0    user1-e2c6…    /172.31.7.19   user1
study-room  study  4          14              14              0    user2-7d32…    /172.31.14.62  user2
study-room  study  5          8               8               0    user2-7d32…    /172.31.14.62  user2
← user2 라면 마지막 두 줄(4 · 5)이 내 것 — ③ 에서 탭 ① 에 온 Partition 숫자와 같음
```

**확인** — 내 아이디(CLIENT-ID) 줄의 PARTITION 이 탭 ① 에 온 파티션과 같으면 됩니다. Range 로 맞힌 것과도 같은지 봅니다.

**막히면** — 줄이 사람 수만큼 안 보이거나 LAG 가 0 이 아니면 5초 뒤 다시 · 탭 ② 가 끊겼으면 ssh 로 다시 들어가서.

### ⑤ 한 사람이 나가면 (kafka-host 서버에서만 — 화면을 같이 봄)

한 사람만 탭 ① 을 Ctrl+C 로 끕니다. 10초 뒤 kafka-host 서버에서 그룹을 다시 보고 한 번 더 보냅니다.

```bash
# 한 사람만 탭 ① 에서 Ctrl+C — 10초 뒤 kafka-host 서버에서
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group study-room
for i in $(seq 61 90); do echo "k$i:msg-$i"; done | \
  kafka-console-producer.sh --bootstrap-server localhost:9092 --topic study --reader-config ~/key.properties
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `한 사람만 Ctrl+C` | 남은 사람에게 파티션이 다시 나뉘는 것(리밸런스)을 봅니다. 누가 받을지는 이름 순입니다 — 콘솔 컨슈머의 기본 나누기(Range)는 컨슈머를 이름 순으로 줄 세워 파티션을 앞에서부터 차례로 나눕니다. |
| `for i in $(seq 61 90)` | 한 번 더 보내, 다시 나눈 대로 레코드가 가는지 봅니다. 나간 사람의 파티션 것이 남은 사람의 탭 ① 에 옵니다. |

나와야 할 화면 (예시)

```text
GROUP       TOPIC  PARTITION  …  CONSUMER-ID    HOST           CLIENT-ID
study-room  study  2          …  host-9421…     /172.31.1.0    host       ← user1 이 맡던 2 를 넘겨받음
study-room  study  3          …  user2-7d32…    /172.31.14.62  user2      ← user1 이 맡던 3 을 넘겨받음
…           (0 · 1 은 host, 4 · 5 는 user2 — 그대로)
```

**확인** — 나간 사람의 파티션을 남은 사람이 넘겨받으면 됩니다(누가 받을지는 이름 순). 다 보면 모두 탭 ① 을 Ctrl+C.

[← 실습 4](../04-group/README.md) · [전체 한 장으로 보기 — HANDS_ON_1.md](../../HANDS_ON_1.md) · [실습 6 →](../06-fix-it/README.md)
