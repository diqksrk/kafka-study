# 실습 18. 장애 찾기

장애 스크립트(`~/fault-3.sh`)로 장애를 띄우고 **원인을 각자 찾습니다.** 보는 순서는 맨 뒤 '클러스터가 이상할 때 보는 순서' 에 있습니다. 시작 전에 `nodes` 로 여섯이 다 on 인지 보고, 아니면 `node-up` 으로 켭니다. 원인을 한 줄로 말할 수 있으면 성공이고, 고치기까지 해 보면 더 좋습니다. 장애 3 은 1 · 2 를 먼저 끝냈을 때 해 봅니다. 장애마다 바로 뒤에 **정답**이 있습니다 — 먼저 직접 찾아 본 뒤에 보세요.

명령은 모두 **내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다. 아직 서버에 안 들어갔으면 [접속 가이드](../../docs/CONNECT.md) 부터. 단계마다 **할 일 → 명령 → 나와야 할 화면(예시) → 확인** 순서이고, 원인을 직접 찾는 실습이라 명령 풀이는 싣지 않습니다. 장애마다 바로 아래에 정답이 있습니다 — 직접 찾아 본 뒤에 읽으세요. 화면의 오프셋 · ID · 시각은 사람마다 다릅니다.

> **노드 여섯이 아직 없거나 클러스터가 망가졌으면** — 내 서버에서 아래 세 줄로 여섯을 처음부터 포맷하고 켠 뒤 실습 18 을 시작합니다([solutions/ready-3.sh](../../solutions/ready-3.sh) · `--fresh` = 노드 여섯의 데이터를 지우고 다시 · 1 ~ 2분).
>
> ```bash
> curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/ready-3.sh
> bash ready-3.sh --fresh
> source ~/.bashrc
> ```

### 장애 1 주문이 안 들어가요 (원인은 각자)

장애 스크립트 1 을 돌린 뒤 bill 토픽에 주문 o3 을 보냅니다. 왜 안 들어가는지 찾고, 들어가게 고칩니다.

```bash
nodes                                       # 시작 전 — 여섯 다 on 인지 (아니면 node-up)
bash ~/fault-3.sh 1
echo o3 | kafka-console-producer.sh --bootstrap-server $BS --topic bill
```

나와야 할 화면 (예시)

```text
장애 1 준비 끝 — bill 토픽에 주문(o3)을 보내 보세요
WARN … on topic-partition bill-0, retrying (2 attempts left). Error: NOT_ENOUGH_REPLICAS
ERROR Error when sending message to topic bill with key: null, value: 2 bytes with error: …
… NotEnoughReplicasException: Messages are rejected since there are fewer in-sync replicas than required.
```

**확인** — o3 이 에러 없이 들어가고, 처음부터 읽을 때 o1 · o2 · o3 이 나오면 성공입니다.

**막히면** — 에러가 말하는 '필요한 수' 와 '지금 수' 를 각각 찾기 — 보는 순서 ① nodes ③ bill 의 Isr 와 Configs.

#### 정답 — 직접 찾아 본 뒤에 읽기

**원인** — bill 토픽의 min.insync.replicas 가 3 — 복제본 셋이 모두 ISR 에 있어야 acks=all 쓰기를 받습니다. b3 가 꺼져 ISR 이 1,2 둘뿐이라 리더가 NOT_ENOUGH_REPLICAS 로 거절합니다. min.insync 를 복제 계수와 같게 두면 브로커 하나만 내려가도 쓰기가 멈춥니다.

**단서** — 위 화면과 더 쳐 볼 명령에서 볼 곳

```text
c1:on  c2:on  c3:on  b1:on  b2:on  b3:off      ← nodes
Topic: bill  …  ReplicationFactor: 3  Configs: min.insync.replicas=3
        Topic: bill  Partition: 0  Leader: 1  Replicas: 3,1,2  Isr: 1,2  Elr: 3
```

**고치기**

```bash
node-up b3                                  # 당장 — 꺼진 브로커를 켜면 ISR 셋
kafka-configs.sh --bootstrap-server $BS --alter --entity-type topics --entity-name bill \
  --add-config min.insync.replicas=2          # 근본 — 복제 계수 3 이면 2
echo o3 | kafka-console-producer.sh --bootstrap-server $BS --topic bill
```

**함정** — **acks=1 로 보내면 들어가지만** — min.insync 는 acks=all 에만 적용되어 acks=1 쓰기는 받습니다. 그러면 리더 하나만 가진 채 확인되어 리더가 죽으면 잃을 수 있습니다 — 거절은 내구성 약속을 지키려는 것입니다.

**현업에서** — 복제 계수 3 이면 min.insync.replicas=2 로 둡니다 — 브로커 하나가 내려가도(점검 · 장애) 쓰기가 계속되고, 확인된 쓰기는 늘 두 곳 이상에 있습니다.

### 장애 2 읽기가 멈췄어요 (원인은 각자)

장애 스크립트 2 를 돌린 뒤 ledger 를 처음부터 읽습니다. 왜 안 오는지 찾아 다섯 건 모두 읽게 고칩니다.

```bash
bash ~/fault-3.sh 2
kafka-console-consumer.sh --bootstrap-server $BS --topic ledger --from-beginning      # 안 오면 Ctrl+C
```

나와야 할 화면 (예시)

```text
장애 2 준비 끝 — ledger 토픽을 처음부터 읽어 보세요
WARN … Connection to node -2 (localhost/127.0.0.1:9092) could not be established. …
                                         ← 한참 기다려도 아무것도 안 옴
^CProcessed a total of 0 messages
```

**확인** — l1 ~ l5 다섯 건이 모두 읽히면 성공입니다. 하나라도 빠지면 데이터를 잃은 것이라 실패입니다.

**막히면** — 보는 순서 ② --describe --unavailable-partitions · ③ 그 토픽의 Leader · Isr · Elr.

#### 정답 — 직접 찾아 본 뒤에 읽기

**원인** — ledger 의 복제본은 2 · 3 둘뿐인데, l4 · l5 를 가진 마지막 ISR 2 가 꺼져 있습니다. 켜진 3 은 l4 · l5 가 없는 뒤처진 복제본이라 리더가 될 수 없습니다. 리더가 없는(오프라인) 파티션은 읽기도 쓰기도 안 됩니다. 컨트롤러는 ELR 의 2 가 돌아오기를 기다립니다.

**단서** — 위 화면과 더 쳐 볼 명령에서 볼 곳

```text
        Topic: ledger  Partition: 0  Leader: none  Replicas: 2,3  Isr:   Elr: 2  LastKnownElr: 2
        Topic: u  Partition: 0  Leader: none  …      ← 실습 15 의 u 도 같은 이유
c1:on  c2:on  c3:on  b1:on  b2:off  b3:on      ← nodes
```

**고치기**

```bash
node-up b2                                  # l4 · l5 를 가진 복제본을 살린다
kafka-topics.sh --bootstrap-server $BS --describe --topic ledger      # Leader: 2  Isr: 2,3
kafka-console-consumer.sh --bootstrap-server $BS --topic ledger --from-beginning --max-messages 5
```

**함정** — **언클린 선출을 하면 바로 읽히지만** — 뒤처진 3 이 리더가 되어 l4 · l5 를 영영 잃습니다(실습 15). 2 를 살릴 수 있으면 기다리는 것이 맞고, 언클린은 2 의 디스크가 사라졌을 때 잃을 것을 알고 고르는 마지막 수단입니다.

**현업에서** — 복제 계수 3 · min.insync 2 로 두어 커밋된 데이터가 늘 둘 이상에 있게 하고, 오프라인 파티션이 하나라도 생기면 바로 알림이 가게 합니다(지표는 4회차).

### 장애 3 브로커 하나가 놀아요 (먼저 끝났으면 · 원인은 각자)

장애 스크립트 3 을 돌리고 hot 토픽을 봅니다. 브로커 하나가 일을 받지 않는 이유를 찾아 고칩니다.

```bash
bash ~/fault-3.sh 3
kafka-topics.sh --bootstrap-server $BS --describe --topic hot
```

나와야 할 화면 (예시)

```text
장애 3 준비 끝 — hot 토픽을 보내고 읽는 일이 브로커마다 고르게 가는지 보세요
        Topic: hot  Partition: 0  Leader: 2  Replicas: 2,3,1  Isr: 1,2,3  …
        Topic: hot  Partition: 1  Leader: 1  Replicas: 3,1,2  Isr: 1,2,3  …
        Topic: hot  Partition: 2  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3  …
        Topic: hot  Partition: 3  Leader: 1  Replicas: 1,3,2  Isr: 1,2,3  …
        Topic: hot  Partition: 4  Leader: 2  Replicas: 3,2,1  Isr: 1,2,3  …
        Topic: hot  Partition: 5  Leader: 2  Replicas: 2,1,3  Isr: 1,2,3  …
```

**확인** — hot 의 여섯 파티션 리더가 브로커 셋에 둘씩 고르게 가면 성공입니다.

**막히면** — Replicas 의 첫 번째와 지금의 Leader 를 파티션마다 견줘 보기 · 이미 고르면 자동 균형이 먼저 고친 것(정답 장의 '더 보기').

#### 정답 — 직접 찾아 본 뒤에 읽기

**원인** — b3 를 껐다 켜는 동안 b3 가 리더이던 파티션의 리더가 1 · 2 로 넘어갔고, b3 가 돌아와도 리더는 저절로 바로 되돌아오지 않습니다. 그래서 hot 의 리더가 1 · 2 에만 셋씩 있어 쓰기 · 읽기가 두 브로커에 몰리고, b3 는 팔로워 일만 합니다.

**단서** — 위 화면과 더 쳐 볼 명령에서 볼 곳

```text
        Topic: hot  Partition: 1  Leader: 1  Replicas: 3,1,2  Isr: 1,2,3      ← 첫 번째(3)가 리더가 아님
        Topic: hot  Partition: 4  Leader: 2  Replicas: 3,2,1  Isr: 1,2,3      ← 첫 번째(3)가 리더가 아님
      3 Leader: 1   ·   3 Leader: 2      ← … | grep -o 'Leader: [0-9]' | sort | uniq -c · 3 이 없음
```

**고치기**

```bash
kafka-leader-election.sh --bootstrap-server $BS --election-type PREFERRED --all-topic-partitions
kafka-topics.sh --bootstrap-server $BS --describe --topic hot   # Leader = Replicas 첫 번째면 성공
```

**함정** — **재배치로 옮기려 하면** — 복제본은 이미 브로커 셋에 고르게 놓여 있어 옮길 데이터가 없습니다 — 고칠 것은 복제본 자리가 아니라 리더입니다. 재배치는 디스크 · 네트워크를 쓰는 무거운 작업입니다.

**더 보기** — **기다려도 풀립니다** — auto.leader.rebalance.enable(기본 true) — 컨트롤러가 300초마다 리더가 선호 리더가 아닌 파티션을 찾아, 선호 리더가 ISR 에 있으면 되돌립니다. 손대기 전에 먼저 고쳐지기도 합니다.

**현업에서** — 자동 균형은 켜 둔 채, 롤링 재시작 뒤처럼 바로 고르게 해야 할 때는 선호 리더 선출을 손으로 돌립니다. 브로커별 리더 수는 4회차의 지표로 봅니다.

## 클러스터가 이상할 때 보는 순서

위에서부터 차례로 봅니다. 명령은 모두 내 서버 안에서 칩니다.

| 순서 | 묻는 것 | 명령 | 볼 곳 |
|---|---|---|---|
| 1 | 누가 꺼졌나? | `nodes` | `off` 인 노드 |
| 2 | 복제가 덜 됐거나 리더가 없는 파티션이 있나? | `kafka-topics.sh --bootstrap-server $BS --describe --under-replicated-partitions` · 같은 명령에 `--unavailable-partitions` | 평소엔 빈 출력 — 나오면 그 토픽을 3 에서 |
| 3 | 그 토픽은? | `kafka-topics.sh --bootstrap-server $BS --describe --topic <토픽>` | `Leader`(none 이면 리더 없음) · `Isr` · `Elr` · `Configs`(min.insync.replicas) |
| 4 | 컨트롤러는? | `kafka-metadata-quorum.sh --bootstrap-controller $CS describe --status` | `LeaderId` · `CurrentVoters` |
| 5 | 노드가 무엇을 찍었나? | `tail -50 ~/cluster/logs/<노드>/server.log` | 마지막 `ERROR` · `WARN` |

자주 보는 말

| 화면 | 뜻 |
|---|---|
| `NOT_ENOUGH_REPLICAS` · `NotEnoughReplicasException` | ISR 이 `min.insync.replicas` 보다 적어 리더가 acks=all 쓰기를 거절 (읽기는 됨) |
| `Leader: none` | 리더가 없는(오프라인) 파티션 — 읽기도 쓰기도 안 됨. ISR · ELR 의 복제본이 돌아오기를 기다림 |
| `Elr: 3` | ISR 에서 빠졌지만 커밋된 것을 다 가진 리더 후보(ELR) |
| `Connection to node -2 (localhost/127.0.0.1:9092) could not be established` | 그 주소의 노드(여기선 `b2`)가 꺼져 있음 — 도구는 다음 주소로 넘어감 |
| `Truncating … below high watermark` | 언클린 선출 뒤 돌아온 복제본이 커밋됐던 레코드까지 잘라냄 |
| `is still in progress.` | 재배치가 아직 — 잠시 뒤 다시 `--verify` |
| `PreferredLeaderNotAvailableException` | 선호 리더 브로커가 꺼져 있거나 아직 ISR 밖 — 켜고 따라잡은 뒤 다시 |

[← 실습 17](../17-reassign/README.md) · [전체 한 장으로 보기 — HANDS_ON_3.md](../../HANDS_ON_3.md)
