# 실습 14. 브로커가 꺼지면 — 리더 · ISR

복제본 셋인 토픽을 만들고, 브로커 하나를 정상 종료 · 강제 종료하며 리더와 ISR 이 어떻게 바뀌는지 봅니다. ④ 는 탭을 **둘** 씁니다 — 탭 ② 에서 1초마다 지켜보고 탭 ① 에서 칩니다. 명령 줄 끝의 `# 탭 ①` 을 보고 그 탭에서 칩니다.

명령은 모두 **내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다. 아직 서버에 안 들어갔으면 [접속 가이드](../../docs/CONNECT.md) 부터. 단계마다 **할 일 → 명령 → 나와야 할 화면(예시) → 확인** 순서이고, 명령 아래 **명령 풀이** 표(조각마다 뜻 · 이렇게 치는 이유)가 있습니다. 화면의 오프셋 · ID · 시각은 사람마다 다릅니다.

> **노드 여섯이 아직 없거나 클러스터가 망가졌으면** — 내 서버에서 아래 세 줄로 여섯을 처음부터 포맷하고 켠 뒤 실습 14 을 시작합니다([solutions/ready-3.sh](../../solutions/ready-3.sh) · `--fresh` = 노드 여섯의 데이터를 지우고 다시 · 1 ~ 2분).
>
> ```bash
> curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/ready-3.sh
> bash ready-3.sh --fresh
> source ~/.bashrc
> ```

### ① 파티션 셋 · 복제본 셋 토픽

r3 토픽(파티션 3 · 복제본 3)을 만들고 1000건을 보내고 세 건 읽은 뒤, 리더 · 복제본 · ISR 을 봅니다.

```bash
kafka-topics.sh --bootstrap-server $BS --create --topic r3 --partitions 3 --replication-factor 3
seq 1 1000 | kafka-console-producer.sh --bootstrap-server $BS --topic r3
kafka-console-consumer.sh --bootstrap-server $BS --topic r3 --from-beginning --max-messages 3
kafka-topics.sh --bootstrap-server $BS --describe --topic r3
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--partitions 3 --replication-factor 3` | 파티션 셋 · 파티션마다 복제본 셋(브로커 셋 모두에 하나씩). 복제 계수(replication factor)를 안 주면 브로커 설정 `default.replication.factor`(기본 1)를 씁니다. |
| `--bootstrap-server $BS` | `$BS` 는 헬퍼가 정해 둔 브로커 셋 주소(`localhost:9091,localhost:9092,localhost:9093`)입니다. 도구는 이 중 붙는 것 하나에서 클러스터 정보를 받으므로, 브로커 하나가 꺼져 있어도 다른 주소로 이어집니다 — 그때 꺼진 주소에 대한 WARN 줄이 먼저 나옵니다. |
| `seq 1 1000 \| kafka-console-producer.sh` | 1 ~ 1000 을 한 줄에 하나씩 보냅니다. 키가 없으면 배치 단위로 파티션을 고르므로(1회차 스티키 파티셔너) 한 파티션에 몰려 들어가도 이상한 게 아닙니다. |
| `--max-messages 3` | 세 건 읽고 끝. 여기서는 읽는 것 자체보다, 그룹 오프셋을 담는 내부 토픽 `__consumer_offsets` 를 브로커 셋이 다 켜진 지금 만들어 두려는 것입니다 — 처음 읽는 순간 복제본 셋으로 만들어집니다. |
| `--describe --topic r3` | 파티션마다 `Leader`(리더 브로커) · `Replicas`(복제본을 가진 브로커 · 첫 번째가 선호 리더) · `Isr`(리더를 따라와 있는 복제본) · `Elr` · `LastKnownElr`(실습 15) 를 보입니다. `Configs: min.insync.replicas=1` 은 클러스터 기본값이 붙어 나온 것. |

나와야 할 화면 (예시)

```text
Created topic r3.   ·   1   ·   2   ·   3   ·   Processed a total of 3 messages
Topic: r3  TopicId: yEQkQR3VQ5O2OnJLmPMCLw  PartitionCount: 3  ReplicationFactor: 3  Configs: min.insync.replicas=1
        Topic: r3  Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3  Elr:   LastKnownElr:
        Topic: r3  Partition: 1  Leader: 2  Replicas: 2,3,1  Isr: 2,3,1  Elr:   LastKnownElr:
        Topic: r3  Partition: 2  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2  Elr:   LastKnownElr:
```

**확인** — 리더가 브로커마다 하나씩이고, Replicas 의 첫 번째가 Leader 와 같고, Isr 이 셋이면 됩니다.

**막히면** — Replication factor: 3 larger than available brokers 면 브로커가 다 안 켜진 것 — nodes 로 b1 ~ b3 확인.

### ② b2 를 정상 종료하면

b2 를 정상 종료하고 리더 · ISR 이 어떻게 바뀌는지 봅니다. 그동안 보내기도 해 봅니다.

```bash
node-down b2
kafka-topics.sh --bootstrap-server $BS --describe --topic r3
kafka-topics.sh --bootstrap-server $BS --describe --under-replicated-partitions | wc -l
seq 1001 1010 | kafka-console-producer.sh --bootstrap-server $BS --topic r3
kafka-get-offsets.sh --bootstrap-server $BS --topic r3
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `node-down b2` | 헬퍼 — `kill -TERM` 으로 정상 종료하고 프로세스가 사라질 때까지 기다립니다(`kafka-server-stop.sh` 와 같은 신호). 정상 종료하는 브로커는 꺼지기 전에 컨트롤러에 알려, 자기가 리더인 파티션을 다른 ISR 로 먼저 넘깁니다. |
| `--under-replicated-partitions` | 복제가 덜 된 파티션(URP — ISR 이 Replicas 보다 적은 것)만 보입니다. `\| wc -l` 로 줄 수를 세면 꺼진 b2 가 가졌던 복제본 수 — 평소엔 0 이어야 합니다. |
| `seq 1001 1010 \| kafka-console-producer.sh` | b2 가 꺼진 채로 10건을 더 보냅니다. 리더는 이미 켜진 브로커에 있으므로 됩니다. 앞에 꺼진 9092 에 대한 WARN 두 줄이 먼저 나옵니다. |
| `kafka-get-offsets.sh` | 파티션마다 로그 끝 오프셋(LEO)을 `토픽:파티션:LEO` 로. 셋을 더하면 지금까지 들어간 건수입니다. |

나와야 할 화면 (예시)

```text
b2 꺼짐 (정상 종료 · 3초)
        Topic: r3  Partition: 1  Leader: 3  Replicas: 2,3,1  Isr: 3,1    ← 2 의 리더가 3 으로
53                                       ← b2 가 가진 복제본 모두 (r3 셋 + __consumer_offsets 50)
r3:0:0   ·   r3:1:10   ·   r3:2:1000                   ← 합 1010 — 보내기는 그대로 됨
```

**확인** — 2 가 리더이던 파티션의 리더가 바뀌고, Isr 에서 2 가 빠지고, 보내기가 되면 됩니다.

**막히면** — WARN Connection to node -2 는 꺼진 b2(9092)에 먼저 연결을 시도했다가 다음 주소로 넘어간 것 — 그대로 둬도 됨.

### ③ 다시 켜도 리더는 안 돌아온다

b2 를 다시 켜고 ISR 은 돌아오지만 리더는 그대로인 것을 본 뒤, 선호 리더로 되돌립니다.

```bash
node-up b2; sleep 10
kafka-topics.sh --bootstrap-server $BS --describe --topic r3
kafka-leader-election.sh --bootstrap-server $BS --election-type PREFERRED --all-topic-partitions
kafka-topics.sh --bootstrap-server $BS --describe --topic r3
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `node-up b2; sleep 10` | b2 를 켜고 10초 기다립니다. 켜진 b2 는 팔로워로 리더들에게서 빠진 것을 가져가고, 따라잡으면 ISR 에 다시 듭니다. |
| `kafka-leader-election.sh --election-type PREFERRED` | 파티션마다 선호 리더(Replicas 의 첫 번째)가 ISR 에 있으면 그 브로커로 리더를 옮깁니다. 데이터는 옮기지 않아 몇 초면 끝납니다. |
| `--all-topic-partitions` | 모든 토픽의 모든 파티션을 대상으로 — `__consumer_offsets` 파티션도 함께 나옵니다. 이미 선호 리더인 파티션은 건너뜁니다. |

나와야 할 화면 (예시)

```text
        Topic: r3  Partition: 1  Leader: 3  Replicas: 2,3,1  Isr: 1,2,3    ← ISR 은 돌아옴 · 리더는 3
Successfully completed leader election (PREFERRED) for partitions __consumer_offsets-15, …, r3-1, …
        Topic: r3  Partition: 1  Leader: 2  Replicas: 2,3,1  Isr: 1,2,3    ← 선호 리더(첫 번째)로
```

**확인** — 선출 뒤 세 파티션 모두 Leader 가 Replicas 의 첫 번째와 같으면 됩니다.

**막히면** — 선출이 아무것도 안 찍으면 이미 모두 선호 리더 — 자동 리더 리밸런싱(300초마다)이 먼저 되돌린 것 · Isr 에 2 가 아직 없으면 몇 초 더.

### ④ 강제 종료하면 몇 초 동안

탭 ② 에서 r3 를 1초마다 보며, 탭 ① 에서 b3 를 강제 종료합니다. Leader: 3 이 언제 바뀌나 봅니다.

```bash
watch -n 1 "kafka-topics.sh --bootstrap-server $BS --describe --topic r3 2>/dev/null"      # 탭 ②
node-kill b3                       # 탭 ① · 탭 ② 의 Leader: 3 을 지켜봄
node-up b3                         # 탭 ① · 바뀐 걸 본 뒤 · 탭 ② 는 Ctrl+C
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `watch -n 1 "…"` | 따옴표 속 명령을 1초마다 다시 돌려 화면을 새로 그립니다(Ctrl+C 로 끝). 명령마다 JVM 이 뜨는 데 몇 초 걸려 실제로는 2 ~ 3초마다 바뀝니다. |
| `2>/dev/null` | 에러 출력(WARN 줄)을 버립니다 — watch 화면이 꺼진 브로커 WARN 으로 어지러워지지 않게. |
| `node-kill b3` | b3 를 `kill -9` 로 죽입니다. 정상 종료와 달리 컨트롤러에 알리지 못하므로, 컨트롤러는 하트비트가 끊긴 지 9초(broker.session.timeout.ms)가 지나야 b3 를 펜싱하고 리더를 옮깁니다 — 그동안 b3 가 리더인 파티션은 쓰고 읽을 수 없습니다. |
| `node-up b3` | 다시 켭니다. 새로 등록하고 메타데이터를 따라잡으면 펜싱이 풀리고, 팔로워로 데이터를 따라잡으면 ISR 에 다시 듭니다. |

나와야 할 화면 (예시)

```text
b3 강제 종료 (kill -9)
        Topic: r3  Partition: 2  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2   ← 죽었는데도 몇 초 그대로
        Topic: r3  Partition: 2  Leader: 1  Replicas: 3,1,2  Isr: 1,2     ← 펜싱된 뒤 바뀜 (약 9초)
b3 켜짐 (포트 9093 · 3초)
```

**확인** — Leader: 3 이 몇 초 남았다가 다른 브로커로 바뀌면 됩니다. 정상 종료(②)는 끄기 전에 넘겨서 이 틈이 없었습니다.

**막히면** — watch: command not found 면 탭 ② 대신 describe 를 몇 번 직접 · 화면이 2 ~ 3초마다 바뀌는 것은 명령마다 JVM 이 뜨는 시간.

[← 실습 13](../13-cluster/README.md) · [전체 한 장으로 보기 — HANDS_ON_3.md](../../HANDS_ON_3.md) · [실습 15 →](../15-durability/README.md)
