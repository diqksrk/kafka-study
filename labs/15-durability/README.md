# 실습 15. 쓰기가 거절될 때 · 데이터를 잃을 때

`min.insync.replicas=2` 인 토픽에서 브로커 둘을 꺼 쓰기가 거절되는 것을 보고, 복제본이 모두 꺼진 파티션에 리더가 없어지는 것, 언클린 리더 선출로 커밋된 데이터를 잃는 것을 직접 만듭니다. 브로커 `b1` 은 실습 내내 켜 둡니다.

명령은 모두 **내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다. 아직 서버에 안 들어갔으면 [접속 가이드](../../docs/CONNECT.md) 부터. 단계마다 **할 일 → 명령 → 나와야 할 화면(예시) → 확인** 순서이고, 명령 아래 **명령 풀이** 표(조각마다 뜻 · 이렇게 치는 이유)가 있습니다. 화면의 오프셋 · ID · 시각은 사람마다 다릅니다.

> **노드 여섯이 아직 없거나 클러스터가 망가졌으면** — 내 서버에서 아래 세 줄로 여섯을 처음부터 포맷하고 켠 뒤 실습 15 을 시작합니다([solutions/ready-3.sh](../../solutions/ready-3.sh) · `--fresh` = 노드 여섯의 데이터를 지우고 다시 · 1 ~ 2분).
>
> ```bash
> curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/ready-3.sh
> bash ready-3.sh --fresh
> source ~/.bashrc
> ```

### ① 두 대에 써야 성공하는 토픽

safe 토픽을 복제본 1,2,3 · min.insync.replicas=2 로 만들고 세 건을 씁니다(리더 = 늘 켜 둘 b1).

```bash
kafka-topics.sh --bootstrap-server $BS --create --topic safe --replica-assignment 1:2:3 \
  --config min.insync.replicas=2              # 파티션 하나 · 복제본 1,2,3 (첫 번째 1 이 리더)
printf 's1\ns2\ns3\n' | kafka-console-producer.sh --bootstrap-server $BS --topic safe
kafka-topics.sh --bootstrap-server $BS --describe --topic safe
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--replica-assignment 1:2:3` | 복제본을 놓을 브로커를 손으로 정합니다. `:` 는 한 파티션의 복제본 사이, `,` 는 파티션 사이 — `1:2:3` 은 '파티션 하나 · 복제본 1,2,3'. 첫 번째(1)가 선호 리더라 늘 켜 둘 b1 이 리더가 됩니다. 이 옵션을 쓰면 `--partitions` · `--replication-factor` 는 주지 않습니다. |
| `--config min.insync.replicas=2` | 이 토픽만의 설정 — acks=all 쓰기를 받으려면 ISR 이 최소 둘이어야 합니다. ISR 이 하나로 줄면 리더는 쓰기를 거절합니다(읽기는 됨). 클러스터 기본값은 1 입니다. |
| `--bootstrap-server $BS` | `$BS` 는 도우미가 정해 둔 브로커 셋 주소(`localhost:9091,localhost:9092,localhost:9093`)입니다. 도구는 이 중 붙는 것 하나에서 클러스터 정보를 받으므로, 브로커 하나가 꺼져 있어도 다른 주소로 이어집니다 — 그때 꺼진 주소에 대한 WARN 줄이 먼저 나옵니다. |
| `printf 's1\ns2\ns3\n' \|` | 세 줄을 만들어 콘솔 프로듀서에 넘깁니다 — 한 줄이 레코드 하나. 콘솔 프로듀서는 기본 acks=all 로 보냅니다. |

나와야 할 화면 (예시)

```text
Created topic safe.
Topic: safe  TopicId: …  PartitionCount: 1  ReplicationFactor: 3  Configs: min.insync.replicas=2
        Topic: safe  Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3  Elr:   LastKnownElr:
```

**확인** — Configs 에 min.insync.replicas=2 · Leader: 1 · Isr: 1,2,3 이면 됩니다. 이 토픽은 ISR 이 둘 이상일 때만 쓰기를 받습니다.

### ② 둘을 끄면 쓰기가 거절된다

b2 · b3 를 끄고 ISR 을 본 뒤 써 봅니다. 읽기는 되는지도 봅니다. 마지막에 b3 하나를 켜면 다시 써집니다.

```bash
node-down b2 b3
kafka-topics.sh --bootstrap-server $BS --describe --topic safe
echo s4 | kafka-console-producer.sh --bootstrap-server $BS --topic safe
kafka-console-consumer.sh --bootstrap-server $BS --topic safe --from-beginning --max-messages 3
node-up b3; echo s5 | kafka-console-producer.sh --bootstrap-server $BS --topic safe     # 하나 켜면 다시 됨
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `node-down b2 b3` | b2 · b3 를 차례로 정상 종료합니다. 리더 b1 만 남아 ISR 이 1 하나가 됩니다. |
| `Isr: 1  Elr: 3` | ISR 이 min.insync(2)보다 작아지는 순간 빠진 복제본 3 은 ELR(리더 후보)에 남습니다 — 그때까지 커밋된 것을 다 가졌기 때문. 먼저 빠진 2 는 ISR 이 둘일 때 빠져 ELR 이 아닙니다. |
| `echo s4 \| kafka-console-producer.sh` | 한 건 써 봅니다. 리더가 NOT_ENOUGH_REPLICAS 로 거절하고, 콘솔 프로듀서는 세 번 다시 해 본 뒤(약 1초) ERROR 와 NotEnoughReplicasException 을 찍고 끝납니다 — s4 는 들어가지 않습니다. |
| `--max-messages 3` | 세 건 읽고 끝 — s1 ~ s3 은 그대로 읽힙니다. 쓰기만 막히고 읽기는 됩니다. |
| `node-up b3; echo s5 \| …` | b3 를 켜면 따라잡아 ISR 이 1,3 둘이 되고, s5 는 에러 없이 들어갑니다. 꺼진 b2 는 이 실습이 끝날 때까지 꺼 둬도 됩니다. |

나와야 할 화면 (예시)

```text
        Topic: safe  Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1  Elr: 3  LastKnownElr:
WARN … on topic-partition safe-0, retrying (2 attempts left). Error: NOT_ENOUGH_REPLICAS
ERROR Error when sending message to topic safe … NotEnoughReplicasException: Messages are rejected …
s1   ·   s2   ·   s3   ·   Processed a total of 3 messages           ← 읽기는 됨
```

**확인** — ISR 이 1 하나일 때 s4 가 NOT_ENOUGH_REPLICAS 로 거절되고, b3 를 켠 뒤의 s5 는 에러 없이 들어가면 됩니다.

**막히면** — WARN Connection to node -2 · -3 줄은 꺼진 9092 · 9093 에 대한 것 — 그 아래 NOT_ENOUGH_REPLICAS 줄을 찾기.

### ③ ISR 이 다 꺼지면 — 리더 없음

u 토픽(복제본 2,3)에 쓰다가 b3 → b2 차례로 끄고, 뒤처진 b3 만 다시 켭니다. 리더가 생기는지 봅니다.

```bash
node-up b2
kafka-topics.sh --bootstrap-server $BS --create --topic u --replica-assignment 2:3   # 리더 2 · 복제본 2,3
printf 'u1\nu2\nu3\n' | kafka-console-producer.sh --bootstrap-server $BS --topic u
node-down b3; printf 'u4\nu5\nu6\n' | kafka-console-producer.sh --bootstrap-server $BS --topic u
node-down b2; node-up b3          # ISR 이던 2 가 꺼지고, u4 ~ u6 이 없는 3 만 켜짐
kafka-topics.sh --bootstrap-server $BS --describe --topic u
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `node-up b2` | 앞 단계에서 꺼 둔 b2 를 켭니다 — 이제 여섯 다 켜짐. |
| `--replica-assignment 2:3` | 파티션 하나 · 복제본 2,3(리더 2). b1 을 빼 둔 것은 b1 을 늘 켜 두어 다른 토픽 · 그룹 오프셋이 멈추지 않게 하려는 것입니다. |
| `node-down b3; printf 'u4…'` | 팔로워 3 을 끈 뒤 u4 ~ u6 을 씁니다. ISR 이 2 하나지만 min.insync 가 1 이라 쓰기가 되고, 2 혼자 가진 채 커밋됩니다. |
| `node-down b2; node-up b3` | u4 ~ u6 을 가진 유일한 복제본 2 를 끄고, 그것이 없는 3 만 켭니다 — 책 7장의 '뒤처진 복제본만 남은' 상황. |
| `Leader: none  Elr: 2` | 리더가 없습니다(오프라인). 마지막 ISR 이던 2 가 ELR 로 남아 '2 가 돌아오면 2 를 리더로' 를 기다립니다. 3 은 ISR 도 ELR 도 아니라, 언클린 선출이 꺼져 있는 한(기본) 리더가 될 수 없습니다. |

나와야 할 화면 (예시)

```text
b3 꺼짐 (정상 종료 · 1초)   ·   b2 꺼짐 (정상 종료 · 3초)   ·   b3 켜짐 (포트 9093 · 3초)
Topic: u  TopicId: mdJeVjlvQNW44GnZe8kDAg  PartitionCount: 1  ReplicationFactor: 2  Configs: min.insync.replicas=1
        Topic: u  Partition: 0  Leader: none  Replicas: 2,3  Isr:   Elr: 2  LastKnownElr: 2
```

**확인** — Leader: none · Elr: 2 면 됩니다. 켜진 3 은 u4 ~ u6 이 없어 리더 후보가 아니라, 리더 없이 멈춰 있습니다.

**막히면** — Leader: 3 이 나오면 b3 를 끄기 전에 이미 u4 ~ u6 까지 따라왔던 것 — 순서대로 다시(b2 · b3 켜고 u 대신 새 이름).

### ④ 언클린 선출 — 그 사이 것을 잃는다

뒤처진 b3 를 손으로 리더로 세우고(언클린) 한 건 더 쓴 뒤, b2 를 켜서 무엇이 남는지 봅니다.

```bash
kafka-leader-election.sh --bootstrap-server $BS --election-type UNCLEAN --topic u --partition 0
echo n7 | kafka-console-producer.sh --bootstrap-server $BS --topic u
node-up b2; sleep 5; grep 'below high watermark' ~/cluster/logs/b2/server.log
kafka-console-consumer.sh --bootstrap-server $BS --topic u --from-beginning --max-messages 4
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--election-type UNCLEAN --topic u --partition 0` | 그 파티션 하나에서만 언클린 리더 선출을 손으로 합니다 — ISR · ELR 밖의 살아 있는 복제본(3)을 리더로 세웁니다. 설정(`unclean.leader.election.enable`)을 켜 두지 않고 그때만 하는 방법입니다. |
| `echo n7 \| …` | 새 리더 3 에 한 건 씁니다. 3 의 로그는 u1 · u2 · u3 · n7. |
| `grep 'below high watermark'` | 다시 켜진 b2 의 로그에서 잘라낸 줄을 찾습니다. 2 는 새 리더 3 에게 리더 에포크로 '어디까지 같은가' 를 묻고, 그 뒤(u4 ~ u6)를 지웁니다 — HW 6 아래, 곧 커밋됐던 것까지 지운다는 경고입니다. |
| `--max-messages 4` | 네 건 읽고 끝 — u1 u2 u3 n7. |

나와야 할 화면 (예시)

```text
Successfully completed leader election (UNCLEAN) for partitions u-0
b2 켜짐 (포트 9092 · 3초)
[…] WARN [UnifiedLog partition=u-0, dir=/home/ec2-user/cluster/b2] Truncating u-0 to offset 3 below high watermark 6
u1   ·   u2   ·   u3   ·   n7   ·   Processed a total of 4 messages        ← u4 ~ u6 이 없음
```

**확인** — 읽은 네 건에 u4 ~ u6 이 없으면 됩니다. 커밋까지 됐던(HW 6 아래) 세 건이 언클린 선출로 영영 사라졌습니다.

**막히면** — grep 에 아무것도 없으면 b2 가 아직 따라붙는 중 — 몇 초 뒤 다시 · 읽기가 4건에서 안 끝나면 Ctrl+C.

[← 실습 14](../14-leader/README.md) · [전체 한 장으로 보기 — HANDS_ON_3.md](../../HANDS_ON_3.md) · [실습 16 →](../16-storage/README.md)
