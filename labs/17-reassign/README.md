# 실습 17. 새 브로커로 파티션 옮기기 — 재배치

`b3` 를 끈 채 만든 토픽은 `b3` 를 켜도 그대로입니다. 재배치 도구로 계획을 만들고, 스로틀을 걸어 옮기고, 선호 리더 선출로 리더를 고르게 합니다. ③ 은 탭을 **둘** 씁니다.

명령은 모두 **내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다. 아직 서버에 안 들어갔으면 [접속 가이드](../../docs/CONNECT.md) 부터. 단계마다 **할 일 → 명령 → 나와야 할 화면(예시) → 확인** 순서이고, 명령 아래 **명령 풀이** 표(조각마다 뜻 · 이렇게 치는 이유)가 있습니다. 화면의 오프셋 · ID · 시각은 사람마다 다릅니다.

> **노드 여섯이 아직 없거나 클러스터가 망가졌으면** — 내 서버에서 아래 세 줄로 여섯을 처음부터 포맷하고 켠 뒤 실습 17 을 시작합니다([solutions/ready-3.sh](../../solutions/ready-3.sh) · `--fresh` = 노드 여섯의 데이터를 지우고 다시 · 1 ~ 2분).
>
> ```bash
> curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/ready-3.sh
> bash ready-3.sh --fresh
> source ~/.bashrc
> ```

### ① 새 브로커는 빈손

b3 를 끈 채 orders(파티션 4 · 복제본 2)를 만들어 40만 건을 넣고 b3 를 켭니다 — 새 브로커 흉내.

```bash
node-down b3                                # 아직 없는 '새 브로커' 흉내
kafka-topics.sh --bootstrap-server $BS --create --topic orders --partitions 4 --replication-factor 2
kafka-producer-perf-test.sh --topic orders --num-records 400000 --record-size 100 --throughput -1 \
  --command-property bootstrap.servers=$BS
node-up b3                                  # 새 브로커가 들어옴
kafka-topics.sh --bootstrap-server $BS --describe --topic orders
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `node-down b3` | b3 를 꺼서 '아직 클러스터에 없는 새 브로커' 를 흉내 냅니다. 꺼진 브로커에는 새 토픽의 복제본을 놓지 않습니다. |
| `--partitions 4 --replication-factor 2` | 파티션 넷 · 복제본 둘 — 켜진 b1 · b2 에만 놓입니다. 셋째 브로커가 들어와도 옮길 거리가 있게 복제 계수를 2 로. |
| `kafka-producer-perf-test.sh … --num-records 400000` | 100바이트 40만 건(약 40MB)을 넣습니다. 옮길 데이터가 있어야 다음 단계의 스로틀이 눈에 보입니다. |
| `node-up b3` | 새 브로커가 들어온 셈 — 켜지지만 가진 파티션은 없습니다. |
| `--describe --topic orders` | `Replicas` 에 3 이 하나도 없는지 봅니다. 카프카는 브로커를 더해도 이미 있는 파티션을 저절로 옮기지 않습니다 — 사람이 재배치를 해야 합니다. |

나와야 할 화면 (예시)

```text
WARN … Connection to node -3 (localhost/127.0.0.1:9093) could not be established. …
400000 records sent, 233372.228705 records/sec (22.26 MB/sec), 376.53 ms avg latency, …
        Topic: orders  Partition: 0  Leader: 1  Replicas: 1,2  Isr: 1,2  …
        Topic: orders  Partition: 1  Leader: 2  Replicas: 2,1  Isr: 2,1  …
        (파티션 2 · 3 도 1 · 2 뿐 — Replicas 에 3 이 하나도 없음)
```

**확인** — Replicas 에 3 이 없으면 됩니다. 브로커를 더해도 이미 있는 파티션은 저절로 옮겨 가지 않습니다.

### ② 재배치 계획 만들기

orders 를 브로커 1,2,3 에 고르게 놓는 계획을 도구에게 받고, 제안 줄만 plan.json 으로 둡니다.

```bash
echo '{"topics":[{"topic":"orders"}],"version":1}' > topics.json      # 옮길 토픽
kafka-reassign-partitions.sh --bootstrap-server $BS --topics-to-move-json-file topics.json \
  --broker-list 1,2,3 --generate | tee gen.txt
tail -1 gen.txt > plan.json                 # 마지막 줄 = 제안 · 그것만 계획 파일로
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `echo '{…}' > topics.json` | 옮길 토픽 목록을 JSON 파일로 — 오늘은 orders 하나. |
| `--topics-to-move-json-file topics.json` | 그 목록의 토픽을 대상으로 계획을 세웁니다. |
| `--broker-list 1,2,3` | 복제본을 놓을 브로커들. 도구는 이 브로커들에 파티션 · 리더가 고르게 가도록 제안합니다 — 지금 자리는 따지지 않아, 안 옮겨도 될 복제본까지 바꾸는 제안이 나올 수 있습니다. |
| `--generate \| tee gen.txt` | 계획만 만들고 아무것도 옮기지 않습니다. `tee` 는 화면에 보이면서 파일에도 씁니다. 출력은 지금 배치(되돌릴 때 씀) · 제안 두 덩어리. |
| `tail -1 gen.txt > plan.json` | 마지막 줄 = 제안 JSON 만 계획 파일로 둡니다. 현업에서는 이 파일을 열어 손으로 고치거나 직접 쓰기도 합니다. |

나와야 할 화면 (예시)

```text
Current partition replica assignment
{"version":1,"partitions":[{"topic":"orders","partition":0,"replicas":[1,2],"log_dirs":["/home/ec2-user/…
Proposed partition reassignment configuration
{"version":1,"partitions":[{"topic":"orders","partition":0,"replicas":[3,1],"log_dirs":["any","any"]},…
```

**확인** — 제안(Proposed)에 3 이 들어간 replicas 가 있으면 됩니다. 아직 아무것도 옮기지 않았습니다 — 계획만.

### ③ 옮기기 — 스로틀을 걸고

옮기는 복제를 1MB/s 로 묶어 실행하고, 옮기는 동안을 탭 ② 에서 본 뒤 끝날 때까지 verify 합니다.

```bash
kafka-reassign-partitions.sh --bootstrap-server $BS --reassignment-json-file plan.json \
  --execute --throttle 1000000                # 탭 ① · 옮기는 복제는 1MB/s 까지
kafka-topics.sh --bootstrap-server $BS --describe --topic orders      # 탭 ② · 옮기는 동안
kafka-reassign-partitions.sh --bootstrap-server $BS --reassignment-json-file plan.json --verify
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--reassignment-json-file plan.json` | 이 계획 파일대로 합니다. `--execute` 는 시작, `--verify` 는 확인 — 같은 파일을 줍니다. |
| `--execute --throttle 1000000` | 재배치를 시작하되, 옮기는 복제(새 복제본이 데이터를 가져가는 것)를 브로커당 1MB/s 로 묶습니다. 평소 복제 · 클라이언트 트래픽이 재배치에 밀리지 않게 하려는 것입니다. 시작할 때 찍히는 '지금 배치' JSON 이 되돌리기용입니다. |
| `Adding Replicas · Removing Replicas` | 옮기는 동안 `Replicas` 는 옛 것 + 새 것(여기선 셋)이고, 새 복제본이 따라잡아 ISR 에 들면 옛 복제본을 지웁니다 — 데이터를 먼저 복사하고 나중에 지우는 순서라 옮기는 동안에도 읽고 쓸 수 있습니다. |
| `--verify` | 파티션마다 끝났는지(completed) · 아직인지(still in progress) 보여 줍니다. 모두 끝난 뒤의 verify 가 스로틀 설정을 지웁니다 — verify 를 안 하면 1MB/s 제한이 남아 나중의 복제까지 느려집니다. |

나와야 할 화면 (예시)

```text
The inter-broker throttle limit was set to 1000000 B/s
        Topic: orders  Partition: 0  Leader: 1  Replicas: 3,1,2  Isr: 1,2  Adding Replicas: 3  Removing Replicas: 2
Reassignment of partition orders-0 is still in progress.
Reassignment of partition orders-0 is completed.   ·   …   (넷 다)
Clearing broker-level throttles on brokers 1,2,3
```

**확인** — Replicas 가 잠깐 셋이 되고, verify 가 넷 다 completed · 스로틀 지우기를 찍으면 됩니다.

**막히면** — still in progress 면 10초 뒤 다시 verify · verify 를 안 하면 스로틀이 그대로 남아 복제가 계속 느립니다.

### ④ 리더도 고르게

옮긴 뒤의 리더를 보고, 선호 리더 선출로 리더를 브로커 셋에 고르게 나눕니다.

```bash
kafka-topics.sh --bootstrap-server $BS --describe --topic orders
kafka-leader-election.sh --bootstrap-server $BS --election-type PREFERRED --all-topic-partitions
kafka-topics.sh --bootstrap-server $BS --describe --topic orders
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--describe --topic orders` | 옮긴 뒤의 리더를 봅니다. 재배치는 복제본 자리를 바꿀 뿐이라, 리더가 Replicas 의 첫 번째(선호 리더)가 아닌 파티션이 남을 수 있습니다. |
| `--election-type PREFERRED --all-topic-partitions` | 실습 14 와 같은 선호 리더 선출 — 리더를 Replicas 의 첫 번째로 옮겨 브로커 셋에 고르게 나눕니다. 이미 선호 리더면 건너뜁니다. |

나와야 할 화면 (예시)

```text
        Topic: orders  Partition: 0  Leader: 1  Replicas: 3,1  Isr: 1,3  …      ← 첫 번째(3)가 아님
        Topic: orders  Partition: 1  Leader: 2  Replicas: 1,2  Isr: 2,1  …      ← 첫 번째(1)가 아님
Successfully completed leader election (PREFERRED) for partitions orders-0, orders-1
        Topic: orders  Partition: 0  Leader: 3  Replicas: 3,1  Isr: 1,3  …
        Topic: orders  Partition: 1  Leader: 1  Replicas: 1,2  Isr: 2,1  …
```

**확인** — 네 파티션의 Leader 가 각자 Replicas 의 첫 번째와 같고, 3 도 리더를 하나 이상 맡으면 됩니다.

**막히면** — 계획은 칠 때마다 달라 파티션 번호는 화면과 다를 수 있음 · 선출이 아무것도 안 찍으면 이미 모두 선호 리더.

### ⑤ 복제 계수 1 → 3 (먼저 끝났으면)

브로커 1 에만 있는 토픽 one 을 만들고, JSON 에 브로커를 더 적어 복제본 셋으로 늘립니다.

```bash
kafka-topics.sh --bootstrap-server $BS --create --topic one --replica-assignment 1,1,1   # 셋 다 1 에만
cat > rf3.json << 'EOF'
{"version":1,"partitions":[{"topic":"one","partition":0,"replicas":[1,2,3]},
 {"topic":"one","partition":1,"replicas":[2,3,1]},{"topic":"one","partition":2,"replicas":[3,1,2]}]}
EOF
kafka-reassign-partitions.sh --bootstrap-server $BS --reassignment-json-file rf3.json --execute
kafka-reassign-partitions.sh --bootstrap-server $BS --reassignment-json-file rf3.json --verify
kafka-topics.sh --bootstrap-server $BS --describe --topic one
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--replica-assignment 1,1,1` | `,` 는 파티션 사이 — 파티션 셋을 모두 브로커 1 에만(복제본 하나) 놓습니다. 복제 계수 1 로 잘못 만든 토픽 흉내입니다. |
| `cat > rf3.json << 'EOF' … EOF` | 두 줄 사이의 글을 그대로 `rf3.json` 에 씁니다(히어 독). 파티션마다 복제본 브로커를 셋으로 적은 계획 — 첫 번째를 1 · 2 · 3 으로 돌려 리더도 나눕니다. |
| `--execute` | 복제 계수를 바꾸는 따로 된 명령은 없습니다 — replicas 를 더 적은 계획을 재배치로 실행하는 것이 방법입니다. |
| `--verify` | 셋 다 completed 면 끝 — 데이터가 적어 몇 초면 됩니다. |

나와야 할 화면 (예시)

```text
Successfully started partition reassignments for one-0,one-1,one-2
Reassignment of partition one-0 is completed.   ·   …
Topic: one  …  PartitionCount: 3  ReplicationFactor: 3  …
```

**확인** — ReplicationFactor 가 3 이면 됩니다. 리더는 아직 모두 1 — 고르게 하려면 ④ 의 선호 리더 선출.

[← 실습 16](../16-storage/README.md) · [전체 한 장으로 보기 — HANDS_ON_3.md](../../HANDS_ON_3.md) · [실습 18 →](../18-fix-it/README.md)
