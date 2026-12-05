# 치트시트 — 1회차에 쓰는 카프카 명령

모두 내 서버 안에서 칩니다. `--bootstrap-server localhost:9092` 는 '내 서버의 브로커에게 묻는다' 는 뜻이고, 실습 5 에서만 `kafka-host:9092` 로 바뀝니다. 명령은 실습 1 ③ 에서 PATH 에 넣은 `~/kafka/bin` 에 있습니다.

## 한 줄 풀어 읽기 — 실습 4 ① 의 명령

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --group g1 \
  --formatter-config ~/show.properties --command-property client.id=tab1       # 탭 ①
```

| 조각 | 뜻 |
|---|---|
| `kafka-console-consumer.sh` | 카프카에 기본으로 들어 있는 도구로, 토픽의 레코드를 읽어 화면에 찍습니다 |
| `--bootstrap-server localhost:9092` | 처음 물어볼 브로커 주소입니다. 내 서버에 떠 있는 브로커를 가리킵니다 |
| `--topic orders` | orders 토픽에서 읽습니다 |
| `--group g1` | 컨슈머 그룹 g1 에 들어갑니다. 같은 그룹의 컨슈머끼리 파티션을 나눠 맡고, 어디까지 읽었는지(오프셋)는 그룹 이름 g1 으로 브로커에 적힙니다 |
| `--formatter-config ~/show.properties` | 출력 모양 설정 파일입니다. 실습 2 ④ 에서 만든 이 파일에는 `print.partition` · `print.offset` · `print.key` 가 true 라서, 값만이 아니라 `Partition:0 Offset:12 kang a` 처럼 파티션 · 오프셋 · 키가 같이 보입니다 |
| `--command-property client.id=tab1` | 이 컨슈머에 tab1 이라는 이름표를 붙입니다. 옛 문서의 `--consumer-property` 와 같은 일을 하고, 4.4 에서는 `--consumer-property` 가 '없어질 예정(deprecated)' 입니다 |
| `\` | 줄 끝에 두면 다음 줄로 이어지는 한 명령이라는 뜻입니다 |
| `# 탭 ①` | 주석입니다. 셸은 무시하고, "터미널 탭 ① 에서 치세요" 라는 안내일 뿐입니다 |

옵션의 뜻은 카프카 4.4.0 의 `--help` 에 있습니다 — 예: `kafka-console-consumer.sh --help`. 실습 단계마다 조각의 뜻과 이렇게 치는 이유는 [HANDS_ON_1.md](../HANDS_ON_1.md) 의 각 단계 명령 아래 **명령 풀이** 표에 있습니다.

## 브로커

```bash
kafka-server-start.sh -daemon ~/kafka/config/server.properties     # 뒤에서 켜기
grep "Kafka Server started" ~/kafka/logs/server.log               # 떴나
tail -20 ~/kafka/logs/server.log                                  # 안 뜨면 마지막 로그
cat ~/kafka-data/meta.properties                                  # 클러스터 ID · node.id
kafka-server-stop.sh                                              # 끄기
```

## 토픽

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --list
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders --partitions 3
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic orders --partitions 4     # 늘리기만 됨
kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic oders                    # 토픽 지우기 (실습 6 고장 3)
```

## 보내기 (프로듀서)

```bash
kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders            # > 에 한 줄씩 · 끝은 Ctrl+C
seq 1 10 | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders # 키 없이 열 줄
printf "kang:cart\nhan:pay\n" | kafka-console-producer.sh --bootstrap-server localhost:9092 \
  --topic orders --reader-config ~/key.properties                                    # "키:값" 으로
kafka-producer-perf-test.sh --topic spread --num-records 30000 --record-size 100 --throughput -1 \
  --command-property bootstrap.servers=localhost:9092                                # 많이 보내 보기
```

## 읽기 (컨슈머)

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning \
  --formatter-config ~/show.properties                                    # 처음부터 · 끝은 Ctrl+C
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --group g1 \
  --formatter-config ~/show.properties --command-property client.id=tab1  # 그룹으로 · 이름표 붙이기
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning \
  --formatter-config ~/show.properties --max-messages 3                   # 세 건 읽고 저절로 끝
```

- `--from-beginning` 은 그 그룹에 **읽은 자리(커밋)가 없을 때만** 처음부터입니다. 커밋이 있으면 그 자리부터입니다.
- 새 그룹이 `--from-beginning` 없이 켜지면 켜진 뒤에 들어온 레코드부터 받습니다(`auto.offset.reset=latest`).

## 오프셋 · 컨슈머 그룹

```bash
kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic orders                 # 파티션마다 끝 오프셋
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group g1      # 읽은 자리 · LAG · 누가 맡았나
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group g1 --members   # 컨슈머마다 맡은 파티션 수
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group g1 --members --verbose  # 어느 파티션 — CURRENT-ASSIGNMENT 열 (예: orders:0 · 없으면 -)
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group g1 --topic orders \
  --reset-offsets --to-earliest --execute                                             # 처음으로 되돌리기 (그룹의 컨슈머를 다 끈 뒤)
```

- `LAG` = 끝 오프셋(`LOG-END-OFFSET`) − 그룹이 읽은 자리(`CURRENT-OFFSET`) = 아직 안 읽은 양.

## 디스크

```bash
ls ~/kafka-data                                                            # 파티션 하나 = 폴더 하나
kafka-dump-log.sh --print-data-log --files ~/kafka-data/orders-0/00000000000000000000.log | grep payload
```

## 실습에서 만드는 설정 파일 둘

```bash
printf "print.partition=true\nprint.offset=true\nprint.key=true\n" > ~/show.properties   # 읽을 때 파티션 · 오프셋 · 키도 보이게
printf "parse.key=true\nkey.separator=:\n" > ~/key.properties                            # 보낼 때 "키:값" 으로 나누게
```

## 안 올 때 보는 순서

보내는 쪽에서 받는 쪽으로: ① 토픽이 있나 · 파티션 몇 개(`--list` · `--describe`) → ② 레코드가 들어왔나(`kafka-get-offsets.sh`) → ③ 그룹이 어디까지 읽었나(`--describe --group`) → ④ 컨슈머가 붙어 있나 · 노는 컨슈머(`--members` 의 `#PARTITIONS` · 어느 파티션인지는 `--members --verbose` 의 `CURRENT-ASSIGNMENT`).

---

# 2회차에 더한 명령

## 자바 프로그램 (실습 7 ~ 12)

```bash
java -cp "$HOME/kafka/libs/*" ~/code/TickProducer.java 60                    # 빌드 없이 바로 실행 · 첫 줄까지 몇 초는 컴파일
java -cp "$HOME/kafka/libs/*" ~/code/TickProducer.java 60 max.block.ms=5000  # 둘째 값부터 '이름=값' 설정
```

## 브로커를 잠깐 끄고 켜기

```bash
kafka-server-stop.sh; sleep 15; kafka-server-start.sh -daemon ~/kafka/config/server.properties
```

## 트랜잭션

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic tx --from-beginning \
  --isolation-level read_committed                                    # 커밋된 것만 (기본 read_uncommitted 는 어보트된 것도)
kafka-transactions.sh --bootstrap-server localhost:9092 list          # 트랜잭션 프로듀서와 상태 (Ongoing = 열림)
kafka-transactions.sh --bootstrap-server localhost:9092 describe --transactional-id tx-demo
```

## 그룹 — 파티션 할당 전략 · 상태

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group rb-new --state   # ASSIGNMENT-STRATEGY · STATE · #MEMBERS
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group rb-new --members --verbose  # CURRENT-ASSIGNMENT
```

- ASSIGNMENT-STRATEGY: `range`(eager 리밸런스 · classic 기본) · `cooperative-sticky`(cooperative 리밸런스) · `uniform`(새 그룹 프로토콜 · 브로커가 할당).

## DLQ

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic jobs-dlt --from-beginning \
  --formatter-property print.headers=true                             # 헤더(원래 토픽 · 파티션 · 오프셋 · 에러)까지
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic jobs-dlt --from-beginning \
  --max-messages 1 | sed 's/bad/fixed/' \
  | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic jobs   # 고쳐서 원래 토픽에 다시 (redrive)
```

## 멈추거나 중복될 때 보는 순서

① 그룹이 살아 있나(`--describe --group <g> --state`) → ② 오프셋이 앞으로 가나(`--describe --group <g>` 를 두 번 · `CURRENT-OFFSET` · `LAG`) → ③ 프로그램이 무엇을 찍나(`fail … attempt N` · `commit failed` · `lost`) → ④ 트랜잭션이 열려 있나(`kafka-transactions.sh list` 의 `Ongoing`).

---

# 3회차에 더한 명령

3회차 명령은 모두 `$BS`(브로커 셋 주소 `localhost:9091,localhost:9092,localhost:9093`) · `$CS`(컨트롤러 셋 주소 `localhost:9191,…`)를 씁니다. 둘 다 `ready-3.sh` 가 받아 둔 도우미(`~/cluster/nodes.sh`)가 정합니다.

## 노드 켜고 끄기 (도우미)

```bash
nodes                   # 여섯 노드의 on · off  (c1 ~ c3 컨트롤러 · b1 ~ b3 브로커)
node-up b2              # 켜기 (여럿도: node-up c1 c2 c3)
node-down b2            # 정상 종료 — 끝날 때까지 기다림
node-kill b3            # 강제 종료(kill -9) — 갑자기 죽은 것처럼
tail -50 ~/cluster/logs/b2/server.log                                 # 노드가 찍은 것
```

## 클러스터 만들기 (실습 13)

```bash
cd ~/cluster; CID=$(kafka-storage.sh random-uuid)                       # 클러스터 ID 하나 — 여섯이 같이 씀
kafka-storage.sh format -t $CID -c c1.properties --standalone           # 첫 컨트롤러 = 혼자 투표자
for n in c2 c3; do kafka-storage.sh format -t $CID -c $n.properties --no-initial-controllers; done
for n in b1 b2 b3; do kafka-storage.sh format -t $CID -c $n.properties; done
node-up c1 c2 c3
for n in c2 c3; do kafka-metadata-quorum.sh --command-config ~/cluster/$n.properties \
  --bootstrap-controller $CS add-controller; done                      # 투표자로 더하기
node-up b1 b2 b3; cd ~
```

## 컨트롤러 쿼럼

```bash
kafka-metadata-quorum.sh --bootstrap-controller $CS describe --status        # LeaderId(액티브 컨트롤러) · CurrentVoters
kafka-metadata-quorum.sh --bootstrap-controller $CS describe --replication   # 노드마다 어디까지 따라왔나(Lag)
```

## 복제 · 리더 · ISR

```bash
kafka-topics.sh --bootstrap-server $BS --describe --topic r3                        # Leader · Replicas · Isr · Elr
kafka-topics.sh --bootstrap-server $BS --describe --under-replicated-partitions     # ISR 이 덜 찬 파티션 (평소엔 빈 출력)
kafka-topics.sh --bootstrap-server $BS --describe --unavailable-partitions          # 리더 없는 파티션
kafka-topics.sh --bootstrap-server $BS --create --topic safe --replica-assignment 1:2:3 \
  --config min.insync.replicas=2                                                     # 복제본 자리를 직접 (첫 번째가 선호 리더)
kafka-configs.sh --bootstrap-server $BS --alter --entity-type topics --entity-name bill \
  --add-config min.insync.replicas=2                                                 # 토픽 설정 바꾸기
kafka-leader-election.sh --bootstrap-server $BS --election-type PREFERRED --all-topic-partitions   # 리더를 선호 리더로
kafka-leader-election.sh --bootstrap-server $BS --election-type UNCLEAN --topic u --partition 0    # 뒤처진 복제본이라도 리더로 (잃을 수 있음)
```

- Replicas 의 첫 번째 = 선호 리더 · Isr = 리더를 다 따라온 복제본 · Elr = ISR 에서 빠졌지만 커밋된 것을 다 가진 리더 후보.
- `min.insync.replicas=2` 에 ISR 이 하나뿐이면 acks=all 쓰기는 `NOT_ENOUGH_REPLICAS` 로 거절됩니다(읽기는 됨).

## 디스크 · 세그먼트 · 컴팩션

```bash
ls ~/cluster/b1/seg-0                                                   # 파티션 = 폴더 · 세그먼트 = .log · .index · .timeindex
kafka-dump-log.sh --files ~/cluster/b1/seg-0/00000000000000000000.log | head    # 배치 · 오프셋
kafka-dump-log.sh --print-data-log --files ~/cluster/b1/seg-0/00000000000000000000.log | head   # 값까지
kafka-topics.sh --bootstrap-server $BS --create --topic addr --replication-factor 3 \
  --config cleanup.policy=compact --config segment.ms=10000 --config min.cleanable.dirty.ratio=0.01   # 키마다 마지막 값만
echo kang:NULL | kafka-console-producer.sh --bootstrap-server $BS --topic addr \
  --reader-config ~/key.properties --reader-property null.marker=NULL   # 툼스톤 (값 null = 키 지우기)
```

- 컴팩션 토픽에 키 없는 레코드를 보내면 브로커가 거절합니다(`Compacted topic cannot accept message without key`).

## 파티션 옮기기 (재배치)

```bash
echo '{"topics":[{"topic":"orders"}],"version":1}' > topics.json
kafka-reassign-partitions.sh --bootstrap-server $BS --topics-to-move-json-file topics.json \
  --broker-list 1,2,3 --generate | tee gen.txt                           # 계획만 (옮기지 않음)
tail -1 gen.txt > plan.json                                              # 마지막 줄 = 제안
kafka-reassign-partitions.sh --bootstrap-server $BS --reassignment-json-file plan.json \
  --execute --throttle 1000000                                           # 옮기기 · 복제 1MB/s 까지
kafka-reassign-partitions.sh --bootstrap-server $BS --reassignment-json-file plan.json --verify   # 끝났나 + 스로틀 풀기
```

- `--generate` 는 돌릴 때마다 제안이 다를 수 있습니다 — 파일로 남긴 그 제안을 씁니다.
- `--verify` 가 모두 completed 일 때 스로틀을 풉니다. 끝난 뒤에도 한 번 더 돌려 둡니다.

## 클러스터가 이상할 때 보는 순서

① 누가 꺼졌나(`nodes`) → ② 복제가 덜 됐거나 리더 없는 파티션(`--describe --under-replicated-partitions` · `--unavailable-partitions`) → ③ 그 토픽(`--describe --topic` 의 Leader · Isr · Elr · Configs) → ④ 컨트롤러(`kafka-metadata-quorum.sh … describe --status`) → ⑤ 노드가 찍은 것(`tail -50 ~/cluster/logs/<노드>/server.log`).
