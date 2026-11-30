# 치트시트 — 1회차에 쓰는 카프카 명령

모두 내 서버 안에서 칩니다. `--bootstrap-server localhost:9092` 는 '내 서버의 브로커에게 묻는다' 는 뜻이고, 실습 5 에서만 `kafka-host:9092` 로 바뀝니다. 명령은 실습 1 ③ 에서 PATH 에 넣은 `~/kafka/bin` 에 있습니다.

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

보내는 쪽에서 받는 쪽으로: ① 토픽이 있나 · 파티션 몇 개(`--list` · `--describe`) → ② 레코드가 들어왔나(`kafka-get-offsets.sh`) → ③ 그룹이 어디까지 읽었나(`--describe --group`) → ④ 컨슈머가 붙어 있나 · 노는 컨슈머(`--members` 의 `#PARTITIONS`).
