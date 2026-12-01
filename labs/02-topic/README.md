# 실습 2. 토픽 · 파티션 · 오프셋

파티션 3개짜리 토픽 `orders` 를 만들고, 디스크의 파티션 폴더와 그 안의 `.log` 파일까지 봅니다. 명령의 `--bootstrap-server localhost:9092` 는 '내 서버의 브로커에게 묻는다' 는 뜻입니다.

명령은 모두 **내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다. 아직 서버에 안 들어갔으면 [접속 가이드](../../docs/CONNECT.md) 부터. 단계마다 **할 일 → 명령 → 나와야 할 화면(예시) → 확인** 순서이고, 명령 아래 **명령 풀이** · **왜 이렇게 치나** 가 있습니다. 화면의 오프셋 · ID · 시각은 사람마다 다릅니다.

> **뒤처졌으면** — 내 서버에서 아래 세 줄을 치면 앞 실습을 한 번에 해 두어 실습 2 부터 할 수 있습니다([solutions/catch-up.sh](../../solutions/catch-up.sh) · 이미 한 것은 건너뜀).
>
> ```bash
> curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/catch-up.sh
> bash catch-up.sh 2
> source ~/.bashrc
> ```

### ① 토픽 만들고 보기

파티션 3개짜리 토픽 orders 를 만들고, 파티션마다 어느 브로커가 맡았는지 봅니다.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders --partitions 3
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `kafka-topics.sh` | 토픽을 만들고 · 보고 · 바꾸는 도구 |
| `--bootstrap-server localhost:9092` | 처음 물어볼 브로커 — 내 서버의 브로커 |
| `--create · --describe` | 만들기 · 자세히 보기 |
| `--topic orders` | 다룰 토픽 이름 |
| `--partitions 3` | 파티션 수 |

**왜 이렇게 치나**

- **--bootstrap-server 가 늘 붙는 이유** — 카프카 도구는 파일을 직접 고치지 않고 브로커에게 부탁합니다. 그래서 어느 브로커에 물을지 적고, 브로커가 켜져 있어야 합니다.
- **--partitions 3 을 적는 이유** — 안 적으면 실습 1 ④ 에서 본 `num.partitions=1` 이라 파티션 하나짜리가 됩니다.
- **만들고 바로 --describe** — 말한 대로(파티션 3) 됐는지, 파티션마다 누가(Leader) 맡았는지 봅니다. 브로커가 하나라 셋 다 1 번입니다.

나와야 할 화면 (예시)

```text
Created topic orders.
Topic: orders  TopicId: LnKD…  PartitionCount: 3  ReplicationFactor: 1  Configs: min.insync.replicas=1,…
    Topic: orders  Partition: 0  Leader: 1  Replicas: 1  Isr: 1  Elr:   LastKnownElr:
    Topic: orders  Partition: 1  Leader: 1  Replicas: 1  Isr: 1  Elr:   LastKnownElr:
    Topic: orders  Partition: 2  Leader: 1  Replicas: 1  Isr: 1  Elr:   LastKnownElr:
```

**확인** — 파티션 0 · 1 · 2 세 줄이 보이면 됩니다. Leader: 1 은 그 파티션을 맡은 브로커 번호(node.id)입니다.

**막히면** — --bootstrap-server 는 '어느 브로커에 물어볼까' — 오늘은 내 서버의 localhost:9092.

### ② 디스크에서 보기

데이터 폴더에 파티션마다 폴더가 생겼는지, 파티션 폴더 안에 어떤 파일이 있는지 봅니다.

```bash
ls ~/kafka-data
ls ~/kafka-data/orders-0
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `ls ~/kafka-data` | 데이터 폴더 안 보기 (~ = 내 홈) |

**왜 이렇게 치나**

- **디스크를 직접 보는 이유** — 파티션은 그림 속 말이 아니라 실제 폴더입니다 — 이름은 '토픽-번호'. 실습 1 ④ 에서 log.dirs 로 정한 곳에 생깁니다.
- **.log 옆의 파일들** — `.index` · `.timeindex` 는 오프셋 · 시각으로 .log 안 자리를 빨리 찾는 색인입니다. 파일 이름의 0000… 은 그 파일의 첫 오프셋입니다.

나와야 할 화면 (예시)

```text
[ec2-user@user1 ~]$ ls ~/kafka-data
__cluster_metadata-0       log-start-offset-checkpoint  orders-0  orders-2
cleaner-offset-checkpoint  meta.properties              orders-1  recovery-point-offset-checkpoint …
[ec2-user@user1 ~]$ ls ~/kafka-data/orders-0
00000000000000000000.index  00000000000000000000.log  00000000000000000000.timeindex
leader-epoch-checkpoint  partition.metadata
```

**확인** — orders-0 · 1 · 2 폴더가 보이면 됩니다. 파티션 하나 = 폴더 하나, 레코드는 .log 파일에 쌓입니다.

### ③ 세 줄 보내기

첫 줄로 콘솔 프로듀서를 켜고, > 가 뜨면 아래 세 줄을 한 줄씩 치고 Enter. 다 쳤으면 Ctrl+C.

```bash
kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders
hello
kafka
study
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `kafka-console-producer.sh` | 한 줄 치면 레코드 하나를 보내는 도구 |

**왜 이렇게 치나**

- **> 뒤 한 줄 = 레코드 하나** — 콘솔 프로듀서는 친 줄을 하나씩 레코드로 보냅니다. 키 없이 값만 갑니다.
- **Ctrl+C 로 끝내는 이유** — 프로듀서는 칠 줄을 계속 기다립니다. Ctrl+C 는 프로듀서만 끝낼 뿐, 보낸 레코드는 브로커에 남습니다.
- **세 줄에 # 을 안 붙이는 이유** — > 안은 셸이 아니라 프로듀서라서 `#` 도 글자로 보냅니다.

나와야 할 화면 (예시)

```text
[ec2-user@user1 ~]$ kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders
>hello
>kafka
>study
>^C
```

**확인** — > 뒤에 친 세 줄이 레코드 세 건으로 브로커에 갔습니다. 아무 대답이 없어도 정상입니다.

**막히면** — hello · kafka · study 세 줄에는 # 설명을 붙이지 않습니다 — 프로듀서 안에서는 # 도 글자로 보냅니다.

### ④ 처음부터 읽기

파티션 · 오프셋 · 키를 같이 보이게 하는 보기 설정 파일을 만들고, orders 를 처음부터 읽습니다.

```bash
printf "print.partition=true\nprint.offset=true\nprint.key=true\n" > ~/show.properties   # 보기 설정
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning \
  --formatter-config ~/show.properties                # 다 보이면 Ctrl+C
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `printf "…\n…" > 파일` | 여러 줄을 파일로 저장 (> = 새로 씀) |
| `kafka-console-consumer.sh` | 토픽을 읽어 화면에 찍는 도구 |
| `--from-beginning` | 읽은 자리가 없으면 맨 처음부터 |
| `--formatter-config ~/show.properties` | 보기 설정 — 파티션 · 오프셋 · 키도 찍음 |

**왜 이렇게 치나**

- **보기 설정 파일을 만드는 이유** — 콘솔 컨슈머는 기본으로 값만 찍습니다. 파티션 · 오프셋 · 키를 같이 봐야 어디에 몇 번으로 들어갔는지 압니다. 파일로 두면 뒤 실습에서 계속 씁니다.
- **printf 를 쓰는 이유** — `\n` 을 줄바꿈으로 바꿔 세 줄짜리 파일을 만듭니다. bash 의 echo 는 `\n` 을 글자 그대로 씁니다.
- **--from-beginning 을 주는 이유** — 안 주면 '켜진 순간의 끝부터' 읽어서, 이미 보낸 세 줄이 안 나옵니다.
- **끝나지 않는 이유** — 컨슈머는 새 레코드를 계속 기다립니다. 다 봤으면 Ctrl+C.

나와야 할 화면 (예시)

```text
The consumer rebalance protocol (KIP-848) is production-ready! Set group.protocol=consumer to try it out. …
Partition:1     Offset:0        null    hello
Partition:1     Offset:1        null    kafka
Partition:1     Offset:2        null    study
^CProcessed a total of 3 messages
```

**확인** — 세 줄이 한 파티션에 오프셋 0 · 1 · 2 로 보이면 됩니다. 파티션 번호는 사람마다 다를 수 있고, null 은 '키 없음' 입니다.

**막히면** — 맨 위 'consumer rebalance protocol (KIP-848) …' 한 줄은 안내문입니다 — 그대로 두면 됩니다.

### ⑤ 파티션마다 끝 오프셋

파티션마다 끝 오프셋을 보고, 같은 토픽을 한 번 더 읽어 봅니다.

```bash
kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic orders
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders --from-beginning \
  --formatter-config ~/show.properties --max-messages 3       # 세 건 읽고 저절로 끝
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `kafka-get-offsets.sh` | 파티션마다 끝 오프셋 (토픽:파티션:끝) |
| `--max-messages 3` | 세 건 읽고 저절로 끝 |

**왜 이렇게 치나**

- **끝 오프셋이 3 인 이유** — 끝 오프셋은 '다음에 붙을 번호' 입니다. 0 · 1 · 2 가 찼으니 3.
- **한 번 더 읽는 이유** — 읽어도 지워지지 않는다는 것을 봅니다. 카프카는 읽은 것이 아니라 보관 기간(기본 7일)이 지난 것을 지웁니다.
- **--max-messages 3** — 세 건 읽으면 저절로 끝나서 Ctrl+C 가 필요 없습니다.

나와야 할 화면 (예시)

```text
[ec2-user@user1 ~]$ kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic orders
orders:0:0
orders:1:3                    ← 파티션 1 의 다음 번호는 3 (0 · 1 · 2 가 찼음)
orders:2:0
Partition:1     Offset:0        null    hello            ← 다시 읽어도 그대로
Processed a total of 3 messages
```

**확인** — 끝 오프셋은 '다음에 붙을 번호' 라 세 건이면 3 입니다. 다시 읽어도 같은 세 줄 — 카프카는 읽어도 지우지 않습니다.

### ⑥ 파일 안 들여다보기 (먼저 끝났으면)

파티션 폴더의 .log 파일을 하나씩 열어, 내가 보낸 글이 어디에 어떤 모양으로 들어 있는지 봅니다.

```bash
for f in ~/kafka-data/orders-*/0*.log; do
  echo "== $f"; kafka-dump-log.sh --print-data-log --files $f | grep payload
done
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `for … do … done` | 같은 명령을 여럿에 되풀이 |
| `kafka-dump-log.sh --print-data-log --files` | 로그 파일 안의 레코드를 그대로 찍음 |

**왜 이렇게 치나**

- **for 로 도는 이유** — 파티션 폴더가 셋이라 .log 파일 셋을 한 번에 봅니다. `$f` 에 파일 이름이 하나씩 들어갑니다.
- **kafka-dump-log 를 쓰는 이유** — 브로커를 거치지 않고 .log 파일을 직접 읽어 찍습니다 — 보낸 글자가 정말 디스크에 있다는 것을 봅니다.
- **| grep payload** — 레코드 줄만 남깁니다. 나머지는 묶음(배치)의 머리 줄입니다.

나와야 할 화면 (예시)

```text
== /home/ec2-user/kafka-data/orders-0/00000000000000000000.log
== /home/ec2-user/kafka-data/orders-1/00000000000000000000.log
| offset: 0 CreateTime: 17960287… keySize: -1 valueSize: 5 sequence: 0 headerKeys: [] payload: hello
| offset: 1 CreateTime: 17960287… keySize: -1 valueSize: 5 sequence: 1 headerKeys: [] payload: kafka
| offset: 2 CreateTime: 17960287… keySize: -1 valueSize: 5 sequence: 2 headerKeys: [] payload: study
== /home/ec2-user/kafka-data/orders-2/00000000000000000000.log
```

**확인** — 세 줄이 한 파티션의 .log 안에 오프셋 · 시각 · 크기와 함께 있으면 됩니다. keySize: -1 은 키가 없다는 뜻입니다.

**막히면** — 파일 셋 중 둘은 비어 있는 게 정상입니다(③ 의 세 줄이 한 파티션에 갔으니).

[← 실습 1](../01-install/README.md) · [전체 한 장으로 보기 — HANDS_ON_1.md](../../HANDS_ON_1.md) · [실습 3 →](../03-key/README.md)
