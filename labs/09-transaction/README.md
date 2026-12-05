# 실습 9. 어보트된 레코드는 누가 읽나 — 트랜잭션

트랜잭션으로 보낸 레코드를 기본 설정과 `read_committed` 로 읽어 비교하고, 트랜잭션을 열어 둔 채일 때 `read_committed` 컨슈머가 어떻게 기다리는지 봅니다. ③ 은 탭을 **셋** 씁니다.

명령은 모두 **내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다. 아직 서버에 안 들어갔으면 [접속 가이드](../../docs/CONNECT.md) 부터. 단계마다 **할 일 → 명령 → 나와야 할 화면(예시) → 확인** 순서이고, 명령 아래 **명령 풀이** 표(조각마다 뜻 · 이렇게 치는 이유)가 있습니다. 화면의 오프셋 · ID · 시각은 사람마다 다릅니다.

> **처음이거나 서버가 새것이면** — 내 서버에서 아래 세 줄로 자바 · 카프카 · 브로커 · 2회차 코드를 갖춘 뒤 실습 9 을 시작합니다([solutions/ready-2.sh](../../solutions/ready-2.sh) · 이미 있는 것은 건너뜀).
>
> ```bash
> curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/ready-2.sh
> bash ready-2.sh
> source ~/.bashrc
> ```

### ① 트랜잭션으로 보내기

tx 토픽에 트랜잭션 둘을 보냅니다. 하나는 어보트하고 하나는 커밋한 뒤 로그 끝 오프셋(LEO)을 봅니다.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic tx --partitions 1
java -cp "$HOME/kafka/libs/*" ~/code/TxDemo.java
kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic tx
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `TxDemo.java` | `transactional.id=tx-demo` 로 트랜잭션 프로듀서를 엽니다. a1 ~ a3 를 보내고 abortTransaction() 으로 어보트하고, c1 ~ c3 를 보내고 commitTransaction() 으로 커밋합니다. |
| `tx:0:8` | 레코드 6 + 트랜잭션의 끝을 적는 트랜잭션 마커(control record — 커밋 마커 · 어보트 마커) 2 = 8. 트랜잭션 마커는 컨슈머에게 돌려주지 않는 레코드입니다. |

나와야 할 화면 (예시)

```text
Created topic tx.
sent a1 a2 a3
abort                                    ← a1 a2 a3 는 어보트
sent c1 c2 c3
commit                                   ← c1 c2 c3 는 커밋
tx:0:8                                   ← 보낸 것은 6건인데 LEO 는 8
```

**확인** — LEO 가 8 이면 됩니다. 트랜잭션이 끝날 때마다 커밋 · 어보트를 적는 트랜잭션 마커가 오프셋을 하나씩 차지합니다.

### ② 누가 무엇을 읽나

처음부터 두 번 읽습니다. 한 번은 기본 설정으로, 한 번은 read_committed 로 — 몇 건씩 보이는지 봅니다.

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic tx --from-beginning \
  --formatter-property print.offset=true                          # 다 보이면 Ctrl+C
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic tx --from-beginning \
  --formatter-property print.offset=true --isolation-level read_committed     # Ctrl+C
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--from-beginning` | 커밋된 오프셋이 없는 새 그룹(콘솔 컨슈머가 이름 없이 만든 그룹)이라 처음부터 읽습니다. |
| `--formatter-property print.offset=true` | 값 앞에 오프셋을 같이 찍습니다. 어느 오프셋이 출력에서 제외됐는지(3 · 7 = 트랜잭션 마커) 보려고 켭니다. |
| `--isolation-level read_committed` | 커밋된 트랜잭션의 레코드와 트랜잭션이 아닌 레코드만 돌려받습니다. 기본은 `read_uncommitted` — 어보트된 것도, 아직 열린 것도 돌려줌. |

나와야 할 화면 (예시)

```text
Offset:0        a1   ·   Offset:1        a2   ·   Offset:2        a3   ← 어보트된 것도 보임
Offset:4        c1   ·   Offset:5        c2   ·   Offset:6        c3
^CProcessed a total of 6 messages
Offset:4        c1   ·   Offset:5        c2   ·   Offset:6        c3   ← 커밋된 것만
^CProcessed a total of 3 messages
```

**확인** — 기본은 6건, read_committed 는 3건이면 됩니다. 기본(read_uncommitted)은 어보트된 레코드까지 돌려줍니다.

**막히면** — KIP-848 안내 한 줄은 늘 나오는 것 · 오프셋 3 과 7 은 트랜잭션 마커라 어느 쪽에서도 안 보임.

### ③ 열린 트랜잭션이 있으면

탭 ① 에서 트랜잭션을 열어 둔 채, 탭 ② 에서 트랜잭션 아닌 한 건을 보내고 read_committed 로 읽습니다.

```bash
java -cp "$HOME/kafka/libs/*" ~/code/TxDemo.java open              # 탭 ① · o1 을 보내고 열어 둔 채 기다림
echo n1 | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic tx      # 탭 ②
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic tx --from-beginning \
  --isolation-level read_committed                               # 탭 ② · 켜 둠
kafka-transactions.sh --bootstrap-server localhost:9092 list          # 탭 ③ · 그다음 탭 ① 에서 Enter
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `TxDemo.java open` | 트랜잭션을 열고 o1 을 보낸 뒤, 커밋도 어보트도 하지 않고 Enter 를 기다립니다. 실습이라 열어 둘 수 있는 시간을 10분으로 늘렸습니다 (기본 1분이면 코디네이터가 스스로 어보트). |
| `echo n1 \|` | 트랜잭션이 아닌 보통 프로듀서로 한 건을 보냅니다. 로그에서는 열린 o1 뒤(오프셋 9)에 놓입니다. |
| `kafka-transactions.sh list` | 브로커가 아는 트랜잭션 프로듀서(`transactional.id`)와 지금 상태를 봅니다. Ongoing = 열려 있음 · CompleteCommit · CompleteAbort = 끝남. |

나와야 할 화면 (예시)

```text
sent o1 - not committed yet. press Enter to abort          (탭 ①)
c1  ·  c2  ·  c3                         ← 탭 ② · 커밋된 것까지 오고 n1 은 안 옴
TransactionalId  Coordinator  ProducerId  TransactionState          (탭 ③)
tx-demo          1            0           Ongoing                   ← 열린 트랜잭션
abort  (탭 ① 에서 Enter)   →   n1  (그 순간 탭 ② 에 옴)
```

**확인** — Enter 전에는 n1 이 안 오고, abort 뒤에 바로 오면 됩니다. 열린 트랜잭션 뒤의 레코드는 트랜잭션이 아니어도 기다립니다.

[← 실습 8](../08-commit/README.md) · [전체 한 장으로 보기 — HANDS_ON_2.md](../../HANDS_ON_2.md) · [실습 10 →](../10-rebalance/README.md)
