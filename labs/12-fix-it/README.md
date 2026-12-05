# 실습 12. 장애 찾기

장애를 띄우고 **원인을 각자 찾습니다.** 보는 순서는 맨 뒤 '멈추거나 중복될 때 보는 순서' 에 있습니다. 원인을 한 줄로 말할 수 있으면 성공이고, 고치기까지 해 보면 더 좋습니다. 장애 3 은 1 · 2 를 먼저 끝냈을 때 해 봅니다. 장애마다 바로 뒤에 **정답**이 있습니다 — 먼저 직접 찾아 본 뒤에 보세요.

명령은 모두 **내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다. 아직 서버에 안 들어갔으면 [접속 가이드](../../docs/CONNECT.md) 부터. 단계마다 **할 일 → 명령 → 나와야 할 화면(예시) → 확인** 순서이고, 원인을 직접 찾는 실습이라 명령 풀이는 싣지 않습니다. 장애마다 바로 아래에 정답이 있습니다 — 직접 찾아 본 뒤에 읽으세요. 화면의 오프셋 · ID · 시각은 사람마다 다릅니다.

> **처음이거나 서버가 새것이면** — 내 서버에서 아래 세 줄로 자바 · 카프카 · 브로커 · 2회차 코드를 갖춘 뒤 실습 12 을 시작합니다([solutions/ready-2.sh](../../solutions/ready-2.sh) · 이미 있는 것은 건너뜀).
>
> ```bash
> curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/ready-2.sh
> bash ready-2.sh
> source ~/.bashrc
> ```

### 장애 1 랙이 줄지 않아요 (원인은 각자)

jobs 에 세 건을 더 넣고 처리 프로그램을 백그라운드로 켭니다. 랙이 왜 줄지 않는지 찾고, 줄게 고칩니다.

```bash
# 실습 11 의 탭 ① 을 Ctrl+C 로 끈 뒤, 탭 ② 에서
printf "job-4\nbad-5\njob-6\n" | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic jobs
java -cp "$HOME/kafka/libs/*" ~/code/DlqConsumer.java forever > ~/worker.log 2>&1 &
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group jobs-worker   # 30초 뒤 · 또
```

나와야 할 화면 (예시)

```text
[1] 23456                                ← 백그라운드로 켠 프로그램 (번호는 사람마다)
GROUP        TOPIC  PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID …
jobs-worker  jobs   0          5               7               2    consumer-jobs-worker-1-…
jobs-worker  jobs   0          5               7               2    ← 30초 뒤에 봐도 그대로
```

**확인** — LAG 2 가 줄지 않으면 장애가 재현된 것입니다. 원인을 찾아 LAG 0 으로 만들면 성공.

**막히면** — 프로그램이 무엇을 찍나 — tail ~/worker.log · CURRENT-OFFSET 5 는 어느 레코드인가.

#### 정답 — 직접 찾아 본 뒤에 읽기

**원인** — 처리 프로그램이 DLQ 없이(forever) 실패한 레코드를 끝없이 재시도하고 있습니다. bad-5 는 몇 번을 해도 실패합니다(영구적 실패). 한 파티션 안에서는 앞 레코드를 끝내야 다음으로 갑니다. 커밋된 오프셋이 bad-5 의 오프셋(5)에서 정체돼 뒤의 job-6 도 처리되지 않습니다.

**단서** — 위 화면과 더 쳐 볼 명령에서 볼 곳

```text
jobs-worker  jobs   0   5   7   2       ← 두 번 봐도 CURRENT-OFFSET 이 5 에서 정체
fail  bad-5 (attempt 40) cannot parse 'bad-5'     ← tail ~/worker.log · attempt 만 늘어남
```

**고치기**

```bash
kill %%                                     # 방금 백그라운드로 켠 프로그램 끄기 (jobs 로 확인)
java -cp "$HOME/kafka/libs/*" ~/code/DlqConsumer.java       # 세 번 해 보고 DLQ 로
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group jobs-worker
```

**함정** — **컨슈머를 하나 더 켜도 안 됩니다** — 파티션이 하나라 둘째는 할당을 못 받아 놀고, 첫째는 같은 레코드에서 계속 정체됩니다. 실패한 레코드를 넘기는 정책(재시도 상한 · DLQ)이 있어야 흐름이 갑니다.

**현업에서** — 재시도 횟수 · 간격을 정하고 넘으면 DLQ 로 보낸 뒤, DLQ 에 쌓이거나 LAG 가 늘면 알림이 가게 합니다.

### 장애 2 read_committed 가 멈췄어요 (원인은 각자)

어딘가의 프로그램이 tx 에 트랜잭션을 연 채 멈췄습니다. n2 를 보내고 read_committed 로 읽어 봅니다.

```bash
# 탭 ② 에서 — 첫 줄이 '어딘가의 프로그램'
(sleep 3600; echo) | java -cp "$HOME/kafka/libs/*" ~/code/TxDemo.java open > ~/stuck.log 2>&1 &
echo n2 | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic tx
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic tx --from-beginning \
  --isolation-level read_committed                          # 탭 ① · n2 가 오나 · 켜 둠
```

나와야 할 화면 (예시)

```text
[1] 24680                                ← 백그라운드로 켠 프로그램 (번호는 사람마다)
c1
c2   ·   c3   ·   n1                     ← 실습 9 에서 넣은 것까지는 옴
                                         ← n2 는 안 옴
```

**확인** — n2 가 안 오면 장애가 재현된 것입니다. 원인을 찾아, 켜 둔 탭 ① 에 n2 가 오게 하면 성공.

**막히면** — 기본(read_uncommitted)으로 읽으면 n2 가 보이나 · 보는 순서 ④ — 열린 트랜잭션이 있나.

#### 정답 — 직접 찾아 본 뒤에 읽기

**원인** — 백그라운드로 켠 프로그램이 트랜잭션을 열고 o1 을 보낸 채, 커밋도 어보트도 하지 않고 멈춰 있습니다. read_committed 는 열린 트랜잭션의 첫 레코드 앞까지만 돌려줍니다. n2 는 트랜잭션이 아니지만 그 뒤에 있어서 기다립니다.

**단서** — 위 화면과 더 쳐 볼 명령에서 볼 곳

```text
TransactionalId  Coordinator  ProducerId  TransactionState     ← kafka-transactions.sh … list
tx-demo          1            0           Ongoing      ← 기본으로 읽으면 o1 · n2 는 보임
```

**고치기**

```bash
kill %%                                     # 꺼도 트랜잭션은 그대로 Ongoing
java -cp "$HOME/kafka/libs/*" ~/code/TxDemo.java    # 같은 transactional.id 로 다시 켜기
                                            # 탭 ① 에 n2 · c1 c2 c3 가 오면 성공
```

**함정** — **프로듀서를 kill 해도 안 풀립니다** — 열린 트랜잭션은 브로커(트랜잭션 코디네이터)가 들고 있어서, 프로듀서가 사라져도 트랜잭션 타임아웃(여기서는 10분)까지 열려 있습니다.

**더 보기** — **다른 방법** — kafka-transactions.sh … abort --topic tx --partition 0 --start-offset `<열린 첫 오프셋>` — 관리 도구로 그 오프셋의 트랜잭션을 어보트.

**현업에서** — transaction.timeout.ms 를 짧게 두고(기본 1분), 앱을 끌 때 열린 트랜잭션을 abort 하고, 다시 켤 때는 같은 transactional.id 를 씁니다.

### 장애 3 다시 켜면 한동안 안 와요 (먼저 끝났으면 · 원인은 각자)

news 를 읽던 컨슈머를 kill -9 로 죽이고 바로 다시 켭니다. 새 레코드가 한참 안 오는 이유를 찾습니다.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic news --partitions 1
seq 1 3 | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic news
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic news --group reader --from-beginning &
sleep 15; kill -9 %%                                    # 방금 백그라운드로 켠 컨슈머를 정리 없이
seq 4 6 | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic news
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic news --group reader      # 다시 켬
```

나와야 할 화면 (예시)

```text
1   ·   2   ·   3
[1]+  Killed                  kafka-console-consumer.sh …
                                         ← 다시 켠 컨슈머에 40초 넘게 아무것도 안 옴
4   ·   5   ·   6                       ← 그 뒤에 한꺼번에
```

**확인** — 4 5 6 이 한참 뒤에 오면 장애가 재현된 것입니다. 기다리는 동안 그룹을 보고 무엇을 기다리는지 찾습니다.

**막히면** — 기다리는 동안 --describe --group reader --members · 죽은 컨슈머가 그룹에 남아 있나.

#### 정답 — 직접 찾아 본 뒤에 읽기

**원인** — kill -9 로 죽은 컨슈머는 그룹에 나간다(LeaveGroup)고 알리지 못했습니다. 브로커는 하트비트가 45초(session.timeout.ms) 안 와야 그룹에서 제외합니다. 그때까지 파티션은 죽은 컨슈머에 할당돼 있어서, 새로 켠 컨슈머는 할당을 못 받고 기다립니다.

**단서** — 위 화면과 더 쳐 볼 명령에서 볼 곳

```text
CONSUMER-ID                     #PARTITIONS     ← --describe --group reader --members
console-consumer-5ed1…         1               ← 죽은 컨슈머에 아직 할당됨
console-consumer-d4e8…         0               ← 새로 켠 컨슈머
Warning: Consumer group 'reader' is rebalancing.
```

**고치기**

```bash
                                            # 고칠 것은 끄는 방법 — kill -9 대신
kill %%                                     # TERM — 콘솔 컨슈머는 close 하고 바로 나감
```

**함정** — **그룹 이름을 바꾸면 바로 오지만** — 새 그룹은 커밋된 오프셋이 없어 시작 위치(auto.offset.reset)부터 읽습니다 — 지금까지의 오프셋을 잃습니다.

**현업에서** — 배포 · 재시작은 정상 종료(TERM → close)로 합니다. 강제 종료가 잦거나 재시작이 짧은 곳은 정적 멤버십(group.instance.id)을 씁니다.

## 멈추거나 중복될 때 보는 순서

컨슈머 쪽에서 차례로 봅니다. 1회차의 '안 올 때 보는 순서'(토픽 · 로그 끝 오프셋 · 그룹 · 멤버)에 더해 봅니다.

| 순서 | 묻는 것 | 명령 (앞에 `--bootstrap-server localhost:9092`) | 볼 곳 |
|---|---|---|---|
| 1 | 그룹이 살아 있나? 몇 명? | `kafka-consumer-groups.sh --describe --group <그룹> --state` | `STATE` (Stable · PreparingRebalance · Empty) · `#MEMBERS` |
| 2 | 커밋된 오프셋이 앞으로 가나? | `kafka-consumer-groups.sh --describe --group <그룹>` 를 두 번 | `CURRENT-OFFSET` 이 그대로 · `LAG` 가 줄지 않으면 한 레코드에서 정체 |
| 3 | 프로그램이 무엇을 찍나? | 컨슈머 로그 · 화면 | `fail … (attempt N)` · `commit failed` · `lost` |
| 4 | 트랜잭션이 열려 있나? | `kafka-transactions.sh list` | `Ongoing` 이 오래 가면 `read_committed` 가 그 뒤를 기다림 |

자주 보는 말

| 화면 | 뜻 |
|---|---|
| `FAIL tick-… TimeoutException` | 프로듀서가 시간 안에 못 보냄 — 콜백에서 따로 다루지 않으면 그 레코드는 누락 |
| `!! crash: …` | 실습 8 프로그램이 일부러 죽은 것 (kill -9 처럼) |
| `commit failed - CommitFailedException` | 그룹에서 제외된 뒤의 오프셋 커밋 — 처리가 `max.poll.interval.ms` 를 넘김 |
| `revoked … -> now []` | eager 리밸런스 — 모두 반납해 그동안 아무 파티션도 안 읽음 |
| `Ongoing` | 열린 트랜잭션 — 끝날 때까지 `read_committed` 컨슈머가 그 뒤를 기다림 |
| `Connection to node -1 (localhost/127.0.0.1:9092) could not be established` | 브로커가 꺼져 있음 — 실습 0 의 `bash ready-2.sh` 로 다시 켜기 |

[← 실습 11](../11-dlq/README.md) · [전체 한 장으로 보기 — HANDS_ON_2.md](../../HANDS_ON_2.md)
