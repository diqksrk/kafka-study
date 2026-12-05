# 자바로 보내고 읽기

스터디의 코드 장에 나온 프로듀서 · 컨슈머 그대로입니다. 콘솔 명령으로 한 일을 자바 코드로 하면 이 모양입니다. 빌드 도구 없이 자바 파일 하나를 바로 실행하고(단일 파일 실행), 라이브러리는 카프카 폴더에 들어 있는 `kafka-clients` 를 씁니다.

- [OrderProducer.java](OrderProducer.java) — `orders` 에 키 `kang` · 값 `cart` 한 건을 보내고, 어느 파티션 몇 번에 들어갔는지 찍습니다.
- [OrderConsumer.java](OrderConsumer.java) — 그룹 `g1` 으로 `orders` 를 읽어 파티션 · 오프셋 · 키 · 값을 찍습니다.

## 돌리기

실습 1(자바 · 카프카 깔기)과 실습 2 ①(토픽 `orders`)을 한 뒤, 내 서버에서 칩니다. 서버에 git 이 없어서 파일은 `curl` 로 받습니다.

```bash
curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/code/OrderProducer.java
curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/code/OrderConsumer.java
java -cp "$HOME/kafka/libs/*" OrderProducer.java
java -cp "$HOME/kafka/libs/*" OrderConsumer.java          # 다 보이면 Ctrl+C
```

나와야 할 화면 (예시 · 실습 서버에서 돌린 것)

```text
send() returned                              ← send() 가 먼저 돌아옴
partition=0 offset=12                        ← 콜백은 브로커가 받은 뒤에
partition=0 offset=0 key=null value=1        ← 컨슈머: 그룹이 읽은 자리부터
partition=0 offset=1 key=null value=2
…
```

첫 실행은 자바 파일을 컴파일하느라 몇 초 걸립니다.

## 볼 곳

- **`send() returned` 가 먼저** 찍힙니다. `send()` 는 보내기를 맡기고 바로 돌아오고, 결과는 브로커가 받은 뒤 콜백으로 옵니다.
- 컨슈머의 `subscribe` 는 읽을 토픽을 정할 뿐이고, 그룹에 들어가는 것은 첫 `poll` 때입니다.
- 커밋하는 줄이 없습니다. 기본이 자동 커밋이라 5초마다 읽은 자리가 저절로 저장됩니다. 그래서 다시 켜면 커밋한 자리부터 읽습니다.
- 그룹 `g1` 은 실습 4 에서 쓴 그룹이라, 실습 4 를 했으면 그때 읽은 자리 뒤부터 나옵니다. 처음부터 보려면 실습 4 ⑥ 처럼 되돌리거나 코드의 `group.id` 를 바꿉니다.
- 컨슈머를 `Ctrl+C` 로 끄고 바로 다시 켜면 30 ~ 45초쯤 아무것도 안 올 수 있습니다. 강제로 끈 컨슈머는 그룹에서 바로 빠지지 않고, 브로커가 45초(`session.timeout.ms`) 동안 기다린 뒤에 파티션을 다시 나누기 때문입니다.

---

# 2회차 — 누락 · 중복이 생기는 지점을 만들어 보는 프로그램

2회차 실습 7 ~ 12 에서 쓰는 다섯입니다. 실습 0 의 `solutions/ready-2.sh` 가 내 서버의 `~/code` 에 받아 둡니다. 돌리는 모양은 위와 같습니다.

```bash
java -cp "$HOME/kafka/libs/*" ~/code/TickProducer.java 60
```

| 파일 | 실습 | 하는 일 |
|---|---|---|
| [TickProducer.java](TickProducer.java) | 7 | 1초에 한 건씩 `ticks` 에 보내고, 콜백에서 `ok`(브로커 ack) 또는 `FAIL`(최종 전송 실패)을 시각과 같이 찍습니다. 둘째 값부터 `이름=값` 으로 프로듀서 설정을 더합니다 — 예: `max.block.ms=5000` |
| [CommitDemo.java](CommitDemo.java) | 8 | `pay` 를 한 건씩 '처리'(`~/done-<방식>.txt` 에 값 한 줄)하고 커밋합니다. 방식 `auto`(자동 커밋) · `after`(처리 뒤) · `before`(처리 전). 둘째 값을 주면 그 값에서 kill -9 처럼 죽습니다(`Runtime.halt`) |
| [TxDemo.java](TxDemo.java) | 9 · 12 | `tx` 에 트랜잭션으로 a1 ~ a3 를 보내고 어보트(abort)한 뒤 c1 ~ c3 를 보내고 트랜잭션 커밋(commit)합니다. `open` 을 주면 o1 을 보내고 Enter 를 칠 때까지 트랜잭션을 열어 둡니다 |
| [RebalanceDemo.java](RebalanceDemo.java) | 10 | `rb`(파티션 3)를 그룹 `rb-<방식>` 으로 읽으며, 파티션을 반납할 때(revoked) · 할당받을 때(assigned) · 잃었을 때(lost)와 지금 가진 것을 찍습니다. 방식 `eager` · `coop` · `new`(group.protocol=consumer). 셋째 값 = 한 건 처리 초(그때 `max.poll.interval.ms` 10초) |
| [DlqConsumer.java](DlqConsumer.java) | 11 · 12 | `jobs` 를 처리합니다. 값에 `bad` 가 들어 있으면 실패 — 1초 간격으로 모두 세 번 해 보고, 그래도 실패하면 `jobs-dlt` 에 원래 값과 헤더(원래 토픽 · 파티션 · 오프셋 · 에러)를 붙여 보내고 다음 건으로. `forever` 를 주면 DLQ 없이 성공할 때까지 재시도합니다 |

## 볼 곳

- **실패는 콜백으로 옵니다.** TickProducer 의 `FAIL` 은 `send()` 가 예외를 던진 것이 아니라 콜백의 `e != null` 입니다. 콜백을 안 보면 실패를 모릅니다.
- **커밋하는 오프셋은 '다음에 읽을 오프셋'** 입니다. CommitDemo 는 오프셋 3 을 처리하면 4 를 커밋합니다(`r.offset() + 1`).
- **트랜잭션 마커도 오프셋을 차지합니다.** TxDemo 를 한 번 돌리면 레코드 6건에 로그 끝 오프셋(LEO)은 8 입니다.
- **RebalanceDemo · DlqConsumer 는 Ctrl+C 로 끄면 그룹에서 바로 나갑니다.** 셧다운 훅이 `wakeup()` 으로 poll 을 깨우고 `close()` 가 그룹에 LeaveGroup 요청을 보냅니다. kill -9 처럼 죽으면 브로커가 `session.timeout.ms`(45초) 동안 기다린 뒤에 리밸런스합니다.
- 프로그램이 찍는 글은 영어 · 숫자뿐입니다. 서버의 말 설정에 따라 한글이 깨질 수 있어서입니다.
