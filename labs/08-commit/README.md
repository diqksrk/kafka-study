# 실습 8. 죽으면 중복, 또는 누락 — 오프셋 커밋 시점

같은 여섯 건을 오프셋 커밋 방식 셋(자동 · 처리 뒤 · 처리 전)으로 처리하다 일부러 죽이고, 다시 켰을 때 중복 처리되는 값과 누락되는 값을 셉니다. 프로그램은 값 하나를 '처리' 할 때마다 `~/done-<방식>.txt` 에 한 줄씩 적습니다.

명령은 모두 **내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다. 아직 서버에 안 들어갔으면 [접속 가이드](../../docs/CONNECT.md) 부터. 단계마다 **할 일 → 명령 → 나와야 할 화면(예시) → 확인** 순서이고, 명령 아래 **명령 풀이** 표(조각마다 뜻 · 이렇게 치는 이유)가 있습니다. 화면의 오프셋 · ID · 시각은 사람마다 다릅니다.

> **처음이거나 서버가 새것이면** — 내 서버에서 아래 세 줄로 자바 · 카프카 · 브로커 · 2회차 코드를 갖춘 뒤 실습 8 을 시작합니다([solutions/ready-2.sh](../../solutions/ready-2.sh) · 이미 있는 것은 건너뜀).
>
> ```bash
> curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/ready-2.sh
> bash ready-2.sh
> source ~/.bashrc
> ```

### ① 결제 여섯 건 넣기

파티션 하나짜리 pay 토픽에 값 1 ~ 6 을 넣습니다. 이 여섯 건을 오프셋 커밋 방식 셋으로 처리해 봅니다.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic pay --partitions 1
seq 1 6 | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic pay
kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic pay
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--partitions 1` | 파티션을 하나로 — 여섯 건이 한 줄로 쌓여, 그룹의 커밋된 오프셋도 파티션 0 의 값 하나로 봅니다. |
| `seq 1 6 \|` | 1 부터 6 까지 한 줄씩 찍어 콘솔 프로듀서에 넣습니다. 한 줄이 레코드 하나 — 값 1 ~ 6 이 오프셋 0 ~ 5 로 들어갑니다. |

나와야 할 화면 (예시)

```text
Created topic pay.
pay:0:6
```

**확인** — pay:0:6 이면 됩니다. 값 1 ~ 6 이 오프셋 0 ~ 5 에 있습니다 — 값과 오프셋이 하나씩 어긋납니다.

### ② 자동 커밋 — 죽으면?

자동 커밋으로 처리하다 값 4 에서 죽고, 다시 켜서 끝까지 처리한 뒤 중복 처리된 값을 셉니다.

```bash
java -cp "$HOME/kafka/libs/*" ~/code/CommitDemo.java auto 4        # 4 를 처리하고 죽음
java -cp "$HOME/kafka/libs/*" ~/code/CommitDemo.java auto          # 다시 켬 · 6 까지 오면 Ctrl+C
sort ~/done-auto.txt | uniq -d | tr '\n' ' '; echo        # 중복 처리된 값
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `CommitDemo.java auto 4` | 그룹 `pay-auto` 로 `pay` 를 읽어 한 건씩 처리(`~/done-auto.txt` 에 값 한 줄)합니다. `auto` = 오프셋 커밋은 카프카 기본인 자동 커밋(5초마다). `4` = 값 4 를 처리한 순간 kill -9 처럼 정리 없이 죽음(Runtime.halt). |
| `CommitDemo.java auto` | 죽는 값 없이 다시 켭니다. 같은 그룹이라 커밋된 오프셋부터 읽는데, 커밋된 오프셋이 없으면 처음부터(earliest). 6 까지 처리하면 더 올 게 없어 Ctrl+C. |
| `sort … \| uniq -d` | 처리한 값을 정렬해 중복된 값(두 번 이상 나온 값)만 `-d` 로 남깁니다. `tr '\n' ' '` 은 줄을 띄어쓰기로 바꿔 한 줄로 봅니다. |

나와야 할 화면 (예시)

```text
processed 1  (offset 0)
processed 2  (offset 1)  ·  processed 3  (offset 2)
processed 4  (offset 3)
!! crash: auto commit not yet            ← 한 번의 poll 로 받은 여섯 건을 처리하다 죽음
processed 1  (offset 0)                  ← 다시 켜면 1 부터 · … processed 6
1 2 3 4
```

**확인** — 1 2 3 4 면 됩니다. 자동 커밋은 다음 poll 때 하는데, 받은 여섯 건을 처리하던 중 죽어 커밋이 없었습니다.

**막히면** — 다시 켠 뒤 10초쯤 안 오는 것은 정상 — 죽은 컨슈머가 그룹에서 제외되기를 브로커가 기다림.

### ③ 처리한 뒤 커밋 — 죽으면?

한 건 처리할 때마다 커밋하되, 값 4 는 처리하고 커밋 전에 죽습니다. 커밋된 오프셋을 보고 다시 켭니다.

```bash
java -cp "$HOME/kafka/libs/*" ~/code/CommitDemo.java after 4       # 4 를 처리하고 커밋 전에 죽음
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group pay-after
java -cp "$HOME/kafka/libs/*" ~/code/CommitDemo.java after         # 다시 켬 · 6 까지 오면 Ctrl+C
sort ~/done-after.txt | uniq -d
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `CommitDemo.java after 4` | 그룹 `pay-after`. 한 건 처리할 때마다 그 다음 오프셋을 커밋(commitSync)합니다 — 값 4 는 처리한 뒤 커밋하기 전에 죽음. |
| `--describe --group pay-after` | 그룹이 파티션마다 커밋한 오프셋(CURRENT-OFFSET)과 로그 끝 오프셋(LOG-END-OFFSET) · 랙(LAG)을 봅니다. 커밋된 오프셋 = 다음에 읽을 오프셋. |

나와야 할 화면 (예시)

```text
processed 4  (offset 3)
!! crash: before commit
GROUP      TOPIC  PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  …
pay-after  pay    0          3               6               3    ← 커밋된 오프셋 3 (다음에 읽을 오프셋)
processed 4  (offset 3)                  ← 다시 켜면 4 부터
4
```

**확인** — 4 가 나오면 됩니다. 4 는 처리했지만 커밋 전에 죽어서, 다시 켠 컨슈머가 커밋된 오프셋(3)부터 읽어 4 를 중복 처리했습니다.

### ④ 커밋한 뒤 처리 — 죽으면?

이번에는 커밋을 먼저 하고 처리합니다. 값 4 를 커밋하고 처리하기 전에 죽은 뒤 다시 켭니다.

```bash
java -cp "$HOME/kafka/libs/*" ~/code/CommitDemo.java before 4      # 4 를 커밋하고 처리 전에 죽음
java -cp "$HOME/kafka/libs/*" ~/code/CommitDemo.java before        # 다시 켬 · 6 까지 오면 Ctrl+C
cat ~/done-before.txt | tr '\n' ' '; echo              # 처리된 값
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `CommitDemo.java before 4` | 그룹 `pay-before`. 처리하기 전에 커밋부터 합니다 — 값 4 의 다음 오프셋(4)을 커밋하고 처리하기 전에 죽음. |
| `cat … \| tr '\n' ' '` | 처리된 값을 한 줄로 봅니다. 누락된 값이 있는지 1 ~ 6 과 견줍니다. |

나와야 할 화면 (예시)

```text
commit    next=4
!! crash: before processing 4
commit    next=5                         ← 다시 켜면 5 부터
processed 5  (offset 4)
1 2 3 5 6
```

**확인** — 4 가 없으면 됩니다. 처리하기 전에 커밋(next=4)부터 하고 죽어서, 4 는 아무도 처리하지 않고 누락됐습니다.

[← 실습 7](../07-retry/README.md) · [전체 한 장으로 보기 — HANDS_ON_2.md](../../HANDS_ON_2.md) · [실습 9 →](../09-transaction/README.md)
