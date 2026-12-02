# 실습 10. 리밸런스를 눈으로

탭 **셋**을 씁니다 — 탭 ① A · 탭 ② B(같은 그룹의 컨슈머 둘) · 탭 ③ 명령. 나누는 방식 셋(eager · coop · new)으로 B 가 들어올 때 A 가 무엇을 내놓는지 보고, 마지막에 처리가 느리면 그룹에서 쫓겨나는 것을 봅니다. 다음 단계로 갈 때는 켜 둔 컨슈머를 `Ctrl+C` 로 끕니다.

명령은 모두 **내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다. 아직 서버에 안 들어갔으면 [접속 가이드](../../docs/CONNECT.md) 부터. 단계마다 **할 일 → 명령 → 나와야 할 화면(예시) → 확인** 순서이고, 명령 아래 **명령 풀이** 표(조각마다 뜻 · 이렇게 치는 이유)가 있습니다. 화면의 오프셋 · ID · 시각은 사람마다 다릅니다.

> **처음이거나 서버가 새것이면** — 내 서버에서 아래 세 줄로 자바 · 카프카 · 브로커 · 2회차 코드를 갖춘 뒤 실습 10 을 시작합니다([solutions/ready-2.sh](../../solutions/ready-2.sh) · 이미 있는 것은 건너뜀).
>
> ```bash
> curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/ready-2.sh
> bash ready-2.sh
> source ~/.bashrc
> ```

### ① 다 내려놓고 다시 나누기

키 셋을 넣고 한 그룹에 A, 이어서 B 를 켭니다. B 가 들어올 때 A 가 무엇을 내놓나 봅니다.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic rb --partitions 3
printf "kang:a\nhan:b\nkim:c\n" | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic rb \
  --reader-config ~/key.properties                                    # 탭 ③
java -cp "$HOME/kafka/libs/*" ~/code/RebalanceDemo.java A eager     # 탭 ①
java -cp "$HOME/kafka/libs/*" ~/code/RebalanceDemo.java B eager     # 탭 ② · 켜고 탭 ① 을 봄
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `printf "kang:a\nhan:b\nkim:c\n" \| …` | 키 셋(kang · han · kim)에 값 a · b · c 를 붙여 보냅니다. `~/key.properties` 가 `키:값` 으로 나눠 키를 붙이게 하고, 1회차에서 본 대로 kang → 0 · han → 1 · kim → 2 파티션에 하나씩 갑니다. |
| `RebalanceDemo.java A eager` | 그룹 `rb-eager` 에 이름 A 로 들어가 `rb` 를 읽습니다. 파티션을 내놓을 때(revoked) · 받을 때(assigned) · 뺏겼을 때(lost) 리밸런스 리스너가 한 줄씩 찍고, `now` 는 그 뒤 지금 가진 파티션입니다. `eager` = RangeAssignor(다 내려놓고 다시 나누는 방식). |
| `B eager` | 같은 그룹에 둘째 컨슈머 B 가 들어옵니다. 들어오는 것이 리밸런스를 일으킵니다. |

나와야 할 화면 (예시)

```text
[A] assigned [rb-0, rb-1, rb-2] -> now [rb-0, rb-1, rb-2]
[A] revoked  [rb-0, rb-1, rb-2] -> now []          ← B 가 들어오자 셋 다 내려놓음
[A] assigned [rb-0, rb-1] -> now [rb-0, rb-1]
[B] assigned [rb-2] -> now [rb-2]                       (탭 ②)
```

**확인** — A 의 now [] 줄이 보이면 됩니다. 다 내려놓는 방식(eager)은 한 명이 들어와도 모두가 잠깐 아무 파티션도 없습니다.

**막히면** — B 를 켜고 탭 ① 에 줄이 나오기까지 몇 초 · 키 줄이 안 들어가면 ~/key.properties 는 실습 0 이 만듦.

### ② 옮길 것만 옮기기

둘 다 Ctrl+C 로 끄고, 옮길 것만 옮기는 방식(coop)으로 A → B 를 다시 켭니다.

```bash
java -cp "$HOME/kafka/libs/*" ~/code/RebalanceDemo.java A coop      # 탭 ① · Ctrl+C 로 끈 뒤
java -cp "$HOME/kafka/libs/*" ~/code/RebalanceDemo.java B coop      # 탭 ② · Ctrl+C 로 끈 뒤
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `RebalanceDemo.java A coop` | 그룹 `rb-coop` · CooperativeStickyAssignor. 리밸런스를 두 번에 나눠, 첫 번에 옮길 파티션만 내놓고 둘째 번에 새 주인이 받습니다 — 그래서 A 에 `assigned []` 가 두 번. |
| `Ctrl+C` | 끄면 프로그램이 close() 로 그룹에서 바로 나갑니다. kill -9 처럼 죽으면 브로커가 45초(session.timeout.ms) 동안 기다린 뒤에 다시 나눕니다. |

나와야 할 화면 (예시)

```text
[A] assigned [rb-0, rb-1, rb-2] -> now [rb-0, rb-1, rb-2]
[A] revoked  [rb-2] -> now [rb-0, rb-1]            ← 옮길 rb-2 하나만 내놓음
[A] assigned [] -> now [rb-0, rb-1]                 ← 새로 받은 것 없음 (두 번 나옴)
[B] assigned [rb-2] -> now [rb-2]                       (탭 ②)
```

**확인** — A 가 rb-2 만 내놓고 now 가 비지 않으면 됩니다. 옮길 것만 옮기는 방식(cooperative)은 나머지 파티션을 계속 읽습니다.

**막히면** — A 가 처음에 a b c 세 건을 또 읽는 것은 정상 — 그룹이 새것이라 처음부터.

### ③ 새 프로토콜로 나누기

다시 둘 다 끄고 새 프로토콜(new)로 켭니다. 그룹이 나눈 방식을 탭 ③ 에서 봅니다.

```bash
java -cp "$HOME/kafka/libs/*" ~/code/RebalanceDemo.java A new       # 탭 ① · Ctrl+C 로 끈 뒤
java -cp "$HOME/kafka/libs/*" ~/code/RebalanceDemo.java B new       # 탭 ② · Ctrl+C 로 끈 뒤
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group rb-new --state     # 탭 ③
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `RebalanceDemo.java A new` | 그룹 `rb-new` · `group.protocol=consumer`(4.0 에 정식 · 클라이언트 기본은 아직 classic). 나누는 계산을 컨슈머가 아니라 브로커(그룹 코디네이터)가 하고, 옮길 것만 옮깁니다. |
| `--describe --group rb-new --state` | 그룹의 코디네이터 · 나누는 방식(ASSIGNMENT-STRATEGY) · 상태 · 멤버 수를 한 줄로 봅니다. 새 프로토콜은 브로커 설정 `group.consumer.assignors` 의 첫째인 uniform. |

나와야 할 화면 (예시)

```text
[A] revoked  [rb-2] -> now [rb-0, rb-1]            ← 이것도 옮길 것만
[B] assigned [] -> now []   ·   [B] assigned [rb-2] -> now [rb-2]          (탭 ②)
GROUP    COORDINATOR (ID)        ASSIGNMENT-STRATEGY  STATE    #MEMBERS
rb-new   localhost:9092  (1)     uniform              Stable   2
```

**확인** — ASSIGNMENT-STRATEGY 가 uniform 이면 됩니다. 새 프로토콜은 컨슈머가 아니라 브로커가 나누고, 옮길 것만 옮깁니다.

### ④ 처리가 느리면 쫓겨난다

둘 다 끄고 새 세 건을 넣은 뒤, 한 건에 4초 걸리는 A 하나만 eager 로 켭니다.

```bash
printf "kang:d\nhan:e\nkim:f\n" | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic rb \
  --reader-config ~/key.properties                                    # 탭 ③
java -cp "$HOME/kafka/libs/*" ~/code/RebalanceDemo.java A eager 4   # 탭 ① · 30초 보고 Ctrl+C
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `RebalanceDemo.java A eager 4` | 한 건 처리에 4초 걸리는 컨슈머. 이때 프로그램이 `max.poll.interval.ms` 를 10초로 줄여 둡니다(기본 5분). 한 번에 받은 3건을 처리하는 12초 동안 poll() 을 못 불러서, 그룹이 이 컨슈머를 죽은 것으로 보고 뺍니다. |
| `commit failed` | 그룹에서 빠진 뒤의 커밋은 브로커가 거절합니다(CommitFailedException). 커밋을 못 했으니 다시 들어와 같은 3건을 또 받습니다 — 끝없이. |

나와야 할 화면 (예시)

```text
[A] assigned [rb-0, rb-1, rb-2] -> now [rb-0, rb-1, rb-2]
[A] rb-1 offset=1 value=e   ·   [A] rb-0 offset=1 value=d   ·   [A] rb-2 offset=1 value=f   ← 한 건에 4초
[A] commit failed - CommitFailedException          ← 12초 만에 끝냈지만 이미 그룹에서 빠짐
[A] lost     [rb-0, rb-1, rb-2] -> now []           ← 뺏긴 것으로 처리 (커밋 못 함)
[A] assigned [rb-0, rb-1, rb-2] …  [A] rb-1 offset=1 value=e  …  같은 세 건을 또 — 끝없이
```

**확인** — commit failed 와 같은 세 건이 다시 나오면 됩니다. 처리가 너무 오래 걸려 그룹에서 빠지고, 커밋이 거절돼 같은 묶음을 또 받습니다.

**막히면** — 30초쯤 보고 Ctrl+C · 처음 세 건이 안 오면 탭 ③ 의 printf 를 쳤는지 · 방식은 eager(지금 클라이언트 기본).

[← 실습 9](../09-transaction/README.md) · [전체 한 장으로 보기 — HANDS_ON_2.md](../../HANDS_ON_2.md) · [실습 11 →](../11-dlq/README.md)
