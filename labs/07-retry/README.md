# 실습 7. 브로커가 잠깐 죽어도 — 프로듀서의 재시도

터미널 탭을 **둘** 씁니다. 탭 ① 에 1초에 한 건씩 보내는 프로듀서를 켜 두고, 탭 ② 에서 브로커를 잠깐 껐다 켭니다. 기본 설정이면 프로듀서가 저절로 기다렸다 보내는 것, 타임아웃(max.block.ms)을 줄이면 실패가 콜백으로 오는 것을 봅니다. 명령 줄 끝의 `# 탭 ①` 을 보고 그 탭에서 칩니다.

명령은 모두 **내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다. 아직 서버에 안 들어갔으면 [접속 가이드](../../docs/CONNECT.md) 부터. 단계마다 **할 일 → 명령 → 나와야 할 화면(예시) → 확인** 순서이고, 명령 아래 **명령 풀이** 표(조각마다 뜻 · 이렇게 치는 이유)가 있습니다. 화면의 오프셋 · ID · 시각은 사람마다 다릅니다.

> **처음이거나 서버가 새것이면** — 내 서버에서 아래 세 줄로 자바 · 카프카 · 브로커 · 2회차 코드를 갖춘 뒤 실습 7 을 시작합니다([solutions/ready-2.sh](../../solutions/ready-2.sh) · 이미 있는 것은 건너뜀).
>
> ```bash
> curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/ready-2.sh
> bash ready-2.sh
> source ~/.bashrc
> ```

### ① 1초에 한 건씩 보내기

ticks 토픽을 만들고, 1초에 한 건씩 60건을 보내는 프로듀서를 탭 ① 에서 켭니다.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic ticks --partitions 1
java -cp "$HOME/kafka/libs/*" ~/code/TickProducer.java 60                  # 탭 ① · 1초에 한 건 · 60건
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--partitions 1` | 파티션을 하나로 — 60건이 한 줄로 쌓여 오프셋 0 ~ 59 가 그대로 보낸 순서가 됩니다. 몇 건 들어갔는지를 로그 끝 오프셋(LEO) 하나로 셉니다. |
| `java -cp "$HOME/kafka/libs/*" X.java` | 자바 파일 하나를 빌드 없이 바로 실행합니다(단일 파일 실행 · 자바 11 부터). `-cp` 는 클래스를 찾을 곳으로, 카프카 폴더의 `libs` 에 든 `kafka-clients` 같은 라이브러리를 그대로 씁니다. 따옴표가 있어야 셸이 `*` 를 파일 이름으로 풀지 않습니다. |
| `TickProducer.java 60` | 1초에 한 건씩 60건을 `ticks` 에 보내고, 브로커의 ack(응답)가 올 때마다 콜백에서 시각 · ok · 오프셋을 찍습니다. 최종 전송에 실패하면 FAIL 과 예외 이름을 찍습니다. |

나와야 할 화면 (예시)

```text
Created topic ticks.
18:49:24 ok   tick-1 offset=0
18:49:25 ok   tick-2 offset=1
18:49:26 ok   tick-3 offset=2            ← 1초에 한 줄씩 · ok = 브로커의 ack(응답)
```

**확인** — ok 줄이 1초에 하나씩 오르면 됩니다. 켜고 바로(10초쯤 안에) 다음 단계의 탭 ② 로 갑니다.

**막히면** — 첫 줄까지 몇 초 걸리는 것은 정상(자바 파일을 컴파일) · No such file 이면 실습 0 의 ready-2.sh 를 다시.

### ② 브로커를 15초 끄고 켜기

프로듀서가 보내는 동안 탭 ② 에서 브로커를 끄고, 15초 뒤 다시 켭니다. 탭 ① 의 줄을 지켜봅니다.

```bash
kafka-server-stop.sh; sleep 15; \
  kafka-server-start.sh -daemon ~/kafka/config/server.properties     # 탭 ② · 두 줄을 한 번에
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `kafka-server-stop.sh` | 브로커를 끕니다(프로세스에 끄라는 신호 TERM). 꺼지면 프로듀서는 붙을 브로커가 하나도 없습니다. |
| `; sleep 15;` | 앞 명령이 끝나면 15초 기다렸다 다음 명령으로. 꺼진 시간을 사람마다 같게 하려고 한 줄로 칩니다. |
| `kafka-server-start.sh -daemon <설정>` | 같은 설정으로 브로커를 다시 켭니다. `-daemon` 은 백그라운드로 켜고 프롬프트를 바로 돌려줍니다 — 없으면 이 탭이 브로커 로그로 막힙니다. |
| `\` | 줄 끝 역슬래시 = 다음 줄과 한 명령. 두 줄을 한 번에 붙여 넣습니다. |

나와야 할 화면 (예시)

```text
18:49:31 ok   tick-8 offset=7
                                         ← 브로커가 꺼진 동안 줄이 멈춤 (탭 ①)
18:50:14 ok   tick-9 offset=8
18:50:14 ok   tick-10 offset=9
18:50:15 ok   tick-11 offset=10          ← 다시 1초에 한 줄 · FAIL 없음
```

**확인** — 줄이 멈췄다가 다시 이어지고 FAIL 이 없으면 됩니다. 꺼진 동안 프로듀서가 저절로 기다렸다가 보냈습니다.

**막히면** — 줄이 안 멈췄으면 프로듀서가 이미 끝난 뒤 — ① 부터 다시 · 다시 켜지는 데 몇십 초 걸릴 수 있음.

### ③ 다 들어갔나 세기

탭 ① 에 프롬프트가 돌아오면(꺼진 시간만큼 늦어 1분 반쯤) 몇 건이 들어갔는지 셉니다.

```bash
kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic ticks                        # 탭 ②
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `kafka-get-offsets.sh --topic ticks` | 파티션마다 로그 끝 오프셋(LEO · 다음 레코드가 받을 오프셋)을 `토픽:파티션:LEO` 로 찍습니다. 파티션이 하나라 LEO = 들어간 건수입니다. |

나와야 할 화면 (예시)

```text
ticks:0:60
```

**확인** — 60 이면 보낸 60건이 모두 들어갔습니다. 브로커가 잠깐 죽어도 기본 설정이면 누락되지 않고, 늦게 들어갈 뿐입니다.

### ④ 타임아웃을 줄이면

send() 의 타임아웃(max.block.ms)을 60초에서 5초로 줄여 ① ② 를 그대로 다시 합니다.

```bash
java -cp "$HOME/kafka/libs/*" ~/code/TickProducer.java 60 max.block.ms=5000      # 탭 ①
kafka-server-stop.sh; sleep 15; \
  kafka-server-start.sh -daemon ~/kafka/config/server.properties     # 탭 ② · ② 와 같은 줄
kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic ticks            # 탭 ② · 끝나면
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `max.block.ms=5000` | 프로듀서 설정 `max.block.ms`(기본 60000 = 60초)를 5초로. send() 가 레코드를 버퍼에 넣기 전에 블로킹되는 최대 시간입니다 — 브로커가 하나도 안 보이면 send() 는 메타데이터를 다시 받으려고 이만큼 기다리고, 넘으면 그 레코드는 FAIL. |
| `FAIL … TimeoutException` | 시간을 넘긴 레코드는 예외가 콜백으로 옵니다. 콜백에서 실패를 보고 재전송하거나 따로 적지 않으면 그 레코드는 어디에도 안 남고 누락됩니다. |

나와야 할 화면 (예시)

```text
18:51:39 FAIL tick-9 TimeoutException     ← tick-8 offset=67 까지 ok 뒤
18:51:45 FAIL tick-10 TimeoutException   ← 꺼진 동안 6초쯤마다 하나 · … tick-14 까지
18:52:15 ok   tick-15 offset=68           ← 브로커가 돌아온 뒤부터 다시
ticks:0:114                              ← 60 + 54 · FAIL 6건은 어디에도 없음
```

**확인** — FAIL 줄이 생기고, LEO 가 60 보다 덜 늘면 됩니다. FAIL 을 받은 레코드는 재전송하지 않으면 그대로 누락됩니다.

**막히면** — FAIL 이 없으면 탭 ② 를 늦게 쳐서 프로듀서가 먼저 끝난 것 · 다시 해도 됨.

### ⑤ 멱등성의 흔적 보기

ticks 파티션의 .log 파일에서, 프로듀서가 레코드 배치마다 붙인 producerId 와 시퀀스 번호를 봅니다.

```bash
kafka-dump-log.sh --files ~/kafka-data/ticks-0/00000000000000000000.log | grep -m2 producerId
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `kafka-dump-log.sh --files <.log>` | 파티션 폴더의 세그먼트 파일을 사람이 읽는 글로 풉니다. 레코드 배치(batch)마다 한 줄이고 `producerId` · `baseSequence` 가 그 줄에 있습니다. |
| `grep -m2 producerId` | `producerId` 가 든 줄을 앞에서 둘만(`-m2`) 남깁니다. 배치 하나가 한 줄이라 앞의 두 배치를 봅니다. |
| `producerId · baseSequence` | 멱등 프로듀서는 브로커에게 받은 ID(producerId)와, 파티션마다 0 부터 세는 시퀀스 번호를 배치마다 붙입니다. 브로커는 이미 받은 시퀀스 번호면 중복으로 보고 다시 쓰지 않습니다. 멱등성이 꺼진 프로듀서면 `producerId: -1`. |

나와야 할 화면 (예시)

```text
baseOffset: 0 lastOffset: 0 count: 1 baseSequence: 0 lastSequence: 0 producerId: 10 producerEpoch: 0 …
baseOffset: 1 lastOffset: 1 count: 1 baseSequence: 1 lastSequence: 1 producerId: 10 producerEpoch: 0 …
ID(10)는 사람마다 · 시퀀스 번호(baseSequence)가 0 · 1 로 하나씩
```

**확인** — producerId 가 같고 baseSequence 가 0 · 1 로 늘면 됩니다. 브로커는 같은 프로듀서의 같은 시퀀스 번호가 다시 오면 중복으로 보고 폐기합니다.

[전체 한 장으로 보기 — HANDS_ON_2.md](../../HANDS_ON_2.md) · [실습 8 →](../08-commit/README.md)
