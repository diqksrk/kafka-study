# 실습 가이드 — 카프카 스터디 2회차

메시지가 누락되거나 중복되는 지점을 직접 만들어 봅니다. 브로커를 잠깐 끄고, 컨슈머를 일부러 죽이고, 트랜잭션을 어보트하고, 리밸런스를 일으키고, 실패한 레코드를 DLQ 로 옮깁니다. 실습 번호는 1회차(1 ~ 6)에 이어 7 ~ 12 입니다.

| 실습 | 하는 일 |
|---|---|
| 0. 준비 | 압축 풀기, 내 서버로 들어가기, 준비 스크립트 한 줄(자바 · 카프카 · 브로커 · 2회차 코드) |
| 7. 브로커가 잠깐 죽어도 | 1초에 한 건 보내기 · 브로커 15초 끄고 켜기 · 다 들어갔나 · 타임아웃을 줄이면 · 멱등성의 흔적 |
| 8. 죽으면 중복, 또는 누락 | 자동 커밋 · 처리 뒤 커밋 · 처리 전 커밋 — 4 에서 죽고 다시 켜기 |
| 9. 어보트된 레코드는 누가 읽나 | 트랜잭션으로 보내기 · 기본 vs read_committed · 열린 트랜잭션 |
| 10. 리밸런스를 눈으로 | eager 리밸런스 · cooperative 리밸런스 · 새 그룹 프로토콜 · 처리가 느리면 |
| 11. 실패한 레코드를 DLQ 로 | 세 번 해 보고 DLQ 로 · DLQ 에 남은 것 · 고쳐서 재처리(redrive) |
| 12. 장애 찾기 | 랙이 줄지 않아요 · read_committed 가 멈췄어요 · (먼저 끝났으면) 다시 켜면 한동안 안 와요 |

## 실습 0. 준비

1:1 메시지로 **`kafka-study.zip`** 을 받아 **다운로드 폴더**에 저장합니다. 안에 내 서버의 열쇠(`key.pem`)와 주소 파일(`ssh_config`)이 들어 있습니다. 1회차 압축과 서버가 다를 수 있으니 2회차 압축을 새로 풉니다. 명령은 누구나 같습니다.

이 문서와 실습 가이드 PDF · 자바 코드는 공개 저장소 <https://github.com/diqksrk/kafka-study> 에도 있습니다. 열쇠와 주소 파일은 저장소에 없고 압축에만 있습니다.

### ① 압축 풀고 내 서버로

내 PC 에 맞는 것 하나만 합니다.

**Windows** — PowerShell 에서 한 줄씩 (셋째 줄은 `too open` 이 나올 때만):

```powershell
Expand-Archive "$HOME\Downloads\kafka-study.zip" -DestinationPath $HOME -Force
ssh -F $HOME/kafka-study/ssh_config kafka                    # 내 서버로 들어감
icacls $HOME\kafka-study\key.pem /inheritance:r /grant:r "$($env:USERNAME):(R)"   # too open 일 때만
```

**Mac** — 터미널에서 한 줄씩:

```bash
unzip -o ~/Downloads/kafka-study.zip -d ~
chmod 600 ~/kafka-study/key.pem
ssh -F $HOME/kafka-study/ssh_config kafka
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `Expand-Archive … -DestinationPath $HOME` | 받은 zip 을 내 홈 폴더에 풉니다(`-Force` = 이미 있으면 덮어씀). 명령이 모두 `$HOME\kafka-study\…` 경로를 써서, 다른 곳에 풀면 ssh 가 설정 파일과 키를 못 찾습니다. |
| `ssh -F <파일> kafka` | 접속 설정 파일(`ssh_config`)을 읽어 그 안의 kafka, 곧 내 서버로 들어갑니다. 주소 · 사용자(ec2-user) · 키 파일이 그 파일에 적혀 있어서 주소를 손으로 칠 일이 없습니다. |
| `icacls … /grant:r` | 키 파일 권한을 '나만 읽기' 로 줄입니다. ssh 는 남도 읽을 수 있는 키 파일을 위험하다고 보고 쓰지 않으므로, too open 이 나올 때만 칩니다. |
| `#` | 주석입니다. PowerShell 은 `#` 뒤를 무시하므로 안내 글까지 같이 붙여 넣어도 됩니다. |
| `unzip -o … -d ~` | 받은 zip 을 홈(`~`)에 풉니다 — 명령이 모두 `~/kafka-study/…` 경로를 씁니다. `-o` 는 같은 이름의 파일이 있으면 묻지 않고 덮어써서, 두 번 풀어도 중간에 멈추지 않습니다. |
| `chmod 600` | 키 파일을 나만 읽고 쓰게 합니다(600). 압축에서 풀린 키는 남도 읽을 수 있는 권한이라 ssh 가 UNPROTECTED 라며 거절하므로 ssh 보다 먼저 칩니다. |
| `zsh 와 #` | Mac 기본 셸(zsh)은 내 PC 터미널에서 `#` 를 주석으로 읽지 않습니다. 그래서 이 단계 명령에는 `#` 설명을 붙이지 않았습니다 — 서버 안(bash)에서는 `#` 가 주석입니다. |

나와야 할 화면 (예시)

```text
PS> ssh -F $HOME/kafka-study/ssh_config kafka
Warning: Permanently added '…' (ED25519) to the list of known hosts.
   ~\_  ####_        Amazon Linux 2023
[ec2-user@user1 ~]$                ← 내 아이디가 보이는 프롬프트
```

**확인** — 프롬프트가 [ec2-user@내 아이디 ~]$ 로 바뀌면 됩니다. 오늘 명령은 모두 이 서버 안에서 칩니다.

**막히면** — Windows: Permissions … too open 이면 icacls 줄을 치고 다시 ssh · Connection timed out 이면 회사 네트워크인지 확인. Mac: Safari 가 압축을 이미 풀었으면 unzip 대신 mv ~/Downloads/kafka-study ~ · UNPROTECTED 면 chmod 줄부터.

### ② 접속하고 준비 한 줄

내 서버에서 준비 스크립트를 받아 돌립니다. 자바 · 카프카 · 브로커 · 2회차 코드를 한 번에 갖춥니다.

```bash
hostname                                                      # 내 아이디
curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/ready-2.sh
bash ready-2.sh                       # 빈 서버면 1 ~ 2분 · 1회차에 쓰던 서버면 몇 초
source ~/.bashrc
kafka-topics.sh --bootstrap-server localhost:9092 --list     # 설치 확인 — 실습 7 전에 한 번
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `curl -fsSLO <주소>` | 파일을 받아 같은 이름으로 저장합니다. `-f` 는 404 같은 실패면 오류 페이지를 저장하지 않고 멈추고, `-sS` 는 진행 막대를 숨기되 오류는 보이고, `-L` 은 주소가 옮겨졌으면 따라갑니다. |
| `bash ready-2.sh` | 받은 스크립트를 돌립니다. 이미 있는 것(자바 · 카프카 · 포맷 · 켜진 브로커)은 건너뛰므로 몇 번을 돌려도 설치 · 브로커까지는 같은 출발점이 됩니다. |
| `source ~/.bashrc` | 스크립트가 `~/.bashrc` 에 더한 PATH(`~/kafka/bin`)를 지금 탭에 읽어 들입니다. 새로 여는 탭은 저절로 읽습니다. |
| `kafka-topics.sh … --list` | 브로커에 있는 토픽 이름을 모두 봅니다. 여기서는 실습 7 에 들어가기 전에 '카프카가 깔렸고(명령을 찾음) 브로커가 localhost:9092 에서 답하는지' 를 눈으로 확인하는 용도 — 에러 없이 프롬프트로 돌아오면 됩니다. 빈 서버면 아무것도 안 나오고, 1회차에 쓰던 서버면 그때 만든 토픽과 `__consumer_offsets`(커밋된 오프셋을 담는 내부 토픽)가 보입니다. `command not found` 면 PATH 를 아직 안 읽은 것(source ~/.bashrc), 브로커가 꺼져 있으면 `Connection to node -1 … could not be established` 를 1분쯤 되풀이하다 `Timed out waiting for a node assignment` 로 끝납니다. |

나와야 할 화면 (예시)

```text
user1
openjdk version "21.0.13.1" 2026-11-17 LTS            ← == Java 21 아래 · == 줄이 단계마다
   브로커가 localhost:9092 에서 기다립니다            ← == 브로커 켜기 아래
   CommitDemo.java DlqConsumer.java RebalanceDemo.java TickProducer.java TxDemo.java
[ec2-user@user1 ~]$ kafka-topics.sh … --list   ← 빈 서버면 아무것도 안 나오고 프롬프트로
```

**확인** — '브로커가 … 기다립니다' · 자바 파일 다섯 · 마지막 --list 가 에러 없이 프롬프트로 돌아오면 카프카 준비 끝입니다.

**막히면** — curl: (22) 면 주소 오타 · not found 면 source ~/.bashrc · 1분 뒤 Timed out 이면 브로커 안 뜸 → ~/kafka/logs/server.log.

- 터미널은 Windows 는 **Windows Terminal + PowerShell**, Mac 은 기본 **터미널**입니다. 새 탭은 Windows `Ctrl+Shift+T`, Mac `Cmd+T` 이고, 새 탭마다 `ssh -F $HOME/kafka-study/ssh_config kafka` (Windows 는 `ssh -F $HOME\kafka-study\ssh_config kafka`) 로 내 서버에 들어갑니다.
- 실습 0 의 ① 만 내 PC 에서 치고, **나머지 명령은 모두 내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다.
- 자바 프로그램은 빌드 없이 `java -cp "$HOME/kafka/libs/*" ~/code/<이름>.java` 로 바로 돌립니다. 첫 줄이 나오기까지 몇 초는 컴파일 시간입니다. 프로그램 소스는 저장소 [code/](code) 에 있습니다.
- 줄 끝이 `\` 인 명령은 다음 줄과 이어지는 한 명령입니다. 두 줄을 한꺼번에 복사해 붙여 넣습니다. `#` 뒤는 설명이라 같이 붙여 넣어도 됩니다(서버 안 · Windows PowerShell). Mac 터미널(내 PC)은 기본 셸 zsh 가 `#` 를 주석으로 읽지 않아서, 실습 0 ① 의 Mac 명령에는 `#` 설명을 붙이지 않았습니다.
- 켜 둔 프로듀서 · 컨슈머는 `Ctrl+C` 로 끕니다. 프롬프트가 다시 보이면 꺼진 것입니다.
- 콘솔 컨슈머를 켤 때마다 맨 위에 `The consumer rebalance protocol (KIP-848) is production-ready! …` 한 줄이 나옵니다. 새 기능 안내문이라 그대로 두면 됩니다.

**읽는 법** — 단계마다 **할 일 → 명령 → 나와야 할 화면 → 확인** 순서입니다. 명령 바로 아래 **명령 풀이** 표가 있습니다 — 조각마다 뜻 · 이렇게 치는 이유 · 빼거나 바꾸면 생기는 일. 실습 12 는 원인을 직접 찾는 실습이라 풀이를 싣지 않고, 대신 장애마다 바로 아래에 **정답**(원인 · 단서 · 고치기)이 있습니다. 나와야 할 화면은 예시라서 오프셋 · ID · 시각은 사람마다 다릅니다(서버 시각은 UTC). 화면 예시에서 ' · ' 로 이은 것은 여러 줄을 한 줄로 줄여 적은 것입니다.

---

## 실습 7. 브로커가 잠깐 죽어도 — 프로듀서의 재시도

터미널 탭을 **둘** 씁니다. 탭 ① 에 1초에 한 건씩 보내는 프로듀서를 켜 두고, 탭 ② 에서 브로커를 잠깐 껐다 켭니다. 기본 설정이면 프로듀서가 저절로 기다렸다 보내는 것, 타임아웃(max.block.ms)을 줄이면 실패가 콜백으로 오는 것을 봅니다. 명령 줄 끝의 `# 탭 ①` 을 보고 그 탭에서 칩니다.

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

---

## 실습 8. 죽으면 중복, 또는 누락 — 오프셋 커밋 시점

같은 여섯 건을 오프셋 커밋 방식 셋(자동 · 처리 뒤 · 처리 전)으로 처리하다 일부러 죽이고, 다시 켰을 때 중복 처리되는 값과 누락되는 값을 셉니다. 프로그램은 값 하나를 '처리' 할 때마다 `~/done-<방식>.txt` 에 한 줄씩 적습니다.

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

---

## 실습 9. 어보트된 레코드는 누가 읽나 — 트랜잭션

트랜잭션으로 보낸 레코드를 기본 설정과 `read_committed` 로 읽어 비교하고, 트랜잭션을 열어 둔 채일 때 `read_committed` 컨슈머가 어떻게 기다리는지 봅니다. ③ 은 탭을 **셋** 씁니다.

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

---

## 실습 10. 리밸런스를 눈으로

탭 **셋**을 씁니다 — 탭 ① A · 탭 ② B(같은 그룹의 컨슈머 둘) · 탭 ③ 명령. eager · cooperative(coop) 리밸런스와 새 그룹 프로토콜(new)로 B 가 들어올 때 A 가 어떤 파티션을 반납(revoke)하는지 보고, 마지막에 처리가 느리면 그룹에서 제외되는 것을 봅니다. 다음 단계로 갈 때는 켜 둔 컨슈머를 `Ctrl+C` 로 끕니다.

### ① eager 리밸런스

키 셋을 넣고 한 그룹에 A, 이어서 B 를 켭니다. B 가 들어올 때 A 가 무엇을 반납(revoke)하나 봅니다.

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
| `RebalanceDemo.java A eager` | 그룹 `rb-eager` 에 이름 A 로 들어가 `rb` 를 읽습니다. 파티션을 반납할 때(revoked) · 할당받을 때(assigned) · 반납 없이 잃었을 때(lost) 리밸런스 리스너가 한 줄씩 찍고, `now` 는 그 뒤 지금 할당된 파티션입니다. `eager` = RangeAssignor(eager 리밸런스 — 모두 반납하고 다시 할당). |
| `B eager` | 같은 그룹에 둘째 컨슈머 B 가 들어옵니다. 들어오는 것이 리밸런스를 일으킵니다. |

나와야 할 화면 (예시)

```text
[A] assigned [rb-0, rb-1, rb-2] -> now [rb-0, rb-1, rb-2]
[A] revoked  [rb-0, rb-1, rb-2] -> now []          ← B 가 들어오자 셋 다 반납
[A] assigned [rb-0, rb-1] -> now [rb-0, rb-1]
[B] assigned [rb-2] -> now [rb-2]                       (탭 ②)
```

**확인** — A 의 now [] 줄이 보이면 됩니다. eager 리밸런스는 한 명만 들어와도 모두 반납해, 잠깐 아무 파티션도 없습니다.

**막히면** — B 를 켜고 탭 ① 에 줄이 나오기까지 몇 초 · 키 줄이 안 들어가면 ~/key.properties 는 실습 0 이 만듦.

### ② cooperative 리밸런스

둘 다 Ctrl+C 로 끄고, cooperative 리밸런스(coop)로 A → B 를 다시 켭니다.

```bash
java -cp "$HOME/kafka/libs/*" ~/code/RebalanceDemo.java A coop      # 탭 ① · Ctrl+C 로 끈 뒤
java -cp "$HOME/kafka/libs/*" ~/code/RebalanceDemo.java B coop      # 탭 ② · Ctrl+C 로 끈 뒤
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `RebalanceDemo.java A coop` | 그룹 `rb-coop` · CooperativeStickyAssignor. 리밸런스를 두 번에 나눠(cooperative 리밸런스), 첫 번에 옮길 파티션만 반납하고 둘째 번에 다른 컨슈머가 할당받습니다 — 그래서 A 에 `assigned []` 가 두 번. |
| `Ctrl+C` | 끄면 프로그램이 close() 로 그룹에서 바로 나갑니다(LeaveGroup). kill -9 처럼 죽으면 브로커가 45초(session.timeout.ms) 동안 기다린 뒤에 리밸런스합니다. |

나와야 할 화면 (예시)

```text
[A] assigned [rb-0, rb-1, rb-2] -> now [rb-0, rb-1, rb-2]
[A] revoked  [rb-2] -> now [rb-0, rb-1]            ← 옮길 rb-2 하나만 반납
[A] assigned [] -> now [rb-0, rb-1]                 ← 새로 받은 것 없음 (두 번 나옴)
[B] assigned [rb-2] -> now [rb-2]                       (탭 ②)
```

**확인** — A 가 rb-2 만 반납하고 now 가 비지 않으면 됩니다. cooperative 리밸런스는 옮길 파티션만 반납하고 나머지는 계속 읽습니다.

**막히면** — A 가 처음에 a b c 세 건을 또 읽는 것은 정상 — 그룹이 새것이라 처음부터.

### ③ 새 그룹 프로토콜로

다시 둘 다 끄고 새 그룹 프로토콜(new)로 켭니다. 그룹의 파티션 할당 전략을 탭 ③ 에서 봅니다.

```bash
java -cp "$HOME/kafka/libs/*" ~/code/RebalanceDemo.java A new       # 탭 ① · Ctrl+C 로 끈 뒤
java -cp "$HOME/kafka/libs/*" ~/code/RebalanceDemo.java B new       # 탭 ② · Ctrl+C 로 끈 뒤
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group rb-new --state     # 탭 ③
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `RebalanceDemo.java A new` | 그룹 `rb-new` · `group.protocol=consumer`(4.0 에 정식 · 클라이언트 기본은 아직 classic). 파티션 할당 계산을 컨슈머가 아니라 브로커(그룹 코디네이터)가 하고, 옮길 파티션만 옮깁니다. |
| `--describe --group rb-new --state` | 그룹의 코디네이터 · 파티션 할당 전략(ASSIGNMENT-STRATEGY) · 상태 · 멤버 수를 한 줄로 봅니다. 새 그룹 프로토콜은 브로커 설정 `group.consumer.assignors` 의 첫째인 uniform. |

나와야 할 화면 (예시)

```text
[A] revoked  [rb-2] -> now [rb-0, rb-1]            ← 이것도 rb-2 만 반납
[B] assigned [] -> now []   ·   [B] assigned [rb-2] -> now [rb-2]          (탭 ②)
GROUP    COORDINATOR (ID)        ASSIGNMENT-STRATEGY  STATE    #MEMBERS
rb-new   localhost:9092  (1)     uniform              Stable   2
```

**확인** — ASSIGNMENT-STRATEGY 가 uniform 이면 됩니다. 새 그룹 프로토콜은 컨슈머가 아니라 브로커가 파티션을 할당하고, 옮길 파티션만 옮깁니다.

### ④ 처리가 느리면 그룹에서 제외된다

둘 다 끄고 새 세 건을 넣은 뒤, 한 건에 4초 걸리는 A 하나만 eager 로 켭니다.

```bash
printf "kang:d\nhan:e\nkim:f\n" | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic rb \
  --reader-config ~/key.properties                                    # 탭 ③
java -cp "$HOME/kafka/libs/*" ~/code/RebalanceDemo.java A eager 4   # 탭 ① · 30초 보고 Ctrl+C
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `RebalanceDemo.java A eager 4` | 한 건 처리에 4초 걸리는 컨슈머. 이때 프로그램이 `max.poll.interval.ms` 를 10초로 줄여 둡니다(기본 5분). 한 번에 받은 3건을 처리하는 12초 동안 poll() 을 못 불러서, 그룹이 이 컨슈머를 죽은 것으로 보고 그룹에서 제외합니다. |
| `commit failed` | 그룹에서 제외된 뒤의 오프셋 커밋은 실패합니다(CommitFailedException). 이 실습은 컨슈머가 이미 그룹에서 나간 걸 알고 있어 커밋을 보내기 전에 스스로 실패시킵니다(모르고 보냈다면 브로커가 거절). 커밋을 못 했으니 다시 들어와 같은 3건을 또 받습니다 — 끝없는 재처리 반복. |

나와야 할 화면 (예시)

```text
[A] assigned [rb-0, rb-1, rb-2] -> now [rb-0, rb-1, rb-2]
[A] rb-1 offset=1 value=e   ·   [A] rb-0 offset=1 value=d   ·   [A] rb-2 offset=1 value=f   ← 한 건에 4초
[A] commit failed - CommitFailedException          ← 12초 만에 끝냈지만 이미 그룹에서 제외됨
[A] lost     [rb-0, rb-1, rb-2] -> now []           ← lost = 반납 없이 잃음 (커밋 못 함)
[A] assigned [rb-0, rb-1, rb-2] …  [A] rb-1 offset=1 value=e  …  같은 세 건을 또 — 끝없이
```

**확인** — commit failed 와 같은 세 건이 다시 나오면 됩니다. 처리가 너무 오래 걸려 그룹에서 제외되고, 오프셋 커밋이 거절돼 같은 poll 배치를 또 받습니다(재처리 반복).

**막히면** — 30초쯤 보고 Ctrl+C · 처음 세 건이 안 오면 탭 ③ 의 printf 를 쳤는지 · 리밸런스는 eager(지금 클라이언트 기본).

---

## 실습 11. 실패한 레코드를 DLQ 로

처리하다 실패한 레코드를 세 번까지 시도하고, 그래도 안 되면 DLQ 토픽 `jobs-dlt` 로 옮기는 프로그램을 돌립니다. DLQ 에 무엇이 남는지 보고, 고친 값으로 재처리(redrive)합니다. 탭 ① 에 처리 프로그램을 켜 두고 탭 ② 에서 칩니다.

### ① 실패하면 DLQ 로

jobs 와 DLQ 토픽 jobs-dlt 를 만들고 세 건을 보낸 뒤, 처리 프로그램을 탭 ① 에 켜 둡니다.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic jobs --partitions 1
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic jobs-dlt --partitions 1   # DLQ
printf "job-1\nbad-2\njob-3\n" | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic jobs
java -cp "$HOME/kafka/libs/*" ~/code/DlqConsumer.java              # 탭 ① · 켜 둔 채 다음 단계
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--create --topic jobs-dlt` | 처리 못 한 레코드를 모아 둘 토픽(DLQ)을 미리 만듭니다. 이름은 Spring Kafka 기본 규칙 `<원래 토픽>-dlt` 를 따랐습니다. 없는 토픽에 보내면 브로커가 기본값(파티션 1)으로 저절로 만들지만, 토픽은 먼저 만듭니다(1회차 실습 6 의 장애 3). |
| `printf "job-1\nbad-2\njob-3\n" \| …` | 세 건을 보냅니다. 처리 프로그램은 값에 bad 가 들어 있으면 실패하게 만들어 두었습니다 — 둘째 건이 '몇 번을 해도 실패하는 레코드'(영구적 실패). |
| `DlqConsumer.java` | 그룹 `jobs-worker` 로 `jobs` 를 한 건씩 처리하고 오프셋을 커밋합니다. 실패하면 1초 간격으로 두 번 더 재시도하고(모두 세 번), 그래도 안 되면 `jobs-dlt` 에 원래 값과 헤더(원래 토픽 · 파티션 · 오프셋 · 에러)를 붙여 보낸 뒤 그 레코드의 오프셋을 커밋하고 다음 건으로 갑니다. |

나와야 할 화면 (예시)

```text
done  job-1
fail  bad-2 (attempt 1) cannot parse 'bad-2'
fail  bad-2 (attempt 2) …   fail  bad-2 (attempt 3) …     ← 1초 간격으로 다시
  ->  jobs-dlt (from offset 1)                  ← 세 번 해도 안 되면 DLQ 로
done  job-3                                     ← 뒤의 레코드는 그대로 처리
```

**확인** — bad-2 가 세 번 실패해 jobs-dlt 로 간 뒤 job-3 이 done 이면 됩니다. 실패한 한 건 때문에 뒤가 멈추지 않았습니다.

**막히면** — 첫 줄까지 몇 초는 컴파일 · 탭 ① 은 끄지 않고 다음 단계는 탭 ② 에서.

### ② DLQ 에 무엇이 남았나

탭 ② 에서 jobs-dlt 를 헤더까지 읽고, 처리 그룹 jobs-worker 가 끝까지 갔는지 봅니다.

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic jobs-dlt --from-beginning \
  --formatter-property print.headers=true                       # 한 건 보이면 Ctrl+C
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group jobs-worker
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--formatter-property print.headers=true` | 값 앞에 헤더를 `이름:값` 으로 같이 찍습니다. DLQ 레코드는 헤더에 '어디서 왜 왔나' 가 들어 있어 이것부터 봅니다. |
| `--describe --group jobs-worker` | 흐름이 블로킹되지 않았는지 봅니다 — 커밋된 오프셋이 LEO(3)까지 갔고 LAG 가 0 이면 실패한 건을 넘어 끝까지 처리한 것. |

나와야 할 화면 (예시)

```text
kafka_dlt-original-topic:jobs,kafka_dlt-original-partition:0,kafka_dlt-original-offset:1,
kafka_dlt-exception-message:cannot parse 'bad-2'      bad-2    ← 실제로는 한 줄 · 헤더 다음에 값
^CProcessed a total of 1 messages
GROUP        TOPIC  PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID …
jobs-worker  jobs   0          3               3               0    consumer-jobs-worker-1-…
```

**확인** — 헤더에 원래 토픽 · 파티션 · 오프셋 · 에러가 있고 LAG 가 0 이면 됩니다. 실패한 것은 따로 남고 흐름은 끝까지 갔습니다.

### ③ 고쳐서 재처리(redrive)

원인을 고쳤다고 치고, DLQ 의 레코드를 고친 값으로 jobs 에 다시 씁니다(redrive). 탭 ① 을 봅니다.

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic jobs-dlt --from-beginning \
  --max-messages 1 | sed 's/bad/fixed/' \
  | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic jobs     # 탭 ②
kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic jobs-dlt
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--max-messages 1` | 한 건만 읽고 저절로 끝납니다. 앞이 끝나야 파이프(`\|`) 뒤의 프로듀서도 입력이 끝나 같이 끝납니다. |
| `sed 's/bad/fixed/'` | 읽은 값의 bad 를 fixed 로 바꿉니다 — '원인을 고친 값' 대신입니다. 실제로는 원인(코드 · 데이터)을 고친 뒤 값은 그대로 재처리(redrive)하는 일이 많습니다. |
| `\| kafka-console-producer.sh --topic jobs` | 고친 값을 원래 토픽에 다시 씁니다(DLQ 재처리 · redrive). DLQ 의 레코드는 지워지지 않고 남아, 누가 언제 재처리했는지는 따로 적어 둡니다. |

나와야 할 화면 (예시)

```text
Processed a total of 1 messages
done  fixed-2                                   ← 탭 ① · redrive 한 것을 처리
jobs-dlt:0:1                                    ← DLQ 의 원본은 그대로 남음
```

**확인** — 탭 ① 에 done fixed-2 가 나오면 됩니다. DLQ 재처리(redrive)는 DLQ 를 읽어 원래 토픽에 다시 쓰는 일이고, DLQ 원본은 남습니다.

**막히면** — 탭 ① 을 껐으면 다시 켜면 처리함 · 끝나면 탭 ① 은 Ctrl+C.

---

## 실습 12. 장애 찾기

장애를 띄우고 **원인을 각자 찾습니다.** 보는 순서는 맨 뒤 '멈추거나 중복될 때 보는 순서' 에 있습니다. 원인을 한 줄로 말할 수 있으면 성공이고, 고치기까지 해 보면 더 좋습니다. 장애 3 은 1 · 2 를 먼저 끝냈을 때 해 봅니다. 장애마다 바로 뒤에 **정답**이 있습니다 — 먼저 직접 찾아 본 뒤에 보세요.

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

---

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

## 끝나고

켜 둔 프로그램을 `Ctrl+C` 로 다 끄고, 내 서버에서 브로커를 끄고 나옵니다.

```bash
kafka-server-stop.sh
exit
```

서버는 스터디가 끝나면 지워집니다. 서버가 지워지면 열쇠도 쓸모가 없으니 내 PC 의 `kafka-study` 폴더와 다운로드 폴더의 `kafka-study.zip` 을 지웁니다. 열쇠 파일(`key.pem`)은 남에게 보내지 않습니다.

- Windows — `Remove-Item -Recurse -Force $HOME\kafka-study, $HOME\Downloads\kafka-study.zip`
- Mac — `rm -rf ~/kafka-study ~/Downloads/kafka-study.zip`
