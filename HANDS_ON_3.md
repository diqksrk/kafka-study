# 실습 가이드 — 카프카 스터디 3회차

브로커가 죽어도 클러스터가 어떻게 버티는지 직접 만들어 봅니다. 내 서버 한 대에 컨트롤러 셋 · 브로커 셋, 모두 여섯 노드로 클러스터를 꾸리고, 노드를 끄고 죽이며 리더 · ISR 이 바뀌는 것, 쓰기가 거절되는 때와 데이터를 잃는 때를 보고, 마지막에 장애를 직접 찾습니다. 실습 번호는 2회차(7 ~ 12)에 이어 13 ~ 16 입니다. 파티션이 디스크에 놓인 모양(세그먼트 · 컴팩션)과 새 브로커로 파티션을 옮기는 재배치는 4회차에서 합니다.

| 실습 | 하는 일 |
|---|---|
| 0. 준비 | 압축 풀기, 내 서버로 들어가기, 준비 스크립트 한 줄(자바 · 카프카 · 노드 여섯 설정 · 헬퍼(node-up 같은 실습용 명령)) |
| 13. 노드 여섯으로 클러스터 | 설정 보기 · 포맷 · 컨트롤러 셋 켜고 투표자로 · 브로커 셋 · 액티브 컨트롤러 죽이기 |
| 14. 브로커가 꺼지면 | 복제본 셋 토픽 · 정상 종료 · 다시 켜고 선호 리더 · 강제 종료 |
| 15. 쓰기 거절 · 데이터 잃기 | min.insync.replicas=2 · 둘 끄면 거절 · 리더 없음 · 언클린 선출로 잃기 |
| 16. 장애 찾기 | 주문이 안 들어가요 · 읽기가 멈췄어요 |

## 실습 0. 준비

1:1 메시지로 **`kafka-study.zip`** 을 받아 **다운로드 폴더**에 저장합니다. 안에 내 서버의 키 파일(`key.pem`)과 접속 설정 파일(`ssh_config`)이 들어 있습니다. 서버는 1 · 2회차와 같고 주소(IP)만 바뀌어서 3회차 압축을 새로 풉니다. 명령은 누구나 같습니다.

이 문서와 실습 가이드 PDF · 스크립트는 공개 저장소 <https://github.com/diqksrk/kafka-study> 에도 있습니다. 키 파일과 접속 설정 파일은 저장소에 없고 압축에만 있습니다.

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
| `ssh -F <파일> kafka` | 접속 설정 파일(`ssh_config`)을 읽어 그 안의 kafka, 곧 내 서버로 들어갑니다. 주소 · 사용자(ec2-user) · 키 파일이 그 파일에 적혀 있어서 주소를 직접 칠 일이 없습니다. |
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

준비 스크립트로 1 · 2회차 브로커를 끄고, 노드 설정과 헬퍼(node-up 같은 실습용 명령)를 받습니다.

```bash
hostname                                                      # 내 아이디
curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/ready-3.sh
bash ready-3.sh                # 1 · 2회차에 쓰던 서버면 몇 초 · 빈 서버면 1 ~ 2분
source ~/.bashrc
nodes                          # 노드 여섯 — 지금은 모두 off 가 맞음
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `curl -fsSLO <주소>` | 파일을 받아 같은 이름으로 저장합니다. `-f` 는 404 같은 실패면 오류 페이지를 저장하지 않고 멈추고, `-sS` 는 진행 막대를 숨기되 오류는 보이고, `-L` 은 주소가 옮겨졌으면 따라갑니다. |
| `bash ready-3.sh` | 자바 · 카프카가 없으면 설치하고, 1 · 2회차의 브로커 하나가 켜져 있으면 끕니다(오늘 노드가 같은 포트 9092 · 9093 을 씀 · 그때 데이터는 그대로). 그리고 `~/cluster` 에 노드 여섯의 설정 파일 · 헬퍼(`nodes.sh`)를, 홈에 장애 스크립트(`fault-3.sh`)를 둡니다. 노드를 포맷하고 켜지는 않습니다 — 실습 13 에서 직접. 여러 번 돌려도 이미 포맷한 노드의 데이터는 건드리지 않습니다. |
| `source ~/.bashrc` | 스크립트가 `~/.bashrc` 에 더한 두 줄(카프카 명령 PATH · 헬퍼 읽기)을 지금 탭에 읽어 들입니다. 새로 여는 탭은 저절로 읽습니다. |
| `nodes` | 헬퍼 하나 — 노드 여섯(c1 ~ c3 · b1 ~ b3)의 프로세스가 있는지 on / off 로 한 줄에 찍습니다. 오늘 내내 '누가 꺼져 있나' 를 볼 때 씁니다. |

나와야 할 화면 (예시)

```text
user1
== 1 · 2회차 브로커 끄기 (포트 9092 · 9093 비우기)   ·   껐습니다 (데이터 ~/kafka-data 는 그대로 · …)
   b1.properties b2.properties b3.properties c1.properties c2.properties c3.properties
c1:off  c2:off  c3:off  b1:off  b2:off  b3:off        ← 켜기는 실습 13 에서
```

**확인** — 설정 파일 여섯이 보이고 nodes 가 여섯 다 off 면 준비 끝입니다. 노드는 실습 13 에서 직접 포맷하고 켭니다.

**막히면** — curl: (22) 면 주소 오타 · nodes: command not found 면 source ~/.bashrc · 빈 서버면 '켜져 있지 않음' 이 맞음.

- 터미널은 Windows 는 **Windows Terminal + PowerShell**, Mac 은 기본 **터미널**입니다. 새 탭은 Windows `Ctrl+Shift+T`, Mac `Cmd+T` 이고, 새 탭마다 `ssh -F $HOME/kafka-study/ssh_config kafka` (Windows 는 `ssh -F $HOME\kafka-study\ssh_config kafka`) 로 내 서버에 들어갑니다.
- 실습 0 의 ① 만 내 PC 에서 치고, **나머지 명령은 모두 내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다.
- 노드는 여섯입니다 — 컨트롤러 `c1` ~ `c3`(node.id 101 ~ 103 · 포트 9191 ~ 9193)와 브로커 `b1` ~ `b3`(node.id 1 ~ 3 · 포트 9091 ~ 9093). 데이터는 `~/cluster/<노드>`, 로그는 `~/cluster/logs/<노드>/server.log` 에 있습니다.
- 준비 스크립트가 헬퍼를 넣어 둡니다 — `node-up <노드…>` 켜기 · `node-down <노드…>` 정상 종료 · `node-kill <노드>` 강제 종료(kill -9) · `nodes` 여섯의 on / off 한 줄 · `$BS` 브로커 셋 주소 · `$CS` 컨트롤러 셋 주소. 소스는 저장소 [solutions/nodes.sh](solutions/nodes.sh) 에 있습니다.
- 줄 끝이 `\` 인 명령은 다음 줄과 이어지는 한 명령입니다. 두 줄을 한꺼번에 복사해 붙여 넣습니다. `#` 뒤는 설명이라 같이 붙여 넣어도 됩니다(서버 안 · Windows PowerShell). Mac 터미널(내 PC)은 기본 셸 zsh 가 `#` 를 주석으로 읽지 않아서, 실습 0 ① 의 Mac 명령에는 `#` 설명을 붙이지 않았습니다.
- 켜 둔 프로듀서 · 컨슈머 · `watch` 는 `Ctrl+C` 로 끕니다. 프롬프트가 다시 보이면 꺼진 것입니다.
- 노드가 꺼져 있으면 도구가 그 주소에 먼저 연결을 시도했다가 `WARN … Connection to node -2 (localhost/127.0.0.1:9092) could not be established` 같은 줄을 찍고 다음 주소로 넘어갑니다. 그대로 두면 됩니다.
- 콘솔 컨슈머를 켤 때마다 맨 위에 `The consumer rebalance protocol (KIP-848) is production-ready! …` 한 줄이 나옵니다. 새 기능 안내문이라 그대로 두면 됩니다.

**읽는 법** — 단계마다 **할 일 → 명령 → 나와야 할 화면 → 확인** 순서입니다. 명령 바로 아래 **명령 풀이** 표가 있습니다 — 조각마다 뜻 · 이렇게 치는 이유 · 빼거나 바꾸면 생기는 일. 실습 16 은 원인을 직접 찾는 실습이라 풀이를 싣지 않고, 대신 장애마다 바로 아래에 **정답**(원인 · 단서 · 고치기)이 있습니다. 나와야 할 화면은 예시라서 오프셋 · ID · 시각 · 리더 번호는 사람마다 다릅니다(서버 시각은 UTC). 화면 예시에서 ' · ' 로 이은 것은 여러 줄을 한 줄로 줄여 적은 것입니다.

---

## 실습 13. 노드 여섯으로 클러스터 만들기 — KRaft

내 서버 한 대에 컨트롤러 셋(`c1` ~ `c3`)과 브로커 셋(`b1` ~ `b3`)을 띄웁니다. 설정 파일을 보고, 여섯을 같은 클러스터 ID 로 포맷하고, 컨트롤러 셋을 투표자로 묶은 뒤 브로커 셋을 붙입니다. 마지막에 액티브 컨트롤러를 죽여 다른 컨트롤러가 이어받는 것을 봅니다.

### ① 설정 파일 여섯 보기

노드 여섯의 설정을 봅니다. 컨트롤러 c1 과 브로커 b1 은 다섯 줄만 다르고 나머지는 같습니다.

```bash
ls ~/cluster
diff -y -W 104 --suppress-common-lines ~/cluster/c1.properties ~/cluster/b1.properties
grep quorum ~/cluster/b1.properties                # 여섯 모두 같은 줄
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `ls ~/cluster` | 노드마다 설정 파일 하나(`c1.properties` …)와 헬퍼 `nodes.sh`, 로그 폴더 `logs` 가 있습니다. 데이터 폴더(`c1` · `b1` …)는 다음 단계의 포맷이 만듭니다. |
| `diff -y -W 104 --suppress-common-lines` | 두 파일을 나란히(`-y`) 놓고 다른 줄만(`--suppress-common-lines`) 보입니다. `-W 104` 는 한 줄 폭 — 줄이 잘리지 않을 만큼. 다른 줄은 역할(`process.roles`) · 번호(`node.id`) · 받는 주소(`listeners` · `advertised.listeners`) · 데이터 폴더(`log.dirs`) 다섯뿐입니다. |
| `process.roles=controller / broker` | 이 프로세스가 하는 일. `controller` 는 메타데이터를 정하고 기록하는 일만, `broker` 는 토픽 데이터를 받는 일만 합니다. `broker,controller` 로 둘 다 하게 할 수도 있지만(겸용 · 1 · 2회차 서버가 그랬음) 오늘은 나눕니다. |
| `listeners=CONTROLLER://:9191` | 이 노드가 요청을 받는 주소. 컨트롤러는 `CONTROLLER` 라는 이름의 리스너 하나, 브로커는 `PLAINTEXT` 하나를 엽니다. `advertised.listeners` 는 남에게 '나는 여기로 오라' 고 알리는 주소입니다. |
| `controller.quorum.bootstrap.servers` | 컨트롤러를 찾는 주소 목록 — 여섯 노드가 모두 같은 줄을 가집니다. 브로커는 이 주소로 액티브 컨트롤러를 찾아 등록하고 메타데이터를 가져갑니다. |

나와야 할 화면 (예시)

```text
b1.properties  b2.properties  b3.properties  c1.properties  c2.properties  c3.properties  logs  nodes.sh
process.roles=controller                           |  process.roles=broker
node.id=101                                        |  node.id=1
listeners=CONTROLLER://:9191                       |  listeners=PLAINTEXT://:9091
advertised.listeners=CONTROLLER://localhost:9191   |  advertised.listeners=PLAINTEXT://localhost:9091
log.dirs=/home/ec2-user/cluster/c1                 |  log.dirs=/home/ec2-user/cluster/b1
controller.quorum.bootstrap.servers=localhost:9191,localhost:9192,localhost:9193
```

**확인** — 왼쪽(c1)은 역할 controller · 번호 101 · 포트 9191, 오른쪽(b1)은 broker · 1 · 9091 이면 됩니다.

### ② 포맷 — 클러스터 ID 하나로 여섯

클러스터 ID 를 하나 만들고 여섯을 그 ID 로 포맷합니다. 첫 컨트롤러만 --standalone 입니다.

```bash
cd ~/cluster; CID=$(kafka-storage.sh random-uuid); echo $CID    # 클러스터 ID — 여섯이 같이 씀
kafka-storage.sh format -t $CID -c c1.properties --standalone           # 첫 컨트롤러
for n in c2 c3; do kafka-storage.sh format -t $CID -c $n.properties --no-initial-controllers; done
for n in b1 b2 b3; do kafka-storage.sh format -t $CID -c $n.properties; done      # 브로커
cd ~
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `kafka-storage.sh random-uuid` | 클러스터 ID 로 쓸 22자 무작위 값을 만듭니다. 여섯 노드를 모두 이 값 하나로 포맷해야 한 클러스터가 됩니다 — 다른 ID 로 포맷한 노드는 붙지 못합니다. |
| `CID=$(…); echo $CID` | 명령의 출력을 셸 변수 `CID` 에 담고 보여 줍니다. 아래 줄들이 `$CID` 로 같은 값을 씁니다 — 탭을 닫으면 변수는 사라집니다. |
| `kafka-storage.sh format -t $CID -c <설정>` | 그 노드의 데이터 폴더(`log.dirs`)를 만들고 `meta.properties`(클러스터 ID · node.id)를 적습니다. 카프카는 포맷 안 된 폴더로는 켜지지 않습니다 — 빈 디스크로 켜진 컨트롤러가 메타데이터를 잃은 채 투표하는 일을 막으려는 것입니다. |
| `--standalone` | 첫 컨트롤러를 '투표자 하나뿐인 쿼럼' 으로 포맷합니다. 켜면 혼자 과반이라 바로 액티브가 됩니다. 4.4 문서가 권하는 방법 — 하나로 시작하고 나머지를 더합니다. |
| `--no-initial-controllers` | 나중에 더할 컨트롤러로 포맷합니다. 켜지면 투표권 없이 옵저버로 시작하고, `add-controller` 로 투표자가 됩니다. |
| `for n in b1 b2 b3; do …; done` | 셸 반복 — `n` 에 b1 · b2 · b3 를 차례로 넣어 같은 명령을 세 번 칩니다. 브로커는 투표하지 않으므로 플래그 없이 포맷합니다. |
| `cd ~/cluster … cd ~` | 설정 파일이 있는 폴더로 갔다가 홈으로 돌아옵니다. 그 사이 명령은 `-c c1.properties` 처럼 파일 이름만 써도 됩니다. |

나와야 할 화면 (예시)

```text
GayEIeU7SLGm1S8yHw2hnQ                     ← 클러스터 ID (사람마다 다름)
Bootstrap metadata: BootstrapMetadata(records=[ApiMessageAndVersion(FeatureLevelRecord(…    ← 노드마다 긴 줄
Formatting dynamic metadata voter directory /home/ec2-user/cluster/c1 with metadata.version 4.4-IV2.
Formatting metadata directory /home/ec2-user/cluster/c2 with metadata.version 4.4-IV2.   ← c3 · b1 ~ b3 도
```

**확인** — Formatting 줄이 여섯 나오면 됩니다. c1 만 'dynamic metadata voter' — 처음엔 c1 혼자 투표자입니다.

**막히면** — already formatted 면 이미 한 것 · 처음부터 다시는 bash ~/ready-3.sh --fresh (포맷 · 켜기까지 한 번에).

### ③ 컨트롤러 셋 켜고 투표자로

컨트롤러 셋을 켜고 쿼럼을 봅니다. 처음엔 c1 혼자 투표자라, 나머지 둘을 투표자로 더합니다.

```bash
node-up c1 c2 c3
kafka-metadata-quorum.sh --bootstrap-controller $CS describe --status
for n in c2 c3; do kafka-metadata-quorum.sh --command-config ~/cluster/$n.properties \
  --bootstrap-controller $CS add-controller; done
kafka-metadata-quorum.sh --bootstrap-controller $CS describe --status | grep Voters
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `node-up c1 c2 c3` | 헬퍼 — 노드마다 `kafka-server-start.sh -daemon <설정>` 으로 백그라운드로 켜고, 로그에 'Kafka Server started' 가 찍힐 때까지 기다립니다. 힙은 컨트롤러 160MB · 브로커 384MB 로 줄여 둡니다(한 서버에 여섯을 띄우려고). 로그는 `~/cluster/logs/`<노드>`/`. |
| `--bootstrap-controller $CS` | `$CS` 는 컨트롤러 셋 주소(`localhost:9191,localhost:9192,localhost:9193`)입니다. `kafka-metadata-quorum.sh` 는 브로커가 아니라 컨트롤러에게 직접 묻습니다 — 컨트롤러 하나가 꺼져 있어도 나머지 주소로 이어집니다. |
| `describe --status` | 쿼럼 요약 — `LeaderId`(액티브 컨트롤러) · `LeaderEpoch`(리더가 바뀔 때마다 느는 번호) · `CurrentVoters`(투표자) · `CurrentObservers`(옵저버). |
| `--command-config ~/cluster/c2.properties … add-controller` | `--command-config` 로 준 설정 파일의 노드(c2)를 투표자로 더해 달라고 액티브 컨트롤러에 요청합니다. 그 노드가 켜져 있고 메타데이터를 따라와 있어야 합니다. 한 번에 하나씩 — 그래서 반복으로 둘을 차례로. |
| `\| grep Voters` | 긴 출력에서 `Voters` 가 든 줄만 남깁니다. |

나와야 할 화면 (예시)

```text
LeaderId:               101
CurrentVoters:          [{"id": 101, … "endpoints": ["CONTROLLER://localhost:9191"]}]   ← 투표자 하나
CurrentObservers:       [{"id": 102, …}, {"id": 103, …}]
Added controller 102 with directory id 3DJMx8E8eslfKguF45HzQQ and endpoints: CONTROLLER://localhost:9192
Added controller 103 with directory id QpGFDb5PHqzFgFw2q1JYHQ and endpoints: CONTROLLER://localhost:9193
CurrentVoters:          [{"id": 101, …}, {"id": 102, …}, {"id": 103, …}]    ← 투표자 셋
```

**확인** — 마지막 CurrentVoters 에 101 · 102 · 103 셋이 있으면 됩니다. 이제 컨트롤러 하나가 죽어도 과반(둘)이 남습니다.

### ④ 브로커 셋 켜기 — 옵저버로

브로커 셋을 켜고 메타데이터 로그를 누가 어디까지 가져갔나 봅니다.

```bash
node-up b1 b2 b3
kafka-metadata-quorum.sh --bootstrap-controller $CS describe --replication
nodes
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `node-up b1 b2 b3` | 브로커 셋을 켭니다. 브로커는 컨트롤러에 등록하고 메타데이터 로그를 끝까지 가져와야 'Kafka Server started' 를 찍습니다. |
| `--bootstrap-controller $CS` | `$CS` 는 컨트롤러 셋 주소(`localhost:9191,localhost:9192,localhost:9193`)입니다. `kafka-metadata-quorum.sh` 는 브로커가 아니라 컨트롤러에게 직접 묻습니다 — 컨트롤러 하나가 꺼져 있어도 나머지 주소로 이어집니다. |
| `describe --replication` | 메타데이터 로그의 복제 상태 — 노드마다 어디까지 가져갔나(`LogEndOffset`) · 얼마나 뒤졌나(`Lag`) · 역할(`Status`: Leader · Follower · Observer). Leader 가 액티브 컨트롤러, Follower 가 투표권 있는 대기 컨트롤러, Observer 는 가져가기만 하는 브로커입니다. |
| `nodes` | 여섯이 모두 on 인지 한 줄로 봅니다. |

나와야 할 화면 (예시)

```text
NodeId  DirectoryId             LogEndOffset  Lag  …  Status
101     dHNxC6p3TVm69SGyaaE0Yw  114           0    …  Leader       ← 액티브 컨트롤러
102     3DJMx8E8eslfKguF45HzQQ  114           0    …  Follower
103     QpGFDb5PHqzFgFw2q1JYHQ  114           0    …  Follower
3       0wkMbtO4V8HCPESELghekg  114           0    …  Observer     ← 브로커 셋 (2 · 1 도)
c1:on  c2:on  c3:on  b1:on  b2:on  b3:on
```

**확인** — 컨트롤러는 Leader 하나 · Follower 둘, 브로커 셋은 Observer 이고 LogEndOffset 이 모두 같으면 됩니다.

**막히면** — node-up 이 '90초 안에 다 켜지지 않았습니다' 면 컨트롤러가 켜져 있나(nodes) · tail ~/cluster/logs/b1/server.log.

### ⑤ 액티브 컨트롤러 죽이기

지금 액티브 컨트롤러를 강제로 죽이고, 다른 컨트롤러가 이어받는지 봅니다. 죽인 것은 다시 켭니다.

```bash
kafka-metadata-quorum.sh --bootstrap-controller $CS describe --status | grep -E 'LeaderId|Epoch'
node-kill c1                    # LeaderId 가 101 이면 c1 · 102 면 c2 · 103 이면 c3
kafka-metadata-quorum.sh --bootstrap-controller $CS describe --status | grep -E 'LeaderId|Epoch'
node-up c1                      # 죽인 것을 다시 — 이번엔 팔로워로
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--bootstrap-controller $CS` | `$CS` 는 컨트롤러 셋 주소(`localhost:9191,localhost:9192,localhost:9193`)입니다. `kafka-metadata-quorum.sh` 는 브로커가 아니라 컨트롤러에게 직접 묻습니다 — 컨트롤러 하나가 꺼져 있어도 나머지 주소로 이어집니다. |
| `grep -E 'LeaderId\|Epoch'` | `LeaderId` 나 `Epoch` 가 든 줄만 — 누가 액티브이고 몇 번째 리더인지. |
| `node-kill c1` | 헬퍼 — 그 노드를 `kill -9` 로 정리할 틈 없이 죽입니다(전원이 나간 것처럼). LeaderId 가 101 이 아니면 그 번호에 맞는 노드(102 → c2 · 103 → c3)를 죽입니다. |
| `WARN … Connection to node -1 … 9191` | `$CS` 의 첫 주소(c1)가 죽어 있어 다음 주소로 넘어간다는 알림입니다. 에러가 아닙니다. |
| `node-up c1` | 죽인 컨트롤러를 다시 켭니다. 이미 새 액티브가 있으므로 팔로워로 돌아와 그동안의 메타데이터를 따라잡습니다. |

나와야 할 화면 (예시)

```text
LeaderId:               101
LeaderEpoch:            1
c1 강제 종료 (kill -9)
WARN … Connection to node -1 (localhost/127.0.0.1:9191) could not be established. …   ← c1 이 없음
LeaderId:               103              ← 다른 컨트롤러가 액티브 (몇 초 안)
LeaderEpoch:            3                ← 선거마다 1씩 · 2 는 리더 없이 끝난 선거
```

**확인** — LeaderId 가 바뀌고 LeaderEpoch 가 커지면 됩니다. 이 서버의 토픽 · 보내기 · 읽기는 그동안 그대로입니다.

**막히면** — LeaderId 가 그대로면 죽인 것이 액티브가 아니었음 — 첫 줄의 LeaderId 에 맞는 c 를 다시 node-kill.

---

## 실습 14. 브로커가 꺼지면 — 리더 · ISR

복제본 셋인 토픽을 만들고, 브로커 하나를 정상 종료 · 강제 종료하며 리더와 ISR 이 어떻게 바뀌는지 봅니다. ④ 는 탭을 **둘** 씁니다 — 탭 ② 에서 1초마다 지켜보고 탭 ① 에서 칩니다. 명령 줄 끝의 `# 탭 ①` 을 보고 그 탭에서 칩니다.

### ① 파티션 셋 · 복제본 셋 토픽

r3 토픽(파티션 3 · 복제본 3)을 만들고 1000건을 보내고 세 건 읽은 뒤, 리더 · 복제본 · ISR 을 봅니다.

```bash
kafka-topics.sh --bootstrap-server $BS --create --topic r3 --partitions 3 --replication-factor 3
seq 1 1000 | kafka-console-producer.sh --bootstrap-server $BS --topic r3
kafka-console-consumer.sh --bootstrap-server $BS --topic r3 --from-beginning --max-messages 3
kafka-topics.sh --bootstrap-server $BS --describe --topic r3
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--partitions 3 --replication-factor 3` | 파티션 셋 · 파티션마다 복제본 셋(브로커 셋 모두에 하나씩). 복제 계수(replication factor)를 안 주면 브로커 설정 `default.replication.factor`(기본 1)를 씁니다. |
| `--bootstrap-server $BS` | `$BS` 는 헬퍼가 정해 둔 브로커 셋 주소(`localhost:9091,localhost:9092,localhost:9093`)입니다. 도구는 이 중 붙는 것 하나에서 클러스터 정보를 받으므로, 브로커 하나가 꺼져 있어도 다른 주소로 이어집니다 — 그때 꺼진 주소에 대한 WARN 줄이 먼저 나옵니다. |
| `seq 1 1000 \| kafka-console-producer.sh` | 1 ~ 1000 을 한 줄에 하나씩 보냅니다. 키가 없으면 배치 단위로 파티션을 고르므로(1회차 스티키 파티셔너) 한 파티션에 몰려 들어가도 이상한 게 아닙니다. |
| `--max-messages 3` | 세 건 읽고 끝. 여기서는 읽는 것 자체보다, 그룹 오프셋을 담는 내부 토픽 `__consumer_offsets` 를 브로커 셋이 다 켜진 지금 만들어 두려는 것입니다 — 처음 읽는 순간 복제본 셋으로 만들어집니다. |
| `--describe --topic r3` | 파티션마다 `Leader`(리더 브로커) · `Replicas`(복제본을 가진 브로커 · 첫 번째가 선호 리더) · `Isr`(리더를 따라와 있는 복제본) · `Elr` · `LastKnownElr`(실습 15) 를 보입니다. `Configs: min.insync.replicas=1` 은 클러스터 기본값이 붙어 나온 것. |

나와야 할 화면 (예시)

```text
Created topic r3.   ·   1   ·   2   ·   3   ·   Processed a total of 3 messages
Topic: r3  TopicId: yEQkQR3VQ5O2OnJLmPMCLw  PartitionCount: 3  ReplicationFactor: 3  Configs: min.insync.replicas=1
        Topic: r3  Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3  Elr:   LastKnownElr:
        Topic: r3  Partition: 1  Leader: 2  Replicas: 2,3,1  Isr: 2,3,1  Elr:   LastKnownElr:
        Topic: r3  Partition: 2  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2  Elr:   LastKnownElr:
```

**확인** — 리더가 브로커마다 하나씩이고, Replicas 의 첫 번째가 Leader 와 같고, Isr 이 셋이면 됩니다.

**막히면** — Replication factor: 3 larger than available brokers 면 브로커가 다 안 켜진 것 — nodes 로 b1 ~ b3 확인.

### ② b2 를 정상 종료하면

b2 를 정상 종료하고 리더 · ISR 이 어떻게 바뀌는지 봅니다. 그동안 보내기도 해 봅니다.

```bash
node-down b2
kafka-topics.sh --bootstrap-server $BS --describe --topic r3
kafka-topics.sh --bootstrap-server $BS --describe --under-replicated-partitions | wc -l
seq 1001 1010 | kafka-console-producer.sh --bootstrap-server $BS --topic r3
kafka-get-offsets.sh --bootstrap-server $BS --topic r3
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `node-down b2` | 헬퍼 — `kill -TERM` 으로 정상 종료하고 프로세스가 사라질 때까지 기다립니다(`kafka-server-stop.sh` 와 같은 신호). 정상 종료하는 브로커는 꺼지기 전에 컨트롤러에 알려, 자기가 리더인 파티션을 다른 ISR 로 먼저 넘깁니다. |
| `--under-replicated-partitions` | 복제가 덜 된 파티션(URP — ISR 이 Replicas 보다 적은 것)만 보입니다. `\| wc -l` 로 줄 수를 세면 꺼진 b2 가 가졌던 복제본 수 — 평소엔 0 이어야 합니다. |
| `seq 1001 1010 \| kafka-console-producer.sh` | b2 가 꺼진 채로 10건을 더 보냅니다. 리더는 이미 켜진 브로커에 있으므로 됩니다. 앞에 꺼진 9092 에 대한 WARN 두 줄이 먼저 나옵니다. |
| `kafka-get-offsets.sh` | 파티션마다 로그 끝 오프셋(LEO)을 `토픽:파티션:LEO` 로. 셋을 더하면 지금까지 들어간 건수입니다. |

나와야 할 화면 (예시)

```text
b2 꺼짐 (정상 종료 · 3초)
        Topic: r3  Partition: 1  Leader: 3  Replicas: 2,3,1  Isr: 3,1    ← 2 의 리더가 3 으로
53                                       ← b2 가 가진 복제본 모두 (r3 셋 + __consumer_offsets 50)
r3:0:0   ·   r3:1:10   ·   r3:2:1000                   ← 합 1010 — 보내기는 그대로 됨
```

**확인** — 2 가 리더이던 파티션의 리더가 바뀌고, Isr 에서 2 가 빠지고, 보내기가 되면 됩니다.

**막히면** — WARN Connection to node -2 는 꺼진 b2(9092)에 먼저 연결을 시도했다가 다음 주소로 넘어간 것 — 그대로 둬도 됨.

### ③ 다시 켜도 리더는 안 돌아온다

b2 를 다시 켜고 ISR 은 돌아오지만 리더는 그대로인 것을 본 뒤, 선호 리더로 되돌립니다.

```bash
node-up b2; sleep 10
kafka-topics.sh --bootstrap-server $BS --describe --topic r3
kafka-leader-election.sh --bootstrap-server $BS --election-type PREFERRED --all-topic-partitions
kafka-topics.sh --bootstrap-server $BS --describe --topic r3
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `node-up b2; sleep 10` | b2 를 켜고 10초 기다립니다. 켜진 b2 는 팔로워로 리더들에게서 빠진 것을 가져가고, 따라잡으면 ISR 에 다시 듭니다. |
| `kafka-leader-election.sh --election-type PREFERRED` | 파티션마다 선호 리더(Replicas 의 첫 번째)가 ISR 에 있으면 그 브로커로 리더를 옮깁니다. 데이터는 옮기지 않아 몇 초면 끝납니다. |
| `--all-topic-partitions` | 모든 토픽의 모든 파티션을 대상으로 — `__consumer_offsets` 파티션도 함께 나옵니다. 이미 선호 리더인 파티션은 건너뜁니다. |

나와야 할 화면 (예시)

```text
        Topic: r3  Partition: 1  Leader: 3  Replicas: 2,3,1  Isr: 1,2,3    ← ISR 은 돌아옴 · 리더는 3
Successfully completed leader election (PREFERRED) for partitions __consumer_offsets-15, …, r3-1, …
        Topic: r3  Partition: 1  Leader: 2  Replicas: 2,3,1  Isr: 1,2,3    ← 선호 리더(첫 번째)로
```

**확인** — 선출 뒤 세 파티션 모두 Leader 가 Replicas 의 첫 번째와 같으면 됩니다.

**막히면** — 선출이 아무것도 안 찍으면 이미 모두 선호 리더 — 자동 리더 리밸런싱(300초마다)이 먼저 되돌린 것 · Isr 에 2 가 아직 없으면 몇 초 더.

### ④ 강제 종료하면 몇 초 동안

탭 ② 에서 r3 를 1초마다 보며, 탭 ① 에서 b3 를 강제 종료합니다. Leader: 3 이 언제 바뀌나 봅니다.

```bash
watch -n 1 "kafka-topics.sh --bootstrap-server $BS --describe --topic r3 2>/dev/null"      # 탭 ②
node-kill b3                       # 탭 ① · 탭 ② 의 Leader: 3 을 지켜봄
node-up b3                         # 탭 ① · 바뀐 걸 본 뒤 · 탭 ② 는 Ctrl+C
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `watch -n 1 "…"` | 따옴표 속 명령을 1초마다 다시 돌려 화면을 새로 그립니다(Ctrl+C 로 끝). 명령마다 JVM 이 뜨는 데 몇 초 걸려 실제로는 2 ~ 3초마다 바뀝니다. |
| `2>/dev/null` | 에러 출력(WARN 줄)을 버립니다 — watch 화면이 꺼진 브로커 WARN 으로 어지러워지지 않게. |
| `node-kill b3` | b3 를 `kill -9` 로 죽입니다. 정상 종료와 달리 컨트롤러에 알리지 못하므로, 컨트롤러는 하트비트가 끊긴 지 9초(broker.session.timeout.ms)가 지나야 b3 를 펜싱하고 리더를 옮깁니다 — 그동안 b3 가 리더인 파티션은 쓰고 읽을 수 없습니다. |
| `node-up b3` | 다시 켭니다. 새로 등록하고 메타데이터를 따라잡으면 펜싱이 풀리고, 팔로워로 데이터를 따라잡으면 ISR 에 다시 듭니다. |

나와야 할 화면 (예시)

```text
b3 강제 종료 (kill -9)
        Topic: r3  Partition: 2  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2   ← 죽었는데도 몇 초 그대로
        Topic: r3  Partition: 2  Leader: 1  Replicas: 3,1,2  Isr: 1,2     ← 펜싱된 뒤 바뀜 (약 9초)
b3 켜짐 (포트 9093 · 3초)
```

**확인** — Leader: 3 이 몇 초 남았다가 다른 브로커로 바뀌면 됩니다. 정상 종료(②)는 끄기 전에 넘겨서 이 틈이 없었습니다.

**막히면** — watch: command not found 면 탭 ② 대신 describe 를 몇 번 직접 · 화면이 2 ~ 3초마다 바뀌는 것은 명령마다 JVM 이 뜨는 시간.

---

## 실습 15. 쓰기가 거절될 때 · 데이터를 잃을 때

`min.insync.replicas=2` 인 토픽에서 브로커 둘을 꺼 쓰기가 거절되는 것을 보고, 복제본이 모두 꺼진 파티션에 리더가 없어지는 것, 언클린 리더 선출로 커밋된 데이터를 잃는 것을 직접 만듭니다. 브로커 `b1` 은 실습 내내 켜 둡니다.

### ① 두 대에 써야 성공하는 토픽

safe 토픽을 복제본 1,2,3 · min.insync.replicas=2 로 만들고 세 건을 씁니다(리더 = 늘 켜 둘 b1).

```bash
kafka-topics.sh --bootstrap-server $BS --create --topic safe --replica-assignment 1:2:3 \
  --config min.insync.replicas=2              # 파티션 하나 · 복제본 1,2,3 (첫 번째 1 이 리더)
printf 's1\ns2\ns3\n' | kafka-console-producer.sh --bootstrap-server $BS --topic safe
kafka-topics.sh --bootstrap-server $BS --describe --topic safe
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--replica-assignment 1:2:3` | 복제본을 놓을 브로커를 직접 정합니다. `:` 는 한 파티션의 복제본 사이, `,` 는 파티션 사이 — `1:2:3` 은 '파티션 하나 · 복제본 1,2,3'. 첫 번째(1)가 선호 리더라 늘 켜 둘 b1 이 리더가 됩니다. 이 옵션을 쓰면 `--partitions` · `--replication-factor` 는 주지 않습니다. |
| `--config min.insync.replicas=2` | 이 토픽만의 설정 — acks=all 쓰기를 받으려면 ISR 이 최소 둘이어야 합니다. ISR 이 하나로 줄면 리더는 쓰기를 거절합니다(읽기는 됨). 클러스터 기본값은 1 입니다. |
| `--bootstrap-server $BS` | `$BS` 는 헬퍼가 정해 둔 브로커 셋 주소(`localhost:9091,localhost:9092,localhost:9093`)입니다. 도구는 이 중 붙는 것 하나에서 클러스터 정보를 받으므로, 브로커 하나가 꺼져 있어도 다른 주소로 이어집니다 — 그때 꺼진 주소에 대한 WARN 줄이 먼저 나옵니다. |
| `printf 's1\ns2\ns3\n' \|` | 세 줄을 만들어 콘솔 프로듀서에 넘깁니다 — 한 줄이 레코드 하나. 콘솔 프로듀서는 기본 acks=all 로 보냅니다. |

나와야 할 화면 (예시)

```text
Created topic safe.
Topic: safe  TopicId: …  PartitionCount: 1  ReplicationFactor: 3  Configs: min.insync.replicas=2
        Topic: safe  Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3  Elr:   LastKnownElr:
```

**확인** — Configs 에 min.insync.replicas=2 · Leader: 1 · Isr: 1,2,3 이면 됩니다. 이 토픽은 ISR 이 둘 이상일 때만 쓰기를 받습니다.

### ② 둘을 끄면 쓰기가 거절된다

b2 · b3 를 끄고 ISR 을 본 뒤 써 봅니다. 읽기는 되는지도 봅니다. 마지막에 b3 하나를 켜면 다시 써집니다.

```bash
node-down b2 b3
kafka-topics.sh --bootstrap-server $BS --describe --topic safe
echo s4 | kafka-console-producer.sh --bootstrap-server $BS --topic safe
kafka-console-consumer.sh --bootstrap-server $BS --topic safe --from-beginning --max-messages 3
node-up b3; echo s5 | kafka-console-producer.sh --bootstrap-server $BS --topic safe     # 하나 켜면 다시 됨
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `node-down b2 b3` | b2 · b3 를 차례로 정상 종료합니다. 리더 b1 만 남아 ISR 이 1 하나가 됩니다. |
| `Isr: 1  Elr: 3` | ISR 이 min.insync(2)보다 작아지는 순간 빠진 복제본 3 은 ELR(리더 후보)에 남습니다 — 그때까지 커밋된 것을 다 가졌기 때문. 먼저 빠진 2 는 ISR 이 둘일 때 빠져 ELR 이 아닙니다. |
| `echo s4 \| kafka-console-producer.sh` | 한 건 써 봅니다. 리더가 NOT_ENOUGH_REPLICAS 로 거절하고, 콘솔 프로듀서는 세 번 다시 해 본 뒤(약 1초) ERROR 와 NotEnoughReplicasException 을 찍고 끝납니다 — s4 는 들어가지 않습니다. |
| `--max-messages 3` | 세 건 읽고 끝 — s1 ~ s3 은 그대로 읽힙니다. 쓰기만 막히고 읽기는 됩니다. |
| `node-up b3; echo s5 \| …` | b3 를 켜면 따라잡아 ISR 이 1,3 둘이 되고, s5 는 에러 없이 들어갑니다. 꺼진 b2 는 이 실습이 끝날 때까지 꺼 둬도 됩니다. |

나와야 할 화면 (예시)

```text
        Topic: safe  Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1  Elr: 3  LastKnownElr:
WARN … on topic-partition safe-0, retrying (2 attempts left). Error: NOT_ENOUGH_REPLICAS
ERROR Error when sending message to topic safe … NotEnoughReplicasException: Messages are rejected …
s1   ·   s2   ·   s3   ·   Processed a total of 3 messages           ← 읽기는 됨
```

**확인** — ISR 이 1 하나일 때 s4 가 NOT_ENOUGH_REPLICAS 로 거절되고, b3 를 켠 뒤의 s5 는 에러 없이 들어가면 됩니다.

**막히면** — WARN Connection to node -2 · -3 줄은 꺼진 9092 · 9093 에 대한 것 — 그 아래 NOT_ENOUGH_REPLICAS 줄을 찾기.

### ③ ISR 이 다 꺼지면 — 리더 없음

u 토픽(복제본 2,3)에 쓰다가 b3 → b2 차례로 끄고, 뒤처진 b3 만 다시 켭니다. 리더가 생기는지 봅니다.

```bash
node-up b2
kafka-topics.sh --bootstrap-server $BS --create --topic u --replica-assignment 2:3   # 리더 2 · 복제본 2,3
printf 'u1\nu2\nu3\n' | kafka-console-producer.sh --bootstrap-server $BS --topic u
node-down b3; printf 'u4\nu5\nu6\n' | kafka-console-producer.sh --bootstrap-server $BS --topic u
node-down b2; node-up b3          # ISR 이던 2 가 꺼지고, u4 ~ u6 이 없는 3 만 켜짐
kafka-topics.sh --bootstrap-server $BS --describe --topic u
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `node-up b2` | 앞 단계에서 꺼 둔 b2 를 켭니다 — 이제 여섯 다 켜짐. |
| `--replica-assignment 2:3` | 파티션 하나 · 복제본 2,3(리더 2). b1 을 빼 둔 것은 b1 을 늘 켜 두어 다른 토픽 · 그룹 오프셋이 멈추지 않게 하려는 것입니다. |
| `node-down b3; printf 'u4…'` | 팔로워 3 을 끈 뒤 u4 ~ u6 을 씁니다. ISR 이 2 하나지만 min.insync 가 1 이라 쓰기가 되고, 2 혼자 가진 채 커밋됩니다. |
| `node-down b2; node-up b3` | u4 ~ u6 을 가진 유일한 복제본 2 를 끄고, 그것이 없는 3 만 켭니다 — 책 7장의 '뒤처진 복제본만 남은' 상황. |
| `Leader: none  Elr: 2` | 리더가 없습니다(오프라인). 마지막 ISR 이던 2 가 ELR 로 남아 '2 가 돌아오면 2 를 리더로' 를 기다립니다. 3 은 ISR 도 ELR 도 아니라, 언클린 선출이 꺼져 있는 한(기본) 리더가 될 수 없습니다. |

나와야 할 화면 (예시)

```text
b3 꺼짐 (정상 종료 · 1초)   ·   b2 꺼짐 (정상 종료 · 3초)   ·   b3 켜짐 (포트 9093 · 3초)
Topic: u  TopicId: mdJeVjlvQNW44GnZe8kDAg  PartitionCount: 1  ReplicationFactor: 2  Configs: min.insync.replicas=1
        Topic: u  Partition: 0  Leader: none  Replicas: 2,3  Isr:   Elr: 2  LastKnownElr: 2
```

**확인** — Leader: none · Elr: 2 면 됩니다. 켜진 3 은 u4 ~ u6 이 없어 리더 후보가 아니라, 리더 없이 멈춰 있습니다.

**막히면** — Leader: 3 이 나오면 b3 를 끄기 전에 이미 u4 ~ u6 까지 따라왔던 것 — 순서대로 다시(b2 · b3 켜고 u 대신 새 이름).

### ④ 언클린 선출 — 그 사이 것을 잃는다

뒤처진 b3 를 수동으로 리더로 세우고(언클린) 한 건 더 쓴 뒤, b2 를 켜서 무엇이 남는지 봅니다.

```bash
kafka-leader-election.sh --bootstrap-server $BS --election-type UNCLEAN --topic u --partition 0
echo n7 | kafka-console-producer.sh --bootstrap-server $BS --topic u
node-up b2; sleep 5; grep 'below high watermark' ~/cluster/logs/b2/server.log
kafka-console-consumer.sh --bootstrap-server $BS --topic u --from-beginning --max-messages 4
```

**명령 풀이**

| 조각 | 뜻 · 이렇게 치는 이유 |
|---|---|
| `--election-type UNCLEAN --topic u --partition 0` | 그 파티션 하나에서만 언클린 리더 선출을 수동으로 합니다 — ISR · ELR 밖의 살아 있는 복제본(3)을 리더로 세웁니다. 설정(`unclean.leader.election.enable`)을 켜 두지 않고 그때만 하는 방법입니다. |
| `echo n7 \| …` | 새 리더 3 에 한 건 씁니다. 3 의 로그는 u1 · u2 · u3 · n7. |
| `grep 'below high watermark'` | 다시 켜진 b2 의 로그에서 잘라낸 줄을 찾습니다. 2 는 새 리더 3 에게 리더 에포크로 '어디까지 같은가' 를 묻고, 그 뒤(u4 ~ u6)를 지웁니다 — HW 6 아래, 곧 커밋됐던 것까지 지운다는 경고입니다. |
| `--max-messages 4` | 네 건 읽고 끝 — u1 u2 u3 n7. |

나와야 할 화면 (예시)

```text
Successfully completed leader election (UNCLEAN) for partitions u-0
b2 켜짐 (포트 9092 · 3초)
[…] WARN [UnifiedLog partition=u-0, dir=/home/ec2-user/cluster/b2] Truncating u-0 to offset 3 below high watermark 6
u1   ·   u2   ·   u3   ·   n7   ·   Processed a total of 4 messages        ← u4 ~ u6 이 없음
```

**확인** — 읽은 네 건에 u4 ~ u6 이 없으면 됩니다. 커밋까지 됐던(HW 6 아래) 세 건이 언클린 선출로 영영 사라졌습니다.

**막히면** — grep 에 아무것도 없으면 b2 가 아직 따라잡는 중 — 몇 초 뒤 다시 · 읽기가 4건에서 안 끝나면 Ctrl+C.

---

## 실습 16. 장애 찾기

장애 스크립트(`~/fault-3.sh`)로 장애를 띄우고 **원인을 각자 찾습니다.** 보는 순서는 맨 뒤 '클러스터가 이상할 때 보는 순서' 에 있습니다. 시작 전에 `nodes` 로 여섯이 다 on 인지 보고, 아니면 `node-up` 으로 켭니다. 원인을 한 줄로 말할 수 있으면 성공이고, 고치기까지 해 보면 더 좋습니다. 장애마다 바로 뒤에 **정답**이 있습니다 — 먼저 직접 찾아 본 뒤에 보세요.

### 장애 1 주문이 안 들어가요 (원인은 각자)

장애 스크립트 1 을 돌린 뒤 bill 토픽에 주문 o3 을 보냅니다. 왜 안 들어가는지 찾고, 들어가게 고칩니다.

```bash
nodes                                       # 시작 전 — 여섯 다 on 인지 (아니면 node-up)
bash ~/fault-3.sh 1
echo o3 | kafka-console-producer.sh --bootstrap-server $BS --topic bill
```

나와야 할 화면 (예시)

```text
장애 1 준비 끝 — bill 토픽에 주문(o3)을 보내 보세요
WARN … on topic-partition bill-0, retrying (2 attempts left). Error: NOT_ENOUGH_REPLICAS
ERROR Error when sending message to topic bill with key: null, value: 2 bytes with error: …
… NotEnoughReplicasException: Messages are rejected since there are fewer in-sync replicas than required.
```

**확인** — o3 이 에러 없이 들어가고, 처음부터 읽을 때 o1 · o2 · o3 이 나오면 성공입니다.

**막히면** — 에러가 말하는 '필요한 수' 와 '지금 수' 를 각각 찾기 — 보는 순서 ① nodes ③ bill 의 Isr 와 Configs.

#### 정답 — 직접 찾아 본 뒤에 읽기

**원인** — bill 토픽의 min.insync.replicas 가 3 — 복제본 셋이 모두 ISR 에 있어야 acks=all 쓰기를 받습니다. b3 가 꺼져 ISR 이 1,2 둘뿐이라 리더가 NOT_ENOUGH_REPLICAS 로 거절합니다. min.insync 를 복제 계수와 같게 두면 브로커 하나만 내려가도 쓰기가 멈춥니다.

**단서** — 위 화면과 더 쳐 볼 명령에서 볼 곳

```text
c1:on  c2:on  c3:on  b1:on  b2:on  b3:off      ← nodes
Topic: bill  …  ReplicationFactor: 3  Configs: min.insync.replicas=3
        Topic: bill  Partition: 0  Leader: 1  Replicas: 3,1,2  Isr: 1,2  Elr: 3
```

**고치기**

```bash
node-up b3                                  # 당장 — 꺼진 브로커를 켜면 ISR 셋
kafka-configs.sh --bootstrap-server $BS --alter --entity-type topics --entity-name bill \
  --add-config min.insync.replicas=2          # 근본 — 복제 계수 3 이면 2
echo o3 | kafka-console-producer.sh --bootstrap-server $BS --topic bill
```

**함정** — **acks=1 로 보내면 들어가지만** — min.insync 는 acks=all 에만 적용되어 acks=1 쓰기는 받습니다. 그러면 리더 하나만 가진 채 확인되어 리더가 죽으면 잃을 수 있습니다 — 거절은 내구성 약속을 지키려는 것입니다.

**현업에서** — 복제 계수 3 이면 min.insync.replicas=2 로 둡니다 — 브로커 하나가 내려가도(점검 · 장애) 쓰기가 계속되고, 확인된 쓰기는 늘 두 곳 이상에 있습니다.

### 장애 2 읽기가 멈췄어요 (원인은 각자)

장애 스크립트 2 를 돌린 뒤 ledger 를 처음부터 읽습니다. 왜 안 오는지 찾아 다섯 건 모두 읽게 고칩니다.

```bash
bash ~/fault-3.sh 2
kafka-console-consumer.sh --bootstrap-server $BS --topic ledger --from-beginning      # 안 오면 Ctrl+C
```

나와야 할 화면 (예시)

```text
장애 2 준비 끝 — ledger 토픽을 처음부터 읽어 보세요
WARN … Connection to node -2 (localhost/127.0.0.1:9092) could not be established. …
                                         ← 한참 기다려도 아무것도 안 옴
^CProcessed a total of 0 messages
```

**확인** — l1 ~ l5 다섯 건이 모두 읽히면 성공입니다. 하나라도 빠지면 데이터를 잃은 것이라 실패입니다.

**막히면** — 보는 순서 ② --describe --unavailable-partitions · ③ 그 토픽의 Leader · Isr · Elr.

#### 정답 — 직접 찾아 본 뒤에 읽기

**원인** — ledger 의 복제본은 2 · 3 둘뿐인데, l4 · l5 를 가진 마지막 ISR 2 가 꺼져 있습니다. 켜진 3 은 l4 · l5 가 없는 뒤처진 복제본이라 리더가 될 수 없습니다. 리더가 없는(오프라인) 파티션은 읽기도 쓰기도 안 됩니다. 컨트롤러는 ELR 의 2 가 돌아오기를 기다립니다.

**단서** — 위 화면과 더 쳐 볼 명령에서 볼 곳

```text
        Topic: ledger  Partition: 0  Leader: none  Replicas: 2,3  Isr:   Elr: 2  LastKnownElr: 2
        Topic: u  Partition: 0  Leader: none  …      ← 실습 15 의 u 도 같은 이유
c1:on  c2:on  c3:on  b1:on  b2:off  b3:on      ← nodes
```

**고치기**

```bash
node-up b2                                  # l4 · l5 를 가진 복제본을 살린다
kafka-topics.sh --bootstrap-server $BS --describe --topic ledger      # Leader: 2  Isr: 2,3
kafka-console-consumer.sh --bootstrap-server $BS --topic ledger --from-beginning --max-messages 5
```

**함정** — **언클린 선출을 하면 바로 읽히지만** — 뒤처진 3 이 리더가 되어 l4 · l5 를 영영 잃습니다(실습 15). 2 를 살릴 수 있으면 기다리는 것이 맞고, 언클린은 2 의 디스크가 사라졌을 때 잃을 것을 알고 고르는 마지막 수단입니다.

**현업에서** — 복제 계수 3 · min.insync 2 로 두어 커밋된 데이터가 늘 둘 이상에 있게 하고, 오프라인 파티션이 하나라도 생기면 바로 알림이 가게 합니다(지표는 4회차).

---

## 클러스터가 이상할 때 보는 순서

위에서부터 차례로 봅니다. 명령은 모두 내 서버 안에서 칩니다.

| 순서 | 묻는 것 | 명령 | 볼 곳 |
|---|---|---|---|
| 1 | 누가 꺼졌나? | `nodes` | `off` 인 노드 |
| 2 | 복제가 덜 됐거나 리더가 없는 파티션이 있나? | `kafka-topics.sh --bootstrap-server $BS --describe --under-replicated-partitions` · 같은 명령에 `--unavailable-partitions` | 평소엔 빈 출력 — 나오면 그 토픽을 3 에서 |
| 3 | 그 토픽은? | `kafka-topics.sh --bootstrap-server $BS --describe --topic <토픽>` | `Leader`(none 이면 리더 없음) · `Isr` · `Elr` · `Configs`(min.insync.replicas) |
| 4 | 컨트롤러는? | `kafka-metadata-quorum.sh --bootstrap-controller $CS describe --status` | `LeaderId` · `CurrentVoters` |
| 5 | 노드가 무엇을 찍었나? | `tail -50 ~/cluster/logs/<노드>/server.log` | 마지막 `ERROR` · `WARN` |

자주 보는 말

| 화면 | 뜻 |
|---|---|
| `NOT_ENOUGH_REPLICAS` · `NotEnoughReplicasException` | ISR 이 `min.insync.replicas` 보다 적어 리더가 acks=all 쓰기를 거절 (읽기는 됨) |
| `Leader: none` | 리더가 없는(오프라인) 파티션 — 읽기도 쓰기도 안 됨. ISR · ELR 의 복제본이 돌아오기를 기다림 |
| `Elr: 3` | ISR 에서 빠졌지만 커밋된 것을 다 가진 리더 후보(ELR) |
| `Connection to node -2 (localhost/127.0.0.1:9092) could not be established` | 그 주소의 노드(여기선 `b2`)가 꺼져 있음 — 도구는 다음 주소로 넘어감 |
| `Truncating … below high watermark` | 언클린 선출 뒤 돌아온 복제본이 커밋됐던 레코드까지 잘라냄 |
| `PreferredLeaderNotAvailableException` | 선호 리더 브로커가 꺼져 있거나 아직 ISR 밖 — 켜고 따라잡은 뒤 다시 |

## 끝나고

켜 둔 프로그램을 `Ctrl+C` 로 다 끄고, 브로커 셋을 먼저 · 컨트롤러 셋을 나중에 끈 뒤 나옵니다. 브로커가 정상 종료하며 리더를 넘기려면 컨트롤러가 살아 있어야 합니다.

```bash
node-down b1 b2 b3
node-down c1 c2 c3
nodes
exit
```

4회차에도 같은 서버와 키 파일을 씁니다. 서버는 스터디(4회)가 끝나면 지워지고 키 파일도 쓸모가 없어지니, 그때 내 PC 의 `kafka-study` 폴더와 다운로드 폴더의 `kafka-study.zip` 을 지웁니다. 키 파일(`key.pem`)은 남에게 보내지 않습니다.

- Windows — `Remove-Item -Recurse -Force $HOME\kafka-study, $HOME\Downloads\kafka-study.zip`
- Mac — `rm -rf ~/kafka-study ~/Downloads/kafka-study.zip`
