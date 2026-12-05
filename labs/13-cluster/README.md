# 실습 13. 노드 여섯으로 클러스터 만들기 — KRaft

내 서버 한 대에 컨트롤러 셋(`c1` ~ `c3`)과 브로커 셋(`b1` ~ `b3`)을 띄웁니다. 설정 파일을 보고, 여섯을 같은 클러스터 ID 로 포맷하고, 컨트롤러 셋을 투표자로 묶은 뒤 브로커 셋을 붙입니다. 마지막에 액티브 컨트롤러를 죽여 다른 컨트롤러가 이어받는 것을 봅니다.

명령은 모두 **내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다. 아직 서버에 안 들어갔으면 [접속 가이드](../../docs/CONNECT.md) 부터. 단계마다 **할 일 → 명령 → 나와야 할 화면(예시) → 확인** 순서이고, 명령 아래 **명령 풀이** 표(조각마다 뜻 · 이렇게 치는 이유)가 있습니다. 화면의 오프셋 · ID · 시각은 사람마다 다릅니다.

> **처음이거나 서버가 새것이면** — 내 서버에서 아래 세 줄(실습 0 ② 와 같음)로 자바 · 카프카 · 노드 여섯 설정 · 도우미를 갖춘 뒤 실습 13 을 시작합니다([solutions/ready-3.sh](../../solutions/ready-3.sh) · 이미 있는 것은 건너뜀).
>
> ```bash
> curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/ready-3.sh
> bash ready-3.sh
> source ~/.bashrc
> ```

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
| `ls ~/cluster` | 노드마다 설정 파일 하나(`c1.properties` …)와 도우미 `nodes.sh`, 로그 폴더 `logs` 가 있습니다. 데이터 폴더(`c1` · `b1` …)는 다음 단계의 포맷이 만듭니다. |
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
| `--no-initial-controllers` | 나중에 더할 컨트롤러로 포맷합니다. 켜지면 투표권 없이 관찰자로 시작하고, `add-controller` 로 투표자가 됩니다. |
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
| `node-up c1 c2 c3` | 도우미 — 노드마다 `kafka-server-start.sh -daemon <설정>` 으로 백그라운드로 켜고, 로그에 'Kafka Server started' 가 찍힐 때까지 기다립니다. 힙은 컨트롤러 160MB · 브로커 384MB 로 줄여 둡니다(한 서버에 여섯을 띄우려고). 로그는 `~/cluster/logs/`<노드>`/`. |
| `--bootstrap-controller $CS` | `$CS` 는 컨트롤러 셋 주소(`localhost:9191,localhost:9192,localhost:9193`)입니다. `kafka-metadata-quorum.sh` 는 브로커가 아니라 컨트롤러에게 직접 묻습니다 — 컨트롤러 하나가 꺼져 있어도 나머지 주소로 이어집니다. |
| `describe --status` | 쿼럼 요약 — `LeaderId`(액티브 컨트롤러) · `LeaderEpoch`(리더가 바뀔 때마다 느는 번호) · `CurrentVoters`(투표자) · `CurrentObservers`(관찰자). |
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

### ④ 브로커 셋 켜기 — 관찰자로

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
| `node-kill c1` | 도우미 — 그 노드를 `kill -9` 로 정리할 틈 없이 죽입니다(전원이 나간 것처럼). LeaderId 가 101 이 아니면 그 번호에 맞는 노드(102 → c2 · 103 → c3)를 죽입니다. |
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

[전체 한 장으로 보기 — HANDS_ON_3.md](../../HANDS_ON_3.md) · [실습 14 →](../14-leader/README.md)
