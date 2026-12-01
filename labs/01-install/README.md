# 실습 1. 내 서버에 카프카를 직접 깔기

빈 서버에 자바(Amazon Corretto 21)와 카프카 4.4.0 을 깔고, 설정 한 줄을 고치고, 저장소를 포맷하고, 브로커를 켭니다. `sudo` 는 ① 한 번뿐이고 나머지는 `ec2-user` 그대로 칩니다.

명령은 모두 **내 서버 안**(프롬프트 `[ec2-user@내아이디 ~]$`)에서 칩니다. 아직 서버에 안 들어갔으면 [접속 가이드](../../docs/CONNECT.md) 부터. 단계마다 **할 일 → 명령 → 나와야 할 화면(예시) → 확인** 순서이고, 화면의 오프셋 · ID · 시각은 사람마다 다릅니다.

### ① Java 21 깔기

카프카 브로커는 자바 프로그램입니다. Amazon Corretto 21 을 깔고 판을 봅니다.

```bash
sudo dnf install -y java-21-amazon-corretto-headless     # 1분 안쪽
java -version
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `sudo dnf install -y` | 관리자 권한으로 설치 · -y = 묻지 않고 |
| `java-21-amazon-corretto-headless` | 아마존 자바 21 (화면 없는 서버용) |

나와야 할 화면 (예시)

```text
Complete!
[ec2-user@user1 ~]$ java -version
openjdk version "21.0.13.1" 2026-11-17 LTS
OpenJDK Runtime Environment Corretto-21.0.13.1.2 (build 21.0.13.1+2-LTS)
OpenJDK 64-Bit Server VM Corretto-21.0.13.1.2 (build 21.0.13.1+2-LTS, mixed mode, sharing)
```

**확인** — openjdk version "21… 이 나오면 됩니다. 카프카 4.x 브로커는 자바 17 이상에서만 뜹니다.

**막히면** — 판 번호(21.0.x)는 달라도 됩니다 · Complete! 전에 멈춰 보이면 1분 더 기다리기.

### ② 카프카 받고 확인

아파치 공식 주소에서 카프카 4.4.0 을 받고, 받은 파일이 공식 파일과 같은지 지문(sha512)으로 봅니다.

```bash
curl -fO https://dlcdn.apache.org/kafka/4.4.0/kafka_2.13-4.4.0.tgz     # 약 130MB · -f = 실패면 멈춤
sha512sum kafka_2.13-4.4.0.tgz | cut -c1-16                            # 지문 앞 16글자
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `curl -fO <주소>` | 내려받기 · -O 원래 이름 · -f 실패면 멈춤 |
| `sha512sum … \| cut -c1-16` | 파일 지문을 계산해 앞 16글자만 |

나와야 할 화면 (예시)

```text
  % Total    % Received % Xferd  Average Speed  Time    Time    Time   Current
100 129.0M 100 129.0M   0      0 447.4M      0                 0   ← 1초 안에 끝남
[ec2-user@user1 ~]$ sha512sum kafka_2.13-4.4.0.tgz | cut -c1-16
f5ceba8a265ab6bb
```

**확인** — f5ceba8a265ab6bb 가 나오면 공식 파일과 같습니다. 2.13 은 카프카를 만든 스칼라 판, 4.4.0 이 카프카 판입니다.

**막히면** — curl: (22) … 404 면 주소의 dlcdn.apache.org/kafka 를 archive.apache.org/dist/kafka 로 바꿔 다시.

### ③ 풀고 PATH 에 넣기

압축을 ~/kafka 로 풀고, 카프카 명령(bin)을 어디서든 칠 수 있게 PATH 에 넣습니다.

```bash
tar -xzf kafka_2.13-4.4.0.tgz && mv kafka_2.13-4.4.0 ~/kafka
echo 'export PATH=$PATH:$HOME/kafka/bin' >> ~/.bashrc && source ~/.bashrc
ls ~/kafka; kafka-topics.sh --version
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `tar -xzf` | .tgz 묶음 풀기 |
| `&&` | 앞 명령이 성공해야 뒤 명령을 |
| `>> ~/.bashrc` | 파일 끝에 덧붙임 (> 는 덮어씀) |
| `source ~/.bashrc` | 고친 설정을 지금 탭에 바로 적용 |
| `kafka-topics.sh --version` | 카프카 판 확인 (PATH 가 잡혔나) |

나와야 할 화면 (예시)

```text
[ec2-user@user1 ~]$ ls ~/kafka; kafka-topics.sh --version
LICENSE  NOTICE  bin  config  libs  licenses  site-docs
4.4.0
```

**확인** — 4.4.0 이 나오면 됩니다. bin 은 명령, config 는 설정 파일, libs 는 자바 라이브러리가 든 폴더입니다.

**막히면** — command not found 면 source ~/.bashrc 를 다시 · 새 탭은 열 때 저절로 읽습니다.

### ④ 설정 한 줄 고치고 읽기

데이터를 쌓을 폴더(log.dirs)를 홈 아래로 바꾸고, 오늘 쓰는 설정 여섯 줄을 읽습니다.

```bash
sed -i 's|^log.dirs=.*|log.dirs=/home/ec2-user/kafka-data|' ~/kafka/config/server.properties
grep -E '^(process.roles|node.id|listeners|advertised.listeners|log.dirs|num.partitions)=' \
  ~/kafka/config/server.properties
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `sed -i 's\|찾을\|바꿀\|'` | 파일 안 글자를 그 자리에서 바꿈 |
| `grep -E '^(…)='` | 그 이름으로 시작하는 줄만 보기 |
| `\` | 줄 끝 — 다음 줄로 이어지는 한 명령 |

나와야 할 화면 (예시)

```text
process.roles=broker,controller              ← 한 프로세스가 브로커 + 컨트롤러
node.id=1                                    ← 이 서버의 번호
listeners=PLAINTEXT://:9092,CONTROLLER://:9093   ← 9092 는 클라이언트용 · 9093 은 컨트롤러용
advertised.listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093
   ↑ 남에게 '이 주소로 찾아와' 하고 알려 주는 주소 · 지금은 이 서버 안에서만 통함 (실습 5 에서 바꿈)
log.dirs=/home/ec2-user/kafka-data           ← 방금 바꾼 줄
num.partitions=1                             ← 파티션 수를 안 정하면 1
```

**확인** — log.dirs 가 /home/ec2-user/kafka-data 로 바뀌었으면 됩니다. 기본값 /tmp 는 재부팅 때 지워질 수 있는 임시 폴더입니다.

### ⑤ 저장소 포맷

클러스터 ID 를 하나 만들고, 그 ID 로 데이터 폴더를 포맷합니다 (디스크 포맷과 비슷한 첫 준비).

```bash
KAFKA_CLUSTER_ID=$(kafka-storage.sh random-uuid); echo $KAFKA_CLUSTER_ID
kafka-storage.sh format --standalone -t $KAFKA_CLUSTER_ID -c ~/kafka/config/server.properties
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `KAFKA_CLUSTER_ID=$( … )` | 명령 결과를 변수에 담음 |
| `kafka-storage.sh random-uuid` | 클러스터 ID 를 새로 만듦 |
| `format --standalone` | 컨트롤러가 나 하나인 저장소로 포맷 |
| `-t · -c` | 클러스터 ID · 설정 파일 |

나와야 할 화면 (예시)

```text
pJ5A_mfPRGqNyA5gjJUiUw                       ← 클러스터 ID (사람마다 다름)
Bootstrap metadata: BootstrapMetadata(records=[ApiMessageAndVersion(FeatureLevelRecord(…
Formatting dynamic metadata voter directory /home/ec2-user/kafka-data with metadata.version 4.4-IV2.
```

**확인** — Formatting … /home/ec2-user/kafka-data … 가 나오면 됩니다. --standalone 은 '컨트롤러가 나 하나' 라는 뜻입니다.

**막히면** — expected one argument 면 두 줄을 같은 탭에서 다시 · Invalid cluster.id · already formatted 면 이미 한 것.

### ⑥ 브로커 켜기

브로커를 뒤에서 켜고, 로그에서 떴다는 줄을 찾고, 데이터 폴더에 새겨진 ID 를 봅니다.

```bash
kafka-server-start.sh -daemon ~/kafka/config/server.properties      # -daemon = 뒤에서 켜기
sleep 10; grep "Kafka Server started" ~/kafka/logs/server.log
cat ~/kafka-data/meta.properties
```

**명령 풀이** (이 단계에서 새로 볼 것)

| 조각 | 뜻 |
|---|---|
| `sleep 10` | 10초 기다림 |
| `cat 파일` | 파일 내용을 그대로 보기 |

나와야 할 화면 (예시)

```text
[2026-11-30 08:51:46,262] INFO [KafkaRaftServer nodeId=1] Kafka Server started (kafka.server.KafkaRaftServer)
[ec2-user@user1 ~]$ cat ~/kafka-data/meta.properties
#
#Mon Nov 30 08:51:40 UTC 2026                  ← 만든 시각 · 서버 시계는 UTC (한국 −9시간)
cluster.id=pJ5A_mfPRGqNyA5gjJUiUw              ← ⑤ 의 ID
directory.id=oH3Iy8VZQWq6A73Tsgli_Q
node.id=1
version=1
```

**확인** — Kafka Server started 가 보이면 내 서버의 9092 에서 브로커가 기다리고 있습니다.

**막히면** — 아무것도 안 나오면 10초 뒤 grep 줄만 다시 · ERROR 가 보이면 tail -20 ~/kafka/logs/server.log.

[전체 한 장으로 보기 — HANDS_ON_1.md](../../HANDS_ON_1.md) · [실습 2 →](../02-topic/README.md)
