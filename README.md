# 카프카 스터디 실습

『Kafka: The Definitive Guide』 스터디 실습 저장소입니다. 1회차(아키텍처 · 브로커 · 토픽 · 파티션 · 오프셋 · 프로듀서 · 컨슈머 · 컨슈머 그룹)는 실습 1 ~ 6, 2회차(전달 보장 · 커밋 · 트랜잭션 · 리밸런스 · 재시도 · DLQ)는 실습 7 ~ 12, 3회차(클러스터 · 복제 · 장애 복구)는 실습 13 ~ 18 입니다. 사람마다 서버(EC2 · Amazon Linux 2023) 한 대를 받아, 빈 서버에 카프카 4.4.0 을 직접 깔고 실습합니다.

## 시작 전에

1. 1:1 로 받은 `kafka-study.zip` 을 **다운로드 폴더**에 저장합니다. 이 저장소의 파일과 내 서버 접속 파일(열쇠 `key.pem` · 주소 `ssh_config`)이 들어 있습니다. git 은 필요 없습니다.
2. [접속 가이드](docs/CONNECT.md) 대로 내 PC(Windows · Mac)에 맞는 두 줄을 칩니다.
3. 프롬프트가 `[ec2-user@내아이디 ~]$` 로 바뀌면 준비 끝입니다. 실습 명령은 전부 **내 서버 안**에서 칩니다.
4. 터미널은 Windows 는 **Windows Terminal + PowerShell**, Mac 은 기본 **터미널**입니다. 막히면 [접속 가이드](docs/CONNECT.md) 의 '막히면', 자주 쓰는 명령은 [치트시트](docs/CHEATSHEET.md).

## 실습 순서

1회차를 한 장으로 따라 하려면 **[HANDS_ON_1.md](HANDS_ON_1.md)**, 실습 하나씩 보려면 아래 `labs/` 입니다. 내용은 같습니다. 단계마다 칠 명령과 나와야 할 화면이 있습니다. 장으로 넘겨 보는 PDF 는 [docs/HANDS_ON_1.pdf](docs/HANDS_ON_1.pdf).

1. [labs/01-install](labs/01-install) — 빈 서버에 Java 21 · 카프카 4.4.0 깔고, 설정 한 줄 · 포맷 · 브로커 켜기
2. [labs/02-topic](labs/02-topic) — 토픽 만들고 디스크의 파티션 폴더 보기, 보내고 읽기, 끝 오프셋, .log 파일 안
3. [labs/03-key](labs/03-key) — 키 없이 · 키 붙여서, 파티션을 늘리면 같은 키가 어디로, 많이 보내기
4. [labs/04-group](labs/04-group) — 한 그룹에 컨슈머 둘, 하나가 나가면, 다른 그룹, 랙, 처음으로 되돌리기
5. [labs/05-together](labs/05-together) — 다 같이 kafka-host 서버의 브로커에 한 그룹으로, 내 서버에서 그룹 보기
6. [labs/06-fix-it](labs/06-fix-it) — 고장의 원인 찾기 (보냈는데 안 와요 · 둘 중 하나만 일해요 · 먼저 끝났으면 보낸 것이 사라졌어요)

2회차를 한 장으로 따라 하려면 **[HANDS_ON_2.md](HANDS_ON_2.md)** (PDF 는 [docs/HANDS_ON_2.pdf](docs/HANDS_ON_2.pdf)), 실습 하나씩은 아래입니다. 2회차는 실습 0 의 준비 스크립트 한 줄(`solutions/ready-2.sh`)이면 어느 실습이든 시작할 수 있습니다.

7. [labs/07-retry](labs/07-retry) — 브로커가 잠깐 죽어도: 프로듀서가 기다렸다 보내는 것, 기다리는 시간을 줄이면 실패가 콜백으로
8. [labs/08-commit](labs/08-commit) — 죽으면 중복, 또는 누락: 자동 커밋 · 처리 뒤 오프셋 커밋 · 처리 전 오프셋 커밋
9. [labs/09-transaction](labs/09-transaction) — 어보트된 레코드는 누가 읽나: 트랜잭션 · read_committed · 열린 트랜잭션
10. [labs/10-rebalance](labs/10-rebalance) — 리밸런스를 눈으로: eager · cooperative · 새 그룹 프로토콜 · 처리가 느리면
11. [labs/11-dlq](labs/11-dlq) — 실패한 레코드를 DLQ 로: 세 번 시도하고 DLQ 로 · 헤더 · DLQ 재처리(redrive)
12. [labs/12-fix-it](labs/12-fix-it) — 장애 찾기 (랙이 줄지 않아요 · read_committed 가 멈췄어요 · 먼저 끝났으면 다시 켜면 한동안 안 와요)

3회차를 한 장으로 따라 하려면 **[HANDS_ON_3.md](HANDS_ON_3.md)** (PDF 는 [docs/HANDS_ON_3.pdf](docs/HANDS_ON_3.pdf)), 실습 하나씩은 아래입니다. 3회차는 내 서버 한 대에 컨트롤러 셋 · 브로커 셋, 모두 여섯 노드로 클러스터를 꾸립니다. 실습 0 의 준비 스크립트(`solutions/ready-3.sh`)가 노드 설정과 도우미(`node-up` · `node-down` · `node-kill` · `nodes`)를 깝니다.

13. [labs/13-cluster](labs/13-cluster) — 노드 여섯으로 클러스터: 포맷 · 컨트롤러 셋을 투표자로 · 브로커 셋 · 액티브 컨트롤러 죽이기
14. [labs/14-leader](labs/14-leader) — 브로커가 꺼지면: 리더 · ISR 이 바뀌는 것, 정상 종료와 강제 종료, 선호 리더
15. [labs/15-durability](labs/15-durability) — 쓰기 거절 · 데이터 잃기: min.insync.replicas · 리더 없는 파티션 · 언클린 선출
16. [labs/16-storage](labs/16-storage) — 파티션은 파일이다: 데이터 폴더 · 세그먼트 · kafka-dump-log · 컴팩션 · 툼스톤
17. [labs/17-reassign](labs/17-reassign) — 새 브로커로 옮기기: 재배치 계획 · 스로틀 걸고 옮기기 · 선호 리더 · 복제 계수 늘리기
18. [labs/18-fix-it](labs/18-fix-it) — 장애 찾기 (주문이 안 들어가요 · 읽기가 멈췄어요 · 먼저 끝났으면 브로커 하나가 놀아요)

## 뒤처졌을 때

앞 실습을 한 번에 해 두는 스크립트가 [solutions/catch-up.sh](solutions/catch-up.sh) 에 있습니다. 내 서버에서 지금 시작할 실습 번호를 주고 돌립니다. 이미 한 것은 건너뜁니다.

```bash
curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/catch-up.sh
bash catch-up.sh 3          # 실습 3 부터 할 수 있게 = 실습 1 · 2 를 해 둠 (빈 서버에서 1분쯤)
source ~/.bashrc            # 지금 탭에서 kafka- 명령을 쓰려면 (새 탭은 저절로)
```

실습 4 · 5 · 6 은 실습 3 까지 해 두면 시작할 수 있습니다. 실습 6 은 고장마다 바로 아래에 정답이 있습니다 — 먼저 직접 찾아 본 뒤에 읽으세요.

2회차는 [solutions/ready-2.sh](solutions/ready-2.sh) 하나로 같은 출발점(자바 21 · 카프카 4.4.0 · 브로커 켜짐 · `~/code` 에 2회차 자바 파일 다섯)이 됩니다. 빈 서버든 1회차에 쓰던 서버든 같고, 이미 있는 것은 건너뜁니다.

```bash
curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/ready-2.sh
bash ready-2.sh             # 빈 서버면 1 ~ 2분
source ~/.bashrc
```

3회차는 [solutions/ready-3.sh](solutions/ready-3.sh) 로 같은 출발점(자바 21 · 카프카 4.4.0 · 노드 여섯 설정 · 도우미)이 됩니다. 실습 13 을 건너뛰거나 클러스터가 망가졌으면 `--fresh` 를 붙입니다 — 노드 여섯을 지우고 포맷 · 켜기 · 투표자 더하기까지 한 번에 합니다.

```bash
curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/ready-3.sh
bash ready-3.sh             # 노드 설정 · 도우미만 (포맷 · 켜기는 실습 13 에서 직접)
bash ready-3.sh --fresh     # 실습 14 ~ 18 부터 시작할 때 — 클러스터를 처음부터
source ~/.bashrc
```

## 실습 코드

[code/](code) 는 스터디의 코드 장에 나온 자바 프로듀서 · 컨슈머입니다. 빌드 없이 내 서버에서 바로 돌려 볼 수 있습니다(실습 1 · 2 ① 뒤). 2회차 실습 7 ~ 12 의 프로그램 다섯(TickProducer · CommitDemo · TxDemo · RebalanceDemo · DlqConsumer)도 여기 있습니다.

```text
send() returned                              ← send() 가 먼저 돌아오고
partition=0 offset=12                        ← 결과는 콜백으로
```

## 열쇠는 저장소에 없습니다

- `key.pem` · `ssh_config` 는 사람마다 다르고 **압축에만** 있습니다. 남에게 보내거나 어디에 올리지 않습니다.
- 스터디가 끝나면 서버가 지워지고 열쇠도 쓸모가 없어집니다. 내 PC 의 `kafka-study` 폴더와 다운로드 폴더의 `kafka-study.zip` 을 지웁니다.
