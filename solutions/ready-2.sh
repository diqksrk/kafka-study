#!/usr/bin/env bash
# 카프카 스터디 2회차 — 실습 0: 준비 (내 서버 안에서 칩니다)
#
#   curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/ready-2.sh
#   bash ready-2.sh             # 빈 서버면 1 ~ 2분, 1회차에 쓰던 서버면 몇 초
#   source ~/.bashrc            # 지금 탭에서 kafka- 명령을 쓰려면 (새 탭은 저절로)
#
# - 빈 서버면: 1회차 실습 1 과 같은 명령으로 Java 21 · 카프카 4.4.0 을 깔고, 포맷하고, 브로커를 켭니다.
# - 1회차에 쓰던 서버면: 있는 것은 건너뛰고, 브로커가 꺼져 있으면 켭니다. 1회차 토픽은 그대로 둡니다.
# - 2회차 자바 파일 다섯을 ~/code 에 받습니다 (서버에 git 이 없어서 curl 로).
# - 여러 번 돌려도 됩니다.
set -euo pipefail

BS="--bootstrap-server localhost:9092"
RAW=https://raw.githubusercontent.com/diqksrk/kafka-study/main
TGZ=kafka_2.13-4.4.0.tgz
URL=https://dlcdn.apache.org/kafka/4.4.0/$TGZ
URL_OLD=https://archive.apache.org/dist/kafka/4.4.0/$TGZ   # 4.4.1 이 나와 dlcdn 에서 내려가면
SHA16=f5ceba8a265ab6bb
export PATH=$PATH:$HOME/kafka/bin

step() { echo; echo "== $*"; }

step "Java 21"
if java -version 2>&1 | grep -q 'version "21'; then
  echo "   이미 있음"
else
  sudo dnf install -y -q java-21-amazon-corretto-headless
fi
java -version 2>&1 | head -1

step "카프카 4.4.0 (~/kafka)"
if [ -x "$HOME/kafka/bin/kafka-topics.sh" ]; then
  echo "   이미 있음"
else
  cd "$HOME"
  [ -s "$TGZ" ] || curl -fsSO "$URL" || curl -fsSO "$URL_OLD"
  if [ "$(sha512sum "$TGZ" | cut -c1-16)" != "$SHA16" ]; then
    echo "   지문이 다릅니다 — rm ~/$TGZ 후 다시 돌리기"; exit 1
  fi
  tar -xzf "$TGZ"
  mv kafka_2.13-4.4.0 "$HOME/kafka"
fi
grep -q 'kafka/bin' "$HOME/.bashrc" || echo 'export PATH=$PATH:$HOME/kafka/bin' >> "$HOME/.bashrc"
kafka-topics.sh --version

step "데이터 폴더 (log.dirs) · 포맷"
sed -i 's|^log.dirs=.*|log.dirs=/home/ec2-user/kafka-data|' "$HOME/kafka/config/server.properties"
if [ -f "$HOME/kafka-data/meta.properties" ]; then
  echo "   이미 포맷함"
else
  KAFKA_CLUSTER_ID=$(kafka-storage.sh random-uuid)
  kafka-storage.sh format --standalone -t "$KAFKA_CLUSTER_ID" -c "$HOME/kafka/config/server.properties"
fi

step "브로커 켜기"
# 켜져 있는지는 브로커가 실제로 답하는지로 본다 (프로세스 이름 검색은 다른 명령줄에 걸릴 수 있음)
if timeout 10 kafka-topics.sh $BS --list > /dev/null 2>&1; then
  echo "   이미 켜져 있음"
else
  kafka-server-start.sh -daemon "$HOME/kafka/config/server.properties"
  for _ in $(seq 1 30); do
    if timeout 10 kafka-topics.sh $BS --list > /dev/null 2>&1; then break; fi
    sleep 2
  done
fi
if ! timeout 10 kafka-topics.sh $BS --list > /dev/null 2>&1; then
  echo "   브로커가 뜨지 않았습니다 — tail -20 ~/kafka/logs/server.log"; exit 1
fi
echo "   브로커가 localhost:9092 에서 기다립니다"

step "1회차 설정 파일 둘 (읽을 때 파티션 · 오프셋 · 키 보이기 / 보낼 때 키:값)"
printf "print.partition=true\nprint.offset=true\nprint.key=true\n" > "$HOME/show.properties"
printf "parse.key=true\nkey.separator=:\n" > "$HOME/key.properties"
echo "   ~/show.properties · ~/key.properties"

step "2회차 자바 파일 → ~/code"
mkdir -p "$HOME/code"
for f in TickProducer CommitDemo TxDemo RebalanceDemo DlqConsumer; do
  curl -fsSL -o "$HOME/code/$f.java" "$RAW/code/$f.java"
done
echo "   $(ls "$HOME/code" | tr '\n' ' ')"

echo
echo "준비 끝. 이 탭에서 kafka- 명령이 'command not found' 면: source ~/.bashrc"
