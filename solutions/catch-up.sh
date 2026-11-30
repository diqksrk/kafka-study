#!/usr/bin/env bash
# 카프카 스터디 1회차 — 뒤처졌을 때: 앞 실습까지 한 번에 해 두기 (내 서버 안에서 칩니다)
#
#   curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/catch-up.sh
#   bash catch-up.sh 3          # 실습 3 을 시작할 수 있게 = 실습 1 · 2 를 해 둠
#   source ~/.bashrc            # 지금 탭에서 kafka- 명령을 쓰려면 (새 탭은 저절로)
#
# - 숫자 = 지금 시작할 실습 번호 (2 ~ 6). 실습 4 · 5 · 6 은 실습 3 까지 해 두면 시작할 수 있습니다.
# - 이미 한 것은 건너뜁니다. 여러 번 돌려도 됩니다.
# - 실습 가이드와 같은 명령을 그대로 칩니다. 무엇을 하는지는 labs/ 의 README 에 있습니다.
set -euo pipefail

N=${1:-}
case "$N" in
  2|3|4|5|6) ;;
  *) echo "지금 시작할 실습 번호를 숫자로 주세요 (2 ~ 6). 예: bash catch-up.sh 3"; exit 1 ;;
esac

BS="--bootstrap-server localhost:9092"
TGZ=kafka_2.13-4.4.0.tgz
URL=https://dlcdn.apache.org/kafka/4.4.0/$TGZ
URL_OLD=https://archive.apache.org/dist/kafka/4.4.0/$TGZ   # 4.4.1 이 나와 dlcdn 에서 내려가면
SHA16=f5ceba8a265ab6bb
export PATH=$PATH:$HOME/kafka/bin

step() { echo; echo "== $*"; }

topic_exists() { kafka-topics.sh $BS --list 2>/dev/null | grep -qx "$1"; }

lab1() {
  step "실습 1 ① Java 21"
  if java -version 2>&1 | grep -q 'version "21'; then
    echo "   이미 있음"
  else
    sudo dnf install -y -q java-21-amazon-corretto-headless
  fi
  java -version 2>&1 | head -1

  step "실습 1 ② ③ 카프카 받고 풀기"
  if [ -x "$HOME/kafka/bin/kafka-topics.sh" ]; then
    echo "   이미 있음 (~/kafka)"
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

  step "실습 1 ④ log.dirs 를 홈 아래로"
  sed -i 's|^log.dirs=.*|log.dirs=/home/ec2-user/kafka-data|' "$HOME/kafka/config/server.properties"
  grep '^log.dirs=' "$HOME/kafka/config/server.properties"

  step "실습 1 ⑤ 저장소 포맷"
  if [ -f "$HOME/kafka-data/meta.properties" ]; then
    echo "   이미 포맷함"
  else
    KAFKA_CLUSTER_ID=$(kafka-storage.sh random-uuid)
    kafka-storage.sh format --standalone -t "$KAFKA_CLUSTER_ID" -c "$HOME/kafka/config/server.properties"
  fi

  step "실습 1 ⑥ 브로커 켜기"
  # 켜져 있는지는 브로커가 실제로 답하는지로 본다 (프로세스 이름 검색은 다른 명령줄에 걸릴 수 있음)
  if timeout 10 kafka-topics.sh $BS --list > /dev/null 2>&1; then
    echo "   이미 켜져 있음"
  else
    kafka-server-start.sh -daemon "$HOME/kafka/config/server.properties"
  fi
  for _ in $(seq 1 30); do
    if timeout 10 kafka-topics.sh $BS --list > /dev/null 2>&1; then break; fi
    sleep 2
  done
  if ! timeout 10 kafka-topics.sh $BS --list > /dev/null 2>&1; then
    echo "   브로커가 뜨지 않았습니다 — tail -20 ~/kafka/logs/server.log"; exit 1
  fi
  echo "   브로커가 localhost:9092 에서 기다립니다"
}

lab2() {
  step "실습 2 ① ③ 토픽 orders 와 세 줄"
  if topic_exists orders; then
    echo "   이미 있음"
  else
    kafka-topics.sh $BS --create --topic orders --partitions 3
    printf "hello\nkafka\nstudy\n" | kafka-console-producer.sh $BS --topic orders
  fi
  step "실습 2 ④ 보기 설정 ~/show.properties"
  printf "print.partition=true\nprint.offset=true\nprint.key=true\n" > "$HOME/show.properties"
  kafka-get-offsets.sh $BS --topic orders
}

lab3() {
  step "실습 3 ② 키 설정 ~/key.properties"
  printf "parse.key=true\nkey.separator=:\n" > "$HOME/key.properties"
  if topic_exists resize; then
    echo "   실습 3 ① ~ ④ 는 이미 함 (토픽 resize 가 있음)"
  else
    step "실습 3 ① ② 키 없이 열 줄 · 키 붙여서 여섯 줄"
    seq 1 10 | kafka-console-producer.sh $BS --topic orders
    printf "kang:cart\nhan:cart\nkim:cart\nkang:pay\nhan:pay\nkim:pay\n" | \
      kafka-console-producer.sh $BS --topic orders --reader-config "$HOME/key.properties"
    step "실습 3 ③ ④ 토픽 resize (3 → 4)"
    kafka-topics.sh $BS --create --topic resize --partitions 3
    printf "kang:1\nhan:1\nkim:1\n" | kafka-console-producer.sh $BS --topic resize --reader-config "$HOME/key.properties"
    kafka-topics.sh $BS --alter --topic resize --partitions 4
    printf "kang:2\nhan:2\nkim:2\n" | kafka-console-producer.sh $BS --topic resize --reader-config "$HOME/key.properties"
  fi
  if topic_exists spread; then
    echo "   실습 3 ⑤ 는 이미 함 (토픽 spread 가 있음)"
  else
    step "실습 3 ⑤ 토픽 spread 에 3만 건"
    kafka-topics.sh $BS --create --topic spread --partitions 3
    kafka-producer-perf-test.sh --topic spread --num-records 30000 --record-size 100 --throughput -1 \
      --command-property bootstrap.servers=localhost:9092
  fi
  kafka-get-offsets.sh $BS --topic orders
}

lab1
if [ "$N" -ge 3 ]; then lab2; fi
if [ "$N" -ge 4 ]; then lab3; fi

echo
echo "끝. 이제 실습 $N 부터 하면 됩니다. 이 탭에서 kafka- 명령이 'command not found' 면: source ~/.bashrc"
