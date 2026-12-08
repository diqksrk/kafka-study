#!/usr/bin/env bash
# 카프카 스터디 3회차 — 실습 0: 준비 (내 서버 안에서 칩니다)
#
#   curl -fsSLO https://raw.githubusercontent.com/diqksrk/kafka-study/main/solutions/ready-3.sh
#   bash ready-3.sh             # 빈 서버면 1 ~ 2분, 1 · 2회차에 쓰던 서버면 몇 초
#   source ~/.bashrc            # 지금 탭에서 kafka- 명령 · 헬퍼(node-up …)를 쓰려면 (새 탭은 저절로)
#
# - 빈 서버면: 1회차 실습 1 과 같은 명령으로 Java 21 · 카프카 4.4.0 을 설치합니다. 있으면 건너뜁니다.
# - 1 · 2회차 브로커(하나짜리)가 켜져 있으면 끕니다 — 포트 9092 · 9093 을 오늘 노드가 씁니다. 데이터(~/kafka-data)는 그대로.
# - ~/cluster 에 노드 여섯(컨트롤러 c1 ~ c3 · 브로커 b1 ~ b3)의 설정 파일과 헬퍼(nodes.sh)를 만들고,
#   ~/fault-3.sh(실습 16 장애 만들기)를 받습니다. 노드를 포맷하고 켜는 것은 실습 13 에서 직접 합니다.
# - 여러 번 돌려도 됩니다. 이미 포맷한 노드의 데이터는 건드리지 않습니다.
#
#   bash ready-3.sh --fresh     # 노드 여섯을 지우고 처음부터 포맷 · 켜기까지 한 번에 (실습 13 을 건너뛰거나 클러스터가 망가졌을 때)
set -euo pipefail

RAW=https://raw.githubusercontent.com/diqksrk/kafka-study/main
TGZ=kafka_2.13-4.4.0.tgz
URL=https://dlcdn.apache.org/kafka/4.4.0/$TGZ
URL_OLD=https://archive.apache.org/dist/kafka/4.4.0/$TGZ   # 4.4.1 이 나와 dlcdn 에서 내려가면
SHA16=f5ceba8a265ab6bb
CL=$HOME/cluster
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
    echo "   체크섬이 다릅니다 — rm ~/$TGZ 후 다시 돌리기"; exit 1
  fi
  tar -xzf "$TGZ"
  mv kafka_2.13-4.4.0 "$HOME/kafka"
fi
grep -q 'kafka/bin' "$HOME/.bashrc" || echo 'export PATH=$PATH:$HOME/kafka/bin' >> "$HOME/.bashrc"
kafka-topics.sh --version
command -v pgrep > /dev/null || sudo dnf install -y -q procps-ng

step "1 · 2회차 브로커 끄기 (포트 9092 · 9093 비우기)"
OLD=$(pgrep -f '[k]afka/config/server\.properties' || true)
if [ -n "$OLD" ]; then
  kill -TERM $OLD
  for _ in $(seq 1 60); do pgrep -f '[k]afka/config/server\.properties' > /dev/null || break; sleep 1; done
  echo "   껐습니다 (데이터 ~/kafka-data 는 그대로 · 다시 켤 일은 없습니다)"
else
  echo "   켜져 있지 않음"
fi

step "노드 여섯 설정 (~/cluster)"
mkdir -p "$CL/logs"
write_conf() {   # 이름 역할 node.id 리스너 포트
  local name=$1 role=$2 id=$3 lis=$4 port=$5
  cat > "$CL/$name.properties" <<EOF
# kafka-study session 3 node config (made by ready-3.sh)
process.roles=$role
node.id=$id
listeners=$lis://:$port
advertised.listeners=$lis://localhost:$port
log.dirs=$CL/$name
controller.quorum.bootstrap.servers=localhost:9191,localhost:9192,localhost:9193
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
EOF
}
for i in 1 2 3; do
  write_conf "c$i" controller "10$i" CONTROLLER "919$i"
  write_conf "b$i" broker "$i" PLAINTEXT "909$i"
done
echo "   $(cd "$CL" && ls *.properties | tr '\n' ' ')"

step "헬퍼 (node-up · node-down · node-kill · nodes · \$BS) · 장애 스크립트"
curl -fsSL -o "$CL/nodes.sh" "$RAW/solutions/nodes.sh"
curl -fsSL -o "$HOME/fault-3.sh" "$RAW/solutions/fault-3.sh"
grep -q 'cluster/nodes.sh' "$HOME/.bashrc" || echo '[ -f ~/cluster/nodes.sh ] && source ~/cluster/nodes.sh' >> "$HOME/.bashrc"
# 1회차 설정 파일 둘 (보낼 때 키:값 / 읽을 때 파티션 · 오프셋 · 키 보이기) — 4회차 컴팩션 실습이 씀 (3회차 실습은 안 씀)
printf "parse.key=true\nkey.separator=:\n" > "$HOME/key.properties"
printf "print.partition=true\nprint.offset=true\nprint.key=true\n" > "$HOME/show.properties"
echo "   ~/cluster/nodes.sh · ~/fault-3.sh · ~/key.properties · ~/show.properties"

if [ "${1:-}" = "--fresh" ]; then
  step "--fresh: 노드 여섯을 지우고 포맷 · 켜기 · 투표자 더하기"
  # shellcheck disable=SC1091
  source "$CL/nodes.sh"
  for n in b1 b2 b3 c1 c2 c3; do node-kill "$n" > /dev/null; done
  sleep 2
  rm -rf "$CL"/c1 "$CL"/c2 "$CL"/c3 "$CL"/b1 "$CL"/b2 "$CL"/b3
  CID=$(kafka-storage.sh random-uuid)
  kafka-storage.sh format -t "$CID" -c "$CL/c1.properties" --standalone | tail -1
  for n in c2 c3; do kafka-storage.sh format -t "$CID" -c "$CL/$n.properties" --no-initial-controllers | tail -1; done
  for n in b1 b2 b3; do kafka-storage.sh format -t "$CID" -c "$CL/$n.properties" | tail -1; done
  node-up c1 c2 c3
  for n in c2 c3; do
    kafka-metadata-quorum.sh --command-config "$CL/$n.properties" --bootstrap-controller "$CS" add-controller
  done
  node-up b1 b2 b3
  kafka-metadata-quorum.sh --bootstrap-controller "$CS" describe --status | grep -E 'LeaderId|CurrentVoters'
fi

echo
echo "준비 끝. 이 탭에서 nodes 나 kafka- 명령이 'command not found' 면: source ~/.bashrc"
