# 접속 가이드 — 내 서버로 들어가기

1:1 로 받은 `kafka-study.zip` 에 내 서버의 열쇠(`key.pem`)와 주소 파일(`ssh_config`)이 들어 있습니다. 명령은 누구나 같습니다. 이름이나 아이디를 바꿔 칠 곳은 없습니다.

## Windows — PowerShell

압축을 다운로드 폴더에 두고 한 줄씩 칩니다.

```powershell
Expand-Archive "$HOME\Downloads\kafka-study.zip" -DestinationPath $HOME -Force
ssh -F $HOME/kafka-study/ssh_config kafka
```

- PowerShell 은 `~` 를 풀지 않아서 `$HOME` 으로 씁니다.
- 처음 들어갈 때 `Warning: Permanently added '…' (ED25519) to the list of known hosts.` 가 한 번 나옵니다. 정상입니다.

## Mac — 터미널

```bash
unzip -o ~/Downloads/kafka-study.zip -d ~
chmod 600 ~/kafka-study/key.pem
ssh -F $HOME/kafka-study/ssh_config kafka
```

- `chmod 600` 은 열쇠 파일을 나만 읽게 하는 것입니다. 안 하면 ssh 가 열쇠를 거절합니다.
- Safari 가 압축을 이미 풀었으면 `unzip` 대신 `mv ~/Downloads/kafka-study ~` 입니다.

## 들어갔는지 보기

프롬프트가 `[ec2-user@내아이디 ~]$` 로 바뀌면 됩니다. 오늘 명령은 모두 이 서버 안에서 칩니다.

```text
   ~\_  ####_        Amazon Linux 2023
[ec2-user@user1 ~]$
```

## 탭 여러 개

실습 4 부터 터미널 탭을 셋 씁니다. 새 탭마다 같은 명령으로 내 서버에 들어갑니다.

| | 새 탭 | 들어가기 |
|---|---|---|
| Windows Terminal | `Ctrl+Shift+T` | `ssh -F $HOME/kafka-study/ssh_config kafka` |
| Mac 터미널 | `Cmd+T` | `ssh -F $HOME/kafka-study/ssh_config kafka` |

나올 때는 `exit` 입니다. 다시 들어가도 서버에서 켜 둔 브로커는 그대로 켜져 있습니다(`-daemon` 으로 켰기 때문).

## 막히면

| 화면 | 할 일 |
|---|---|
| `Permissions for '…key.pem' are too open` (Windows) | 아래 한 줄을 치고 다시 ssh: `icacls $HOME\kafka-study\key.pem /inheritance:r /grant:r "$($env:USERNAME):(R)"` |
| `WARNING: UNPROTECTED PRIVATE KEY FILE!` (Mac) | `chmod 600 ~/kafka-study/key.pem` 후 다시 ssh |
| `Connection timed out` | 서버가 회사 망에서만 열려 있습니다. 회사 망인지 보고, 그래도 안 되면 내 공인 IP(`curl.exe -s https://checkip.amazonaws.com` · Mac 은 `curl -s …`)를 알려 주세요 |
| `Permission denied (publickey)` | 다른 사람의 압축이거나 압축이 덜 풀린 것 — 내 압축을 다시 풀기 |
| `REMOTE HOST IDENTIFICATION HAS CHANGED!` | 서버를 새로 만든 경우입니다. 압축을 다시 받아 풀거나, 주소 기억 파일을 비웁니다: Windows `Clear-Content $HOME\kafka-study\known_hosts` · Mac `: > ~/kafka-study/known_hosts` |
| `** WARNING: connection is not using a post-quantum key exchange algorithm.` | 새 판 ssh 가 띄우는 안내입니다. 그대로 들어가면 됩니다 |
| `ssh: Could not resolve hostname kafka` | `-F $HOME/kafka-study/ssh_config` 를 빠뜨린 것 — 명령을 그대로 다시 |

## 끝나면

서버는 스터디가 끝나면 지워지고 열쇠도 쓸모가 없어집니다. 내 PC 의 `kafka-study` 폴더와 압축을 지웁니다.

```powershell
Remove-Item -Recurse -Force $HOME\kafka-study, $HOME\Downloads\kafka-study.zip     # Windows
```

Mac 은 줄 끝에 `#` 설명을 붙이지 않습니다(기본 셸 zsh 는 `#` 를 주석으로 안 읽어서 그 뒤까지 지울 대상이 됩니다).

```bash
rm -rf ~/kafka-study ~/Downloads/kafka-study.zip
```
