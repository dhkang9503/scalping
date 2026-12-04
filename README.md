# BTCUSDT 거래량 단타 봇

바이낸스 USDⓈ-M BTCUSDT 무기한 선물, 크로스, 원웨이, 100배. EC2에서
파이썬 3.12 가상환경과 systemd로 실행한다. 바이낸스는 원웨이와 크로스를
사용한다. 서비스는 시작 시 BTCUSDT 레버리지를 100배로 맞춘다. 레버리지를
변경해야 할 때 기존 BTCUSDT 포지션이나 미체결 주문이 있으면 시작을 보류한다.

## 환경변수

`cp .env.example .env` 후 값을 넣고 `chmod 600 .env`를 실행한다.

| .env 변수 | 값 |
|---|---|
| `BINANCE_ENV` | 기본 `testnet`. 운영은 `live` |
| `BINANCE_API_KEY`, `BINANCE_API_SECRET` | 해당 환경에서 생성한 선물 거래 API 키와 시크릿 |
| `TELEGRAM_BOT_TOKEN` | BotFather가 발급한 토큰 |
| `TELEGRAM_USER_ID` | 봇 명령을 보낼 계정의 숫자 ID |
| `TELEGRAM_CHAT_ID` | 알림을 받을 개인 채팅 ID. 비우면 계정 ID 사용 |

거래소 키와 토큰은 EC2의 `~/scalping/.env`에 둔다. GitHub Actions
Repository secrets에는 배포용 값만 설정한다.

| Repository secret | 값 |
|---|---|
| `EC2_HOST` | SSH 접속용 EC2 퍼블릭 DNS 또는 주소 |
| `EC2_USER` | EC2 SSH 계정 |
| `EC2_SSH_PRIVATE_KEY` | 계정의 authorized_keys에 대응하는 배포용 SSH 개인키 |
| `EC2_SSH_KNOWN_HOSTS` | 검증한 EC2 known_hosts 행 또는 EC2의 단일 ED25519 호스트 공개키 |

systemd와 비대화식 sudo 권한이 있는 EC2 계정으로 Actions의 **Deploy to
EC2**를 수동 실행한다. 입력값은 `testnet`이 기본이며 EC2의 `BINANCE_ENV`와
같아야 한다. Python 3.12 가상환경이 없으면 uv로 해당 프로젝트의 런타임을 준비한다.
거래소 계정 설정과 Telegram 토큰을 확인한 뒤 `scalping.service`를 시작한다.
`operation=prepare`로 실행하면 릴리스 준비, 인증 확인, 레버리지 변경 가능
여부 조회까지만 수행한다.
환경변수는 `~/scalping/.env`, 거래 상태는 `~/scalping/data`에 둔다.
`systemctl status scalping.service`로 상태를 보고
`sudo journalctl -u scalping.service -f`로 로그를 본다.

## 전략

진행 중인 1분봉의 BTC 거래량이 2,000에 도달하면 양봉에 숏, 음봉에 롱으로
시장가 진입한다. 최초 증거금은 USDT 지갑 잔액의 0.6%다. 불리한 방향의
거래량 신호에 증거금을 최대 네 번 두 배로 올리고 최대 8%로 제한한다.
보유 중 ROE가 -90% 이하일 때도 같은 조건으로 시장가 물타기를 시도한다.
거래소 수량 간격으로 내림하므로 실제 비중은 목표에 근접한다.
진입과 물타기에 봉당 한 번만 주문하며, 두 물타기 신호에도 같은 제한을 적용한다.

첫 진입 봉부터 현재 봉까지 고점(숏)이나 저점(롱)을 추적한다.
물타기 체결 시 마지막 물타기 봉부터 다시 추적한다. 해당 극값 대비 평단이
0.4% 이상 불리하면 비중에 관계없이 +10% ROE 도달 시 전량 시장가로 정리한다.
기존 부분익절 지정가가 있으면 취소와 체결 수량부터 확인한다.
괴리율 조건에 해당하지 않으면 첫 비중은 ROE +40% 초과 시 전량 정리한다.
물탄 상태에서는 평균 진입가 기준 +10%에 reduce-only 부분익절 지정가를 내서
최초 체결 수량을 남기고, 그 수량까지 줄면 물타기 횟수를 0으로 돌린다.

최대 비중에서 기본 손절은 마크 가격 기준 ROE -100%의 지정가 손절이다.
같은 가격을 트리거와 지정가로 사용하므로 급변 시 트리거 후 미체결될 수
있다. `stop_kind market`으로 STOP_MARKET을 선택할 수 있다. 거래소
청산가 뒤의 손절은 제출하지 않는다. 크로스에서 증거금 비중은 계좌 손실
한도와 분리된다.

봇 손절이 체결돼 포지션이 닫히면 해당 타점의 최대 증거금으로 같은 방향에
최대 세 번 시장가 재진입한다. 이전 손절의 실현손익·수수료와 재진입 비용,
슬리피지 여유를 반영해 멘징 TP를 등록한다. 기본은 8% 중 약 1%를 남겨
계산한 조건부 시장가다. 남긴 1%는 멘징 체결가에서 ROE +10%p를 더 얻으면
정리하고, 먼저 물타면 1회 물탄 상태에서 순환매를 이어간다.

## 텔레그램

텔레그램은 거래량 신호와 물타기·순환매 부분익절·전량익절·손절·멘징 부분청산의
확인된 체결을 보낸다. 주문 보류, 거절, 미확인 결과, 손절 미체결, 재진입과
외부 포지션 변경은 EC2 로그에 기록한다. 명령 응답과 푸시는 거래 루프와 분리한다.
`sudo journalctl -u scalping.service -g trade_event`로 거래 이벤트를 조회한다.

| 명령 | 동작 |
|---|---|
| `/settings` | 현재 모드, 적용 중인 값, 다음 타점 값 |
| `/help` | 모드·설정 명령과 입력 예시 |
| `/mode auto` | 자동 운용. 보유 중에도 전환 |
| `/mode entry_only` | 최초 진입 자동. 기존 보호 손절 유지. 봇 익절, 물타기, 재진입 중단 |
| `/set weights 0.6 8 1` | 시드 대비 첫 비중, 최대 증거금, 멘징 잔량을 한 번에 변경 |
| `/set entry_pct 0.6` | 시드 대비 첫 비중 |
| `/set max_margin_pct 8` | 시드 대비 최대 비중 상한. 실제 최대는 첫 비중의 16배 이내 |
| `/set recovery_keep_pct 1` | 시드 대비 멘징 후 남길 비중 |
| `/set volume 2000` | 1분봉 BTC 거래량 |
| `/set add_loss_roe -90` | 거래량과 독립된 물타기 손실 ROE 기준 |
| `/set first_roe 40`, `/set rotation_roe 10` | 첫 비중·순환매 익절 ROE |
| `/set gap_pct 0.4`, `/set runner_extra_roe 10` | 진입 후 고점·저점 괴리율, 멘징 잔량의 추가 ROE |
| `/set stop_roe -100`, `/set stop_kind limit`, `/set slippage_bps 2` | 손절 기준과 주문 종류, 멘징 시장가 버퍼 |

비중은 0.6을 0.6%, ROE 40을 40%로 입력한다. 값을 바꿔도 진행 중인
타점과 손절 후 재진입에는 해당 타점의 최초 설정이 적용된다. 수동 익절
모드 전환은 기존 자동 익절 취소와 잔량 확인 후 완료한다. 설정과 주문
상태는 SQLite에 남는다. 진행 중인 포지션을 이어서 관리하려면 동일한 상태 파일이 필요하다.

## 확인

`python -m unittest discover -s tests -v`

Testnet과 live는 별도 상태 파일을 사용한다. 실거래 키를 연결하기 전에
같은 모드 전환, 부분 체결, 손절 후 재진입을 Binance Testnet에서 확인한다.
