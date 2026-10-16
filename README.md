# SD Telegram Gate.io Trading Bot

Telegram의 `신따 트레이딩룸` 메시지를 실시간으로 받아 거래 액션으로 파싱하고,
Gate.io USDT 무기한 선물 주문으로 실행하는 봇입니다.

현재 자동매매 대상은 **BTCUSDT와 ETHUSDT**, 포지션 모드는 **격리(Isolated)**만
지원합니다. 기본값은 DRY-RUN이며 `GATE_LIVE_TRADING=true`인 경우 실제 주문이
발생합니다.

## 전체 처리 흐름

```text
Telegram 신규/수정 메시지
  → 메시지 정규화 및 액션 파싱
  → 이벤트·액션 중복 검사
  → Gate BTC/ETH 포지션·미체결 주문 동기화
  → 대상 시그널/종목/포지션 결정
  → 잔고·레버리지·비중·포지션 안전 검사
  → Gate.io 주문/취소 실행
  → live/trading_state.json에 결과 저장
```

봇은 `TRADING_ROOM_CHAT_ID`로 지정된 채팅방의 `NewMessage`와
`MessageEdited` 이벤트를 모두 감시합니다. 연결이 끊겼다가 복구되면 Telethon의
`catch_up` 기능으로 누락된 업데이트를 받을 수 있습니다.

메시지 수신과 원문 확인은 Telegram 읽음 처리와 별개입니다. 이 코드에서는
`send_read_acknowledge()`나 `mark_read()`를 호출하지 않으므로, 콜백으로 메시지를
받았다는 이유만으로 채팅을 읽음 처리하지 않습니다. Telegram 채널의 조회수는
읽음 상태와 별도의 서버 지표입니다.

## 지원 액션

파서는 메시지 한 건을 다음 액션 중 하나 이상으로 변환합니다.

| 액션 | 봇 동작 |
| --- | --- |
| `UPSERT_ENTRY_PLAN` | BTC/ETH 신규 진입 지정가 주문 생성 또는 수정된 시그널로 교체 |
| `CANCEL_ENTRY_PLAN` | 봇이 기록한 미체결 진입 주문 취소 |
| `CLOSE_MARKET` | 지정 비율 또는 전량을 시장가 `reduce_only` 주문으로 청산 |
| `SET_STOP` | 기존에 기록된 손절 주문을 취소하고 고정가 또는 본절가 손절 설정 |
| `SET_TAKE_PROFIT` | 기존에 기록된 익절 주문을 취소하고 전량 익절 트리거 설정 |
| `NOOP` | 거래 결과 보고, 향후 계획, 일반 대화 등 즉시 실행할 액션이 없는 메시지 무시 |
| `REVIEW_REQUIRED` | 지원하지 않는 종목이나 가격 대상이 모호한 메시지를 주문하지 않고 경고로 기록 |

### 액션 대상 결정

제어 메시지의 대상은 다음 우선순위로 정합니다.

1. 다른 메시지에 답장한 경우: 답장 대상 진입 시그널
2. 메시지에 `비트` 또는 `이더`가 있는 경우: 명시된 종목
3. 둘 다 없는 경우: BTC/ETH 전체 대상

답장 대상 시그널이 JSON 상태에 없으면 원본 Telegram 메시지를 다시 가져와 진입
시그널 정보만 복원합니다. 이 과정에서 과거 진입 주문을 새로 실행하지는 않습니다.

종목이 없는 시장가 전량 익절 메시지는 실제로 열려 있는 BTC와 ETH 포지션을 모두
대상으로 합니다. 따라서 이 봇은 수동 거래와 섞이지 않는 전용 Gate.io 계정 또는
서브계정에서만 사용해야 합니다.

## 신규 진입

자동 실행되는 진입 메시지는 아래의 정규 형식입니다.

```text
{비트코인|이더리움} {롱|숏} {leverage}배
1차 매수 {low_price} ~ {high_price} 비중 {weight}%
2차 매수 {low_price} ~ {high_price} 비중 {weight}%
...
익절가 {take_profit}
손절가 {stop_loss}
```

- 헤더의 레버리지는 1 이상의 정수이며 `MAX_LEVERAGE`와 Gate 계약 한도를 모두
  넘을 수 없습니다.
- 진입 차수는 메시지에 존재하는 만큼 사용합니다.
- 가격은 쉼표, `$`, `K` 단위를 허용합니다. `77.8K`는 `77,800`으로 변환됩니다.
- `익절가`와 `손절가`는 선택 사항입니다. 존재하면 각 진입 주문에 함께 첨부합니다.
- BTC/ETH 이외 종목의 진입 시그널은 주문하지 않고 `REVIEW_REQUIRED`로 남깁니다.

### 진입 가격 분할

각 차수의 가격 구간을 `ENTRY_GRID_POINTS`개의 가격으로 균등 분할합니다. 기본값은
4이므로 구간의 시작가와 끝가를 포함한 네 가격에 각각 지정가 주문을 넣습니다.

예를 들어 `77,800 ~ 78,500`은 계약의 가격 단위로 반올림한 뒤 대략 다음과 같이
나뉩니다.

```text
77,800 / 78,033.3 / 78,266.7 / 78,500
```

동일 가격으로 반올림된 지점은 중복 제거하며 모든 진입 주문은 GTC 지정가입니다.
롱은 양수 계약 수, 숏은 음수 계약 수로 주문합니다.

### 주문 금액 계산

진입 시점마다 Gate.io 선물 계좌의 현재 `total`과 `available`을 다시 조회합니다.
고정 시드 값은 사용하지 않습니다.

```text
여유금       = 현재 total × MARGIN_RESERVE_PCT / 100
사용 가능 시드 = 현재 total - 여유금
차수 증거금   = 사용 가능 시드 × 차수 비중 / 100
차수 명목가치 = 차수 증거금 × 메시지 레버리지
가격별 명목가치 = 차수 명목가치 / 실제 분할 가격 수
계약 수       = floor(가격별 명목가치 / (주문 가격 × quanto_multiplier))
```

기본 설정인 여유금 4%에서는 현재 `total`의 96%를 주문 계산 기준으로 사용합니다.
각 가격의 계약 수는 정수로 내림하며 Gate 최소 계약 수보다 작으면 해당 가격 주문을
건너뜁니다. 모든 주문이 최소 수량 미만이면 진입을 거부합니다.

계산된 증거금이 `available - 여유금`을 넘으면 주문하지 않습니다. 미실현 손익이 있는
경우에도 봇이 임의로 원금을 고정하지 않고, 진입 시점에 Gate API가 반환한 최신
`total`과 `available`을 그대로 기준으로 삼습니다.

### 동시 포지션과 비중 제한

- BTC와 ETH 진입 계획은 동시에 하나씩 활성화할 수 있습니다.
- 동일 종목에는 활성 시그널을 두 개 둘 수 없습니다.
- 해당 종목에 이미 실제 포지션이 있으면 신규 진입을 거부합니다.
- 활성 BTC/ETH 진입 계획의 메시지 비중 합계는 100%를 넘을 수 없습니다.
- 실제 주문 전 `available` 잔고 검사도 별도로 통과해야 합니다.

예를 들어 BTC 활성 계획의 비중 합계가 50%라면 ETH는 최대 50% 계획까지 허용됩니다.
다만 두 번째 진입의 실제 금액은 두 번째 메시지가 도착한 시점의 최신 계좌 잔고로
계산됩니다.

## 익절, 손절 및 취소

### 시장가 청산

- `50% 익절`, `반익` 등은 현재 계약 수의 해당 비율을 시장가로 줄입니다.
- `전량 익절`, `시장가 익절`, `다 털어버리자` 등은 포지션 전체를 닫습니다.
- 시장가 청산은 IOC, `reduce_only=true`로 실행합니다.
- 전량 청산은 `close=true`를 함께 사용합니다.
- 수량은 정수 계약 단위로 계산하며 부분 청산 수량은 최소 1계약입니다.

청산 전에 봇의 JSON에 기록된 해당 대상의 미체결 진입·손절·익절 주문을 먼저
취소합니다. 부분 익절 메시지에 본절 이동 표현도 함께 있으면 부분 청산 후 남은
포지션의 진입 평균가에 새 손절 트리거를 설정합니다.

### 고정가 익절·손절

- `익절가`, `손절가`, `SL`과 함께 명확한 가격이 있으면 해당 가격에 트리거를
  설정합니다.
- BTC와 ETH 가격이 각각 주어진 경우 종목별 액션으로 분리합니다.
- 하나의 고정 가격으로 여러 포지션을 동시에 지정하려는 모호한 경우 실행을
  거부합니다.
- 새 트리거를 만들기 전에 JSON에 기록된 같은 종류의 기존 트리거를 취소합니다.
- 본절 이동은 Gate 포지션의 현재 `entry_price`를 손절 트리거 가격으로 사용합니다.
- 트리거 주문의 기본 만료 시간은 `TRIGGER_EXPIRATION_SECONDS`입니다.

### 진입 취소

`폐기`, `진입 취소`, `시그널 취소`, `거미줄 취소` 메시지는 대상 시그널 또는 종목의
봇 기록상 미체결 진입 주문만 취소하고 시그널 상태를 `CANCELLED`로 변경합니다.

## 중복 방지와 상태 저장

상태는 기본적으로 `live/trading_state.json`에 저장합니다. SQLite는 사용하지
않습니다. 파일은 임시 파일 작성 후 원자적으로 교체합니다.

저장 내용은 다음과 같습니다.

- 처리한 Telegram 이벤트와 성공·실패 상태
- 진입 시그널, 종목, 방향, 레버리지, 비중 및 상태
- 봇이 만든 Gate 주문 ID와 주문 종류
- 마지막으로 확인한 BTC/ETH 포지션 스냅샷과 동기화 시각
- 최근 실행 액션의 중복 방지 지문

이벤트 키에는 채팅 ID, 메시지 ID, 수정 시각, 본문 해시가 포함됩니다. 동일 이벤트는
한 번만 처리하고, 동일 액션은 기본 30초 동안 다시 실행하지 않습니다. 메시지 수정은
새 리비전으로 처리됩니다. 동일 진입 시그널의 내용이 바뀌었고 해당 종목에 아직 실제
포지션이 없다면 기존 미체결 진입 주문을 취소한 뒤 수정된 계획으로 다시 주문합니다.
일부라도 체결되어 실제 포지션이 생긴 뒤에는 수정된 진입 계획을 거부합니다.

LIVE 모드에서 실행 가능한 거래 액션이 들어오면 실제 주문을 처리하기 전에 Gate에서
BTC/ETH 포지션, 일반 미체결 주문, 가격 트리거 미체결 주문을 조회합니다. 조회 결과는
한 번의 원자적 JSON 저장으로 반영합니다.

- 현재 포지션을 `positions`에 저장하고 `last_reconciled_at`을 갱신합니다.
- JSON에서 `OPEN`인 봇 주문이 Gate 미체결 목록에 없으면 `FINISHED`로 변경합니다.
- `ACTIVE` 또는 `PARTIAL` 시그널에 실제 포지션도 없고 남은 진입 주문도 없으면
  `CLOSED`로 변경합니다.
- 동기화 API 호출이 하나라도 실패하면 이후 거래 액션을 실행하지 않습니다.
- `NOOP`과 `REVIEW_REQUIRED`는 주문을 실행하지 않으므로 동기화도 하지 않습니다.

별도의 주기적 리컨실리에이션 루프는 없습니다. 따라서 메시지가 없는 동안 JSON은
마지막 액션 직전 스냅샷으로 유지되지만, 다음 거래 액션 전에 최신 상태로 정리되므로
TP/SL 체결로 종료된 과거 시그널이 새 진입을 계속 막는 문제를 방지합니다.

## DRY-RUN과 LIVE

### DRY-RUN

```dotenv
GATE_LIVE_TRADING=false
GATE_DEDICATED_ACCOUNT=false
```

파싱과 JSON 상태 변경은 수행하지만 Gate.io 주문 생성·취소 API는 호출하지 않습니다.
API 키가 설정돼 있으면 시작할 때 계좌 조회만 수행할 수 있습니다.

### LIVE

```dotenv
GATE_LIVE_TRADING=true
GATE_DEDICATED_ACCOUNT=true
```

두 값이 모두 설정되고 Gate API 키가 있어야 시작됩니다. LIVE에서는 파싱된 액션이
실제 주문으로 이어집니다. 출금 권한이 없는 선물 거래 전용 API 키와 전용
계정/서브계정을 사용해야 합니다.

시작 시 다음 정보를 로그로 출력합니다.

- DRY-RUN/LIVE 모드, 감시 채팅 ID, 여유금 비율, 최대 레버리지
- Gate 선물 계좌의 `total`, `available`, `unrealised_pnl`
- 계산된 여유금과 주문 계산용 시드
- Telegram 연결 및 리스너 시작 여부

LIVE 모드에서 시작 계좌 조회가 실패하면 서비스도 시작하지 않습니다.

## 환경 설정

`.env.example`을 `.env`로 복사해 값을 설정합니다.

| 변수 | 기본값 | 설명 |
| --- | --- | --- |
| `TELEGRAM_API_ID` | 필수 | my.telegram.org에서 발급한 API ID |
| `TELEGRAM_API_HASH` | 필수 | Telegram API hash |
| `TELEGRAM_PHONE` | 선택 | 최초 사용자 세션 인증에 사용할 전화번호 |
| `TELEGRAM_SESSION` | `data/telegram_user` | Telethon 세션 경로 |
| `TRADING_ROOM_CHAT_ID` | `-1003858255303` | 감시할 Telegram 채팅 ID |
| `GATE_API_KEY` | LIVE 필수 | Gate.io API 키 |
| `GATE_API_SECRET` | LIVE 필수 | Gate.io API secret |
| `GATE_API_HOST` | `https://api.gateio.ws` | Gate API 주소 |
| `GATE_SETTLE` | `usdt` | 선물 결제 통화 |
| `GATE_MARGIN_MODE` | `isolated` | 현재 `isolated`만 허용 |
| `GATE_LIVE_TRADING` | `false` | 실제 주문 실행 여부 |
| `GATE_DEDICATED_ACCOUNT` | `false` | 전용 계정 사용 확인 안전장치 |
| `MARGIN_RESERVE_PCT` | `4` | 주문에 쓰지 않고 남길 계좌 비율 |
| `MAX_LEVERAGE` | `20` | 허용할 최대 메시지 레버리지 |
| `ENTRY_GRID_POINTS` | `4` | 각 차수 가격 구간의 분할 주문 수 |
| `DUPLICATE_ACTION_WINDOW_SECONDS` | `30` | 동일 액션 중복 방지 시간 |
| `TRIGGER_EXPIRATION_SECONDS` | `604800` | Gate 가격 트리거 만료 시간 |
| `TRADING_STATE_FILE` | `live/trading_state.json` | JSON 상태 파일 경로 |
| `LOG_LEVEL` | `INFO` | Python 로그 레벨 |

`.env`, `*.session`, 거래 상태 JSON은 Git에서 제외됩니다. 이 파일에는 계정 인증과
실제 거래 정보가 있으므로 저장소에 커밋하면 안 됩니다.

## 설치 및 로컬 실행

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env
```

최초 한 번 Telegram 사용자 세션을 인증합니다.

```bash
python -m live.telegram_auth
```

Telegram으로 받은 로그인 코드와, 사용하는 경우 2단계 인증 비밀번호를 입력합니다.
그다음 봇을 실행합니다.

```bash
python -m live
```

systemd처럼 표준입력이 없는 환경에서 세션이 없거나 만료된 경우 봇은 인증번호를
묻지 않고 명확한 오류와 인증 명령을 출력한 뒤 종료합니다.

## 테스트

```bash
python -m compileall -q live tests
python -m unittest discover -s tests -v
```

파서 테스트는 `data/trading_room/messages.jsonl`에 저장된 실제 거래 메시지를
대상으로 하며, 실행기 테스트는 실제 메시지를 파싱한 액션에 가짜 Gate 게이트웨이를
연결해 주문 방향, 수량, 비중, 취소 및 TP/SL 동작을 검증합니다.

현재 총 24개의 테스트 메서드가 있으며, 반복되는 실제 메시지는 `subTest`로 각각
검증합니다.

### 메시지 파서 테스트

`tests/test_trading_message_parser.py`는 임의로 만든 거래 문장이 아니라
`data/trading_room/messages.jsonl`에서 메시지 ID로 실제 메시지를 불러옵니다.

| 테스트 범주 | 검증 내용 |
| --- | --- |
| 지원 진입 메시지 전체 | 수집된 BTC/ETH 정규 진입 메시지가 `UPSERT_ENTRY_PLAN`으로 파싱되는지 검증 |
| ETH 숏 진입 | 방향, 진입 차수, 구간 시작·종료 가격, 차수 비중을 검증 |
| BTC `K` 가격 | `77.8K` 같은 가격 단위 변환과 진입 메시지의 익절가 추출을 검증 |
| 고정 TP/SL 진입 | 진입 메시지에 포함된 익절가와 손절가를 함께 추출하는지 검증 |
| 시장가 전량 청산 | 종목 명시, 종목 없는 전체 대상, 답장 시그널 대상과 청산 비율 100%를 검증 |
| 시장가 부분 청산 | 25%, 50% 등 메시지 비중이 청산 비율로 변환되는지 검증 |
| 부분 익절 후 본절 | 하나의 메시지가 `CLOSE_MARKET`과 본절 `SET_STOP` 두 액션을 순서대로 만드는지 검증 |
| 고정 손절 | BTC/ETH 단일 가격 및 두 종목의 서로 다른 손절 가격을 올바르게 분리하는지 검증 |
| 본절 이동 | 가격이 없는 본절 메시지가 `BREAKEVEN` 손절 액션이 되는지 검증 |
| 고정 익절 | 단일 종목, 전체 대상 및 BTC/ETH 개별 익절 가격 파싱을 검증 |
| 진입 취소 | 답장 대상 메시지 ID, 명시 종목 및 롱/숏 방향 추출을 검증 |
| 거래 상태 보고 | 이미 처리된 반익·본절 결과와 수정 안내가 재주문되지 않고 `NOOP`이 되는지 검증 |
| 미지원 종목 | SOL, ONDO, UNI 등 거래 메시지가 주문 액션이 아니라 `REVIEW_REQUIRED`가 되는지 검증 |

### Gate 주문 실행기 테스트

`tests/test_live_action_executor.py`는 실제 수집 메시지를 파싱한 뒤, 네트워크 요청을
보내지 않는 `FakeGate`에 실행합니다. 따라서 테스트 실행만으로 실제 주문이
발생하지 않습니다.

| 테스트 범주 | 검증 내용 |
| --- | --- |
| 격리 진입 그리드 | 레버리지 설정, 롱/숏 계약 부호, 4분할 가격, 계약 수, TP 첨부 및 JSON 기록을 검증 |
| 96% 시드 계산 | 계좌 `total` 1,000 USDT에서 4%를 남기고 960 USDT를 기준으로 차수와 가격별 수량을 계산하는지 검증 |
| BTC/ETH 동시 계획 | BTC가 50%를 사용한 상태에서 ETH가 나머지 50% 계획으로 함께 활성화되는지 검증 |
| 거래소 상태 사전 동기화 | TP/SL 체결을 가정해 실제 포지션과 미체결 주문이 모두 사라지면 기존 시그널·주문을 종료하고 새 동일 종목 진입을 허용하는지 검증 |
| 4% 여유금 보호 | `available` 잔고가 여유금까지 침범해야 하는 상황에서 진입을 거부하는지 검증 |
| 합산 비중 제한 | BTC/ETH 활성 계획의 합계가 100%를 넘으면 두 번째 계획을 거부하는지 검증 |
| 답장 진입 취소 | 답장 대상 시그널에 저장된 진입 주문만 취소하고 상태를 `CANCELLED`로 바꾸는지 검증 |
| 답장 전량 청산 | 답장 대상 시그널의 실제 포지션을 `reduce_only`, `close=true` 시장가 주문으로 닫는지 검증 |
| 부분 익절 후 본절 | 포지션 절반을 시장가로 줄인 뒤 남은 포지션의 진입 평균가에 손절 트리거를 설정하는지 검증 |

### Telegram 실행기 테스트

`tests/test_telegram_runner.py`는 systemd 환경에서의 세션 처리만 격리해서 검증합니다.

| 테스트 범주 | 검증 내용 |
| --- | --- |
| 미인증 세션 | 표준입력으로 인증번호를 묻지 않고 `live.telegram_auth` 실행 안내와 함께 오류를 발생시키는지 검증 |
| 인증된 세션 | Telegram 연결 후 메시지 리스너가 정상적으로 시작되는지 검증 |

테스트가 검증하지 않는 범위도 있습니다. 실제 Gate.io API 서버와의 통합 주문,
실제 Telegram 채널 이벤트 전달, 체결 후 Gate가 생성하는 연계 TP/SL 주문 ID 및
장시간 연결 복구는 자동 테스트에 포함되지 않습니다. LIVE 전환 전에는 DRY-RUN
로그와 소액 전용 계정으로 별도 확인해야 합니다.

## EC2 systemd 운영

서비스 파일은 `deploy/sd-bot.service`이며 다음 경로를 기준으로 실행합니다.

```text
애플리케이션: /home/ubuntu/sd-bot
환경 파일:   /home/ubuntu/sd-bot/.env
Python:      /home/ubuntu/sd-bot/.venv/bin/python
서비스:      sd-bot.service
```

주요 명령은 다음과 같습니다.

```bash
sudo systemctl status sd-bot.service
sudo systemctl restart sd-bot.service
sudo journalctl -u sd-bot.service -f
```

Telegram 세션을 처음 만들거나 다시 인증해야 할 때는 서비스를 중지하고 `ubuntu`
사용자로 인증합니다.

```bash
sudo systemctl stop sd-bot.service
cd /home/ubuntu/sd-bot
sudo -u ubuntu -H /home/ubuntu/sd-bot/.venv/bin/python -m live.telegram_auth
sudo systemctl reset-failed sd-bot.service
sudo systemctl start sd-bot.service
```

서비스는 실패 시 5초 후 재시작하며, 60초 안에 5번 실패하면 systemd 시작 제한에
걸립니다.

## GitHub Actions 수동 배포

저장소 설정에 다음 Actions secret이 필요합니다.

- `SSH_HOST`: EC2 호스트
- `SSH_USER`: SSH 사용자
- `SSH_KEY`: EC2 접속용 private key

GitHub 저장소의 **Actions → Deploy to EC2 → Run workflow**에서 수동으로 실행하면
`.github/workflows/deploy.yml`이 다음 순서로 동작합니다. `main` 브랜치에 push하거나
PR을 병합하는 것만으로는 배포되지 않습니다.

1. Python 3.13 환경에서 의존성 설치, 컴파일 검사 및 전체 테스트
2. SSH 연결 확인
3. 저장소 내용을 `/home/ubuntu/sd-bot`으로 `rsync --delete` 동기화
4. EC2 가상환경과 Python 의존성 업데이트
5. systemd unit 설치 및 `sd-bot.service` 재시작
6. 15초 후 서비스가 활성 상태이고 재시작 횟수가 0인지 검사

배포 중 서버의 다음 런타임 파일은 삭제하거나 덮어쓰지 않습니다.

- `.env`
- `.venv/`
- `*.session`, `*.session-journal`
- `live/trading_state.json`과 임시 상태 파일

서비스가 시작되지 않거나 재시작 루프가 감지되면 Actions 실행을 실패 처리하고 최근
systemd 상태와 journal 로그를 출력합니다.

### Pull Request CI

`main` 브랜치를 대상으로 Pull Request를 생성하거나 해당 PR에 새 커밋을 push하면
`.github/workflows/ci.yml`이 실행됩니다.

1. Python 3.13 설정 및 의존성 설치
2. `live/`와 `tests/` Python 소스 컴파일 검사
3. `python -m unittest discover -s tests -v`로 `tests/` 전체 실행

PR CI는 EC2에 접속하거나 서비스를 재시작하지 않습니다. 같은 PR에 새 커밋이 올라오면
진행 중이던 이전 CI는 취소하고 최신 커밋을 검사합니다. PR 병합을 테스트 통과 후로
강제하려면 GitHub의 `main` 브랜치 보호 규칙에서 `Test` 상태 검사를 필수로 지정해야
합니다.

## 주요 파일

```text
live/__main__.py                  실행 진입점과 시작 계좌 로그
live/telegram_runner.py           Telegram 이벤트 수신 및 액션 전달
live/telegram_auth.py             대화형 Telegram 세션 인증
live/trading_message_parser.py    메시지 → 액션 파서
live/action_executor.py           안전 검사와 Gate 주문 실행
live/gateio_client.py             Gate API v4 클라이언트
live/state_store.py               원자적 JSON 상태 저장
tests/                            실제 메시지 기반 파서·실행기 테스트
deploy/sd-bot.service             EC2 systemd unit
.github/workflows/deploy.yml      수동 EC2 배포
.github/workflows/ci.yml          main 대상 Pull Request 테스트
```

## 현재 제한 사항

- BTCUSDT와 ETHUSDT만 지원합니다.
- 격리 포지션만 지원합니다.
- 한 종목에 활성 진입 시그널은 하나만 허용합니다.
- 거래소 동기화는 실행 가능한 거래 메시지가 들어올 때 수행하며 주기적으로 수행하지
  않습니다. 메시지가 없는 동안의 JSON 포지션 스냅샷은 실시간 값이 아닙니다.
- 진입 주문에 첨부한 TP/SL은 Gate 주문 요청에 포함하지만, Gate가 체결 후 생성하는
  연계 주문 ID를 별도로 수집하지 않습니다. 후속 손절·익절 변경 시 봇이 확실히
  취소할 수 있는 대상은 JSON에 별도 기록된 트리거 주문입니다.
- 봇 외부에서 만든 BTC/ETH 포지션이 있으면 종목 없는 전체 청산 명령의 대상이 될 수
  있으므로 전용 계정이 필수입니다.
- `NOOP` 또는 `REVIEW_REQUIRED` 메시지는 자동 주문하지 않습니다. 경고 로그를
  확인해 필요한 경우 수동으로 판단해야 합니다.


### Recovering an edited entry plan

With an existing position, put the current entry message in `recover_msg.txt`
and restart. Recovery first tries stored identity matching, then compares the
latest 30 channel messages. A verified original message ID reuses its existing
position and order history; it does not replay the initial entry. Filled legs
remain frozen. Keep the trading state file.

Entry amendments persist their journal before cancelling changed, unfilled
legs. All affected cancellations finish before replacement orders are placed.
Sizing capital and the cash reserve remain fixed at their original entry values.
The actual post-cancellation available balance determines the replacement budget.
If necessary, pending replacement contract quantities are reduced by the same
factor across changed legs (with integer rounding); unchanged and filled legs
are preserved. Applied weights are recorded. Race-fill restorations retain their
original quantities. Zero budget or quantities below the contract minimum leave
the journal pending and the recovery file intact, rather than reporting success.
Startup resumes interrupted amendments; uncertain submissions are looked up by
client order identity before any retry. Logs include available balance, reserve,
required margin, budget, shortfall and any applied scaling factor.
