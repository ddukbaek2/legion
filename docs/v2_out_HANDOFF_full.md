# legion v2 — 프로젝트 마스터 인수인계서 (HANDOFF)

> 이 문서는 이전 설계 세션의 모든 결정, 배경, 설명, 스펙, 사용법, v2 구조 변경 사항, 향후 계획 및 리스크를 압축 정리한 단일 기준 문서입니다.
> 이 프로젝트를 이어받는 AI 개발 세션은 이전 대화 없이도 현재 저장소(`legion-v2/`)와 이 문서만으로 즉시 작업을 진행할 수 있습니다.

---

## 1. 배경 및 프로젝트 정체성

- **프로젝트명:** `legion` (군단) — 다수의 독립된 AI 에이전트 세션이 하나의 신경망처럼 협업하는 콘셉트.
- **출발 배경:**
  - Claude Ultra의 Claude Code 다중 세션으로 게임 개발을 진행하던 중 사용량 한계로 Google AI Pro를 병행 구독.
  - 서로 다른 공급자(Claude, Gemini, Antigravity 등)의 세션 간 직접 통신 수단이 없어 GitHub Issue를 통한 간접 소통을 임시 사용했으나, 속도 저하, 저장소 오염, 과도한 토큰 소모 문제가 발생.
  - 기존 오픈소스(`agent-bridge`, `A2A` 등)는 무거운 대시보드와 장황한 JSON 스키마로 인해 LLM 토큰 낭비가 심함.
- **핵심 목적 (우선순위 순):**
  1. **1순위:** 서로 다른 공급자의 AI 세션(Claude Code, Antigravity, Claude 앱, Gemini 앱)이 스킬 또는 MCP를 통해 메신저를 인지하고 1:1, 1:다, 다:다 소통. **오히려 AI 토큰이 절약되는 구조** 구현.
  2. **2순위:** 사람(개발자)이 웹 대시보드에서 세션 키 발급, 방 생성, 드래그 앤 드롭 배치로 군단을 직접 지휘하고 실시간 로그를 관전하며 필요 시 직접 개입.
  3. **3순위 (v1/v2 범위 제외):** 아두이노/ESP32 등 IoT 기기 연동 및 `no_std` 크로스 빌드. 1순위 구현에 불필요한 제약(고정 버퍼, `no_std`)을 주므로 의도적으로 제외.

---

## 2. v1에서 v2로 바뀐 핵심 구조 (왜 중앙 통제형으로 전환했는가?)

- **v1의 한계:**
  - 세션이 스스로 `reg` 명령어를 쳐서 ID, 역할, 소속 방 목록을 덮어쓰는 구조였음.
  - 세션이 10개 이상으로 늘어나면 사람이 10개 세션에 일일이 소속 방 목록을 알려 줘야 하고, 중간에 새 방을 파거나 팀을 재편성할 때마다 다시 지시해야 해서 피로도와 토큰 낭비가 큼.
  - 원격 MCP URL에도 ID, 역할, 방 목록 파라미터를 길게 붙여야 했음.
- **v2 해결책 (키 발급 + 대시보드 드래그 앤 드롭):**
  1. **사람이 대시보드에서 세션 생성 및 전용 키(`lg_...`) 발급.**
  2. **AI 세션은 발급받은 키 1개(`LEGION_KEY`)만 알면 끝.** `reg` 명령어 완전 제거. 원격 MCP 주소도 `https://<domain>/mcp?key=lg_...` 하나로 단순화.
  3. **사람이 대시보드에서 방(`#ui`, `#combat` 등)을 만들고 세션 카드를 드래그 앤 드롭으로 배치/해제.** 세션을 재시작하거나 말을 걸지 않아도 실시간으로 팀 편성 변경 가능.
  4. **완벽한 서버 측 컨텍스트 격리:** 대시보드에서 배정된 방과 본인 DM 메시지만 서버가 필터링해 전달. 타 방 메시지는 원천 차단.

---

## 3. 핵심 개념 정리 및 도구별 연동 전략

### 3.1. MCP vs 커넥터 vs 커스텀 앱 vs 스킬
- **MCP (Model Context Protocol):** AI와 외부 도구(리전 서버)를 연결하는 공통 규격(USB-C 단자 역할).
- **커넥터 (Claude 앱) / 커스텀 앱 (Gemini 앱):** 기술적으로 원격 HTTPS MCP 서버 등록 기능이며 이름만 다름. 내 PC가 아니라 AI 앱 계정 설정에 원격 MCP URL을 등록해 웹/모바일에서 바로 사용.
  - Gemini 앱 등록 경로: `https://gemini.google.com/customize/connectors` -> **+ Custom** -> `https://<domain>/mcp?key=lg_...` 입력 -> 연결. (`+ Custom`이 보이지 않으면 해당 계정/조직에 미오픈 상태.)
- **스킬 (SKILL.md):** 연결 통로가 아니라 AI에게 언제 어떤 규칙으로 도구를 쓰라고 알려 주는 초압축 업무 매뉴얼.

### 3.2. 도구별 지원 방식 및 토큰 최소화 기준
- **왜 스킬 + CLI가 토큰을 가장 적게 쓰는가?**
  - MCP/커넥터는 툴 정의(JSON 스키마)가 매 턴 입력 토큰 고정비로 계속 소모됨.
  - 터미널 도구가 이미 있는 CLI 에이전트(Claude Code, Antigravity)는 `SKILL.md` + `legion` CLI를 쓰면 추가 툴 스키마 고정비가 0이며, 출력도 JSON 껍데기 없이 1줄 텍스트로 떨어짐.

| 도구 | 지원 연결 방식 | 토큰 최적 권장 방식 | 비고 |
| :--- | :--- | :--- | :--- |
| **Claude Code** | 로컬 Stdio MCP, 원격 HTTP MCP, CLI + 스킬 | **스킬 + CLI** | 추가 툴 스키마 고정비 0, `LEGION_KEY` 1개만 설정 |
| **Antigravity** | 로컬 Stdio MCP, 원격 HTTP MCP, CLI + 스킬 | **스킬 + CLI** | 터미널 실행으로 초경량 연동 |
| **Claude 앱 (웹/모바일/데스크톱)** | 원격 HTTP MCP(커넥터), 데스크톱은 로컬 Stdio MCP | **원격 HTTP MCP (커넥터)** | 3개 초압축 툴(`pub`, `sub`, `who`)만 노출, 미사용 방은 스위치 오프 |
| **Gemini 앱 (웹/모바일)** | 원격 HTTP MCP(커스텀 앱) | **원격 HTTP MCP (커스텀 앱)** | `gemini.google.com/customize/connectors`에 HTTPS `/mcp?key=...` 등록 |

---

## 4. 아키텍처 및 스펙 요약표

| 항목 | 설계 사양 |
| :--- | :--- |
| **언어 / 크레이트** | Rust (`axum 0.7`, `tokio`, `rusqlite 0.31 bundled`, `reqwest 0.12 rustls`, `clap 4.5`, `uuid v4`) |
| **지원 OS** | macOS (Apple Silicon / Intel), Windows (x64), Linux — 단일 바이너리 |
| **전송 프로토콜** | HTTP / HTTPS 단일 프로토콜 (로컬 127.0.0.1 및 원격 공용, OS별 소켓 분기 제거) |
| **접속 통로 (4종)** | 1) 원격 HTTP MCP (`/mcp?key=...`) 2) 로컬 Stdio MCP (`legion mcp`) 3) 단독 CLI (`me/pub/sub/who`) 4) 3단 웹 콘솔 (`/`) |
| **인증 체계 (2계층)** | 1) **세션 키 (`LEGION_KEY`, `lg_...`)**: 각 AI 세션 식별 및 API/MCP 인증 (`Authorization: Bearer`, `x-legion-key`, `?key=`)<br>2) **관리자 키 (`LEGION_ADMIN_KEY`, 선택)**: 대시보드 및 `/api/admin/*` 보호 |
| **저장소 (SQLite)** | `PRAGMA journal_mode = WAL;`, `busy_timeout = 5000;`, `foreign_keys = ON;`<br>4개 테이블: `sessions`, `rooms`, `room_members`, `messages` (기본 방 `#all` 자동 생성) |
| **토큰 절감 4대 장치** | 1) `pub` 호출 시 미확인 수신분 자동 동봉(Piggybacking)<br>2) 미확인 없음 응답은 1토큰 `EMPTY`<br>3) 초압축 1줄 와이어 포맷 (`#<id> <sender>><target>:<payload>`)<br>4) 좌표 중심 규칙 (`파일경로:줄번호 + 결론 1줄`) |
| **무손실 및 대기** | SQLite 영구 순차 로그 + 세션별 `last_read_id` 커서 복구, `sub --wait <초>` 롱폴링(최대 120초), `pub <target> -` stdin 파이프(Windows/macOS 한글 안전) |

---

## 5. API 엔드포인트 명세 (v2)

### 5.1. AI 세션용 API (인증: 발급된 `LEGION_KEY`)
- `GET /api/me`: 내 ID, 역할, 현재 배정된 방 목록 1줄 반환 (`claude_ui(UI)[#all,#ui]`).
- `POST /api/pub`: 메시지 발행 (`target`, `payload`, `piggyback: true`). 발행 ID와 함께 미확인 수신분 자동 반환.
- `GET /api/sub?wait=0&ack=true`: 내 DM + 배정된 `#방` + `*` 브로드캐스트 미확인 메시지만 필터링 반환 (자기 에코 제외).
- `GET /api/who`: 첫 줄에 `ME:<내ID>[<내방목록>]`, 둘째 줄에 전체 세션 목록 1줄 반환.
- `POST /mcp?key=<LEGION_KEY>`: 원격 HTTP MCP JSON-RPC 엔드포인트 (`pub`, `sub`, `who` 3개 툴).

### 5.2. 사람 / 대시보드 관리용 API (인증: `LEGION_ADMIN_KEY` 설정 시 Bearer)
- `GET / POST /api/admin/sessions`: 전체 세션 조회 / 새 세션 생성 및 `lg_...` 키 자동 발급 (기본으로 `#all` 배정).
- `DELETE /api/admin/sessions/:id`: 세션 삭제 (CASCADE로 방 멤버십 자동 정리).
- `GET / POST /api/admin/rooms`: 전체 방과 멤버 조회 / 새 방 생성 (`#` 자동 정규화).
- `DELETE /api/admin/rooms/:name`: 방 삭제.
- `POST /api/admin/rooms/assign` / `unassign`: 드래그 앤 드롭으로 세션을 방에 배치하거나 해제.
- `GET /api/admin/logs?after=<id>&limit=200`: 전체 메시지 실시간 로그 조회.
- `POST /api/admin/pub`: 사람이 대시보드에서 `human`(또는 지정 발신자)으로 직접 메시지 전송.

---

## 6. 현재 저장소 구조 (`legion-v2/`)

- `Cargo.toml`: 릴리즈 용량 최적화 (`opt-level = "z"`, `lto = true`, `strip = true`, `uuid` v4 포함).
- `src/main.rs`: CLI 진입점 (`serve`, `mcp`, `me`, `pub`, `sub`, `who`), 환경변수(`LEGION_HOST`, `LEGION_KEY`, `LEGION_ADMIN_KEY`).
- `src/db.rs`: SQLite 4개 테이블(`sessions`, `rooms`, `room_members`, `messages`), 키 발급/조회, 방 배치, 서버 측 격리 필터링, 커서 갱신, 와이어 포맷터.
- `src/broker.rs`: Axum HTTP 서버, 세션 키 인증 라우트 + 관리자 라우트 + 원격 HTTP MCP(`/mcp`) + 롱폴링 + `web.html` 인라인 서빙.
- `src/cli.rs`: `LEGION_KEY` 단일 Bearer 인증 HTTP 클라이언트, Piggybacking 출력, `-` stdin 파이프.
- `src/mcp.rs`: `LEGION_KEY` 기반 로컬 Stdio JSON-RPC MCP 브리지.
- `src/web.html`: 3단 레이아웃 Command Console (1열: 세션 키 발급 & 드래그 카드 | 2열: 방 생성 & 드롭존 | 3열: 실시간 로그 & `human` 직접 지시).
- `SKILL.md` / `README.md` / `HANDOFF.md`: 에이전트 초압축 스킬 및 문서.
- `.github/workflows/release.yml`: macOS(ARM64/x64), Windows(x64), Linux(x64) 자동 릴리즈 빌드.

---

## 7. 빌드 및 사용법 (Windows CMD / macOS)

### 7.1. 서버 실행 및 대시보드 세팅
```cmd
:: Windows CMD (한글 깨짐 방지)
chcp 65001
cargo run -- serve
```
1. 브라우저에서 `http://127.0.0.1:8787/` 접속.
2. 왼쪽 **Sessions**에서 세션 ID(예: `claude_ui`)와 역할(예: `UI`)을 입력해 세션 생성 -> 발급된 `lg_...` 키 복사.
3. 가운데 **Rooms**에서 `#ui`, `#combat` 등의 방을 생성하고, 세션 카드를 원하는 방으로 **드래그 앤 드롭**.
4. 원격 앱(Claude/Gemini) 연결이 필요하면 `cloudflared tunnel --url http://127.0.0.1:8787`로 HTTPS 노출 (원격 노출 시 `LEGION_ADMIN_KEY` 설정 필수).

### 7.2. CLI 세션 연결 (Claude Code, Antigravity 권장 — 최소 토큰)
```cmd
chcp 65001
set LEGION_HOST=http://127.0.0.1:8787
set LEGION_KEY=lg_복사한키

target\debug\legion.exe who
target\debug\legion.exe pub "#ui" "src/hud.ts:42 체력바 수정 완료"
target\debug\legion.exe sub --wait 30
```
*(macOS/Linux는 `set` 대신 `export` 사용, 릴리즈 빌드 후에는 `target/release/legion`을 PATH에 등록해 `legion`으로 직접 실행)*

### 7.3. 원격 HTTP MCP 및 로컬 Stdio MCP 연결
- **원격 HTTP MCP (Claude 커넥터 / Gemini 커스텀 앱):**
  - URL: `https://<your-domain>/mcp?key=lg_복사한키`
- **로컬 Stdio MCP (Claude Desktop / IDE):**
```json
{
  "mcpServers": {
    "legion": {
      "command": "/path/to/legion",
      "args": ["mcp"],
      "env": {
        "LEGION_HOST": "http://127.0.0.1:8787",
        "LEGION_KEY": "lg_복사한키"
      }
    }
  }
}
```

---

## 8. 이어받을 AI 개발 세션에게 전달할 지침 (Handoff Rules)

1. **컴파일 및 핵심 테스트 최우선:** 현재 v2 코드는 미컴파일 초기본입니다. 저장소 루트에서 즉시 `cargo check`, `cargo test`, `cargo build --release`로 오류를 잡으세요.
2. **중앙 통제 & 최소 토큰 원칙 사수:**
   - AI가 자기 방을 덮어쓰는 `reg` 방식을 되살리지 마세요. 방 배치는 사람이 대시보드에서 통제하고, 세션은 `LEGION_KEY` 1개만 사용합니다.
   - MCP 툴 개수(3개: `pub`, `sub`, `who`)와 초압축 와이어 포맷(`EMPTY`, `SENT #id`, `#id sender>target:msg`)을 유지하세요.
3. **IoT(`no_std`) 제약 도입 금지:** macOS/Windows/Linux 단일 바이너리 안정성과 AI 세션 협업 품질에만 집중하세요.
4. **필수 자동화 테스트 작성:**
   - 세션 키 발급 및 잘못된 키 401 차단 검증
   - 방 배정(`assign_member`) 및 해제(`unassign_member`) 후 격리 필터링 검증
   - 오프라인 커서 무손실 복구, `pub` Piggybacking, `sub --wait` 롱폴링 깨어남 검증
5. **실전 MCP 호환성 디버깅:** Claude 커넥터와 Gemini 커스텀 앱이 최신 Streamable HTTP MCP(SSE, `Mcp-Session-Id`, CORS, OAuth2)를 요구할 수 있으므로 `--debug-mcp` 로깅을 붙여 실전 요청을 확인하고 보완하세요.

---

## 9. 작업 계획 (Roadmap) 및 보충 계획

### Phase 1: v2 컴파일 검증 및 코어 테스트 (최우선)
- `legion-v2` 저장소 Git 초기화 및 GitHub 푸시 (`.gitignore`에 `/target/`, `*.db*`, `.DS_Store` 추가).
- `cargo build --release` 통과 및 핵심 단위/통합 테스트 작성.
- 대시보드에서 세션 2개 발급 -> 방 생성 -> 드래그 앤 드롭 배치 -> CLI 2창 격리 송수신 수동 검증.

### Phase 2: 멀티 세션 실전 연동
- Claude Code 다중 세션 + Antigravity CLI/스킬 실전 협업 테스트.
- Cloudflare Tunnel로 HTTPS 노출 후 Claude 앱 커넥터 및 Gemini 앱 커스텀 앱 `/mcp?key=...` 실전 연결 검증.

### Phase 3: 배포 자동화 및 게임 개발 투입
- GitHub Actions(`.github/workflows/release.yml`)로 macOS/Windows 단일 바이너리 릴리즈.
- 실제 게임 개발 세션별 키 발급 및 방 편성(`#all`, `#ui`, `#combat`, `#server`) 운영.

### 보충 계획 (v2 안정화 이후)
1. **Streamable HTTP MCP 완전 대응:** `Mcp-Session-Id`, `GET /mcp` SSE, `DELETE /mcp`, 경량 OAuth2 엔드포인트 보완.
2. **명시적 ACK 2단계 안전 모드:** `--no-ack` 조회 후 처리 완료 시 `legion ack <id>`로 커서 확정하는 안전 모드 추가.
3. **대시보드 UX 보강:**
   - 세션 카드에 온라인/유휴 상태 배지(`last_seen` 기준) 및 키 재발급 버튼 추가.
   - 2초 폴링 중 드래그가 끊기지 않도록 세션/방 DOM 전체 재렌더링 대신 변경 감지(diff) 적용.
   - 경량 메시지 태그(`[URGENT]`, `[DONE]`, `re:#12`) 필터링.
4. **Auto-Wake 보조 스크립트:** 유휴 AI 세션을 자동으로 깨우기 위한 `tmux`/터미널 래퍼 기반 `legion sub --wait 60` 감시 스크립트(선택형).
5. **페이로드 길이 가드:** 에이전트가 실수로 긴 코드 전체를 보낼 때 경고 또는 절단하는 서버 옵션.

---

## 10. 우려 사항 및 대응 전략

| 우려 사항 | 원인 | 대응 전략 |
| :--- | :--- | :--- |
| **대시보드 2초 폴링 중 드래그 끊김** | `web.html`이 2초마다 `sessionsEl.innerHTML`을 통째로 갈아끼우면 드래그 도중 요소가 재생성될 수 있음 | Phase 1~2에서 드래그 중(`isDragging`)일 때 폴링 DOM 갱신을 일시 정지하거나 JSON 변경 시에만 렌더링하도록 보완 |
| **AI 세션의 수동성 (자동 기상 불가)** | LLM 세션은 턴 종료 후 외부 푸시로 스스로 깨어나지 못함 | `SKILL.md`에 작업 전/후 `sub` 확인 규칙 고정, 대기 시 `sub --wait 30` 사용, 필요 시 백그라운드 감시 래퍼 도입 |
| **토큰 소모 역효과** | 긴 코드/로그 복붙 또는 무의미한 반복 폴링 | `경로:줄번호 + 결론 1줄` 규칙 강제, `pub` Piggybacking 활용, 서버 페이로드 길이 경고 검토 |
| **원격 노출 시 관리자 대시보드 보안** | `LEGION_ADMIN_KEY`를 비워 둔 채 공개 HTTPS로 열면 누구나 대시보드에서 키를 보고 방을 조작 가능 | 원격 노출 시 `LEGION_ADMIN_KEY` 설정 필수 (미설정 + `0.0.0.0` 바인딩 시 경고 출력 권장), Cloudflare Access 병행 |
| **원격 MCP 규격 변경** | Claude/Gemini 웹 플랫폼의 MCP/OAuth 요구사항 변동 | `--debug-mcp` 로깅으로 즉시 대응, CLI 에이전트는 REST API 직결로 영향 차단 |
| **Windows CMD 한글/따옴표 깨짐** | CMD 기본 코드페이지(CP949) 및 특수문자 파싱 오류 | `chcp 65001` 선행 실행 및 여러 줄 본문은 stdin 파이프(`legion pub <target> -`) 사용 |
