# legion — 프로젝트 마스터 인수인계서 (HANDOFF)

> 이 문서는 이전 설계 세션의 모든 결정, 맥락, 설명, 스펙, 사용법, 향후 계획 및 리스크를 압축 정리한 단일 기준 문서입니다.
> 이 프로젝트를 이어받는 AI 개발 세션은 이전 대화 없이도 현재 저장소(`legion/`)와 이 문서만으로 즉시 작업을 진행할 수 있습니다.

---

## 1. 배경 및 프로젝트 정체성

- **프로젝트명:** `legion` (군단) — 다수의 독립된 AI 에이전트 세션이 하나의 신경망처럼 협업하는 콘셉트.
- **출발 배경:**
  - Claude Ultra의 Claude Code 다중 세션으로 게임 개발을 진행하던 중 사용량 한계로 Google AI Pro를 병행 구독.
  - 서로 다른 공급자(Claude, Gemini, Antigravity 등)의 세션 간 직접 통신 수단이 없어 GitHub Issue를 통한 간접 소통을 임시 사용했으나, 속도 저하, 저장소 오염, 과도한 토큰 소모 문제가 발생.
  - 기존 오픈소스(`agent-bridge`, `A2A` 등)는 무거운 대시보드와 장황한 JSON 스키마로 인해 LLM 토큰 낭비가 심함.
- **핵심 목적 (우선순위 순):**
  1. **1순위:** 서로 다른 공급자의 AI 세션(Claude Code, Antigravity, Claude 앱, Gemini 앱)이 스킬 또는 MCP를 통해 메신저를 인지하고 1:1, 1:다, 다:다 소통. **오히려 AI 토큰이 절약되는 구조** 구현.
  2. **2순위:** 사람(개발자)이 웹 브라우저에서 전체 대화 흐름과 세션 상태를 실시간 관전하고 필요 시 직접 지시를 개입.
  3. **3순위 (v1 범위 제외):** 아두이노/ESP32 등 IoT 기기 연동 및 `no_std` 크로스 빌드. 1순위 구현에 불필요한 제약(고정 버퍼, `no_std`)을 주므로 v1에서는 의도적으로 제외.

---

## 2. 핵심 개념 정리 및 도구별 연동 전략

### 2.1. MCP vs 커넥터 vs 커스텀 앱 vs 스킬
- **MCP (Model Context Protocol):** AI와 외부 도구(리전 서버)를 연결하는 공통 규격(USB-C 단자 역할).
- **커넥터 (Claude 앱) / 커스텀 앱 (Gemini 앱):** 기술적으로 원격 HTTPS MCP 서버 등록 기능이며 이름만 다름. 내 PC가 아니라 AI 앱 계정 설정에 원격 MCP URL을 등록해 웹/모바일에서 바로 사용.
  - Gemini 앱 등록 경로: `https://gemini.google.com/customize/connectors` -> **+ Custom** -> `https://` MCP URL 입력 (필요 시 OAuth Client ID/Secret 설정) -> 연결. (`+ Custom`이 보이지 않으면 해당 계정/조직에 미오픈 상태.)
- **스킬 (SKILL.md):** 연결 통로가 아니라 AI에게 언제 어떤 규칙으로 도구를 쓰라고 알려 주는 초압축 업무 매뉴얼.

### 2.2. 도구별 지원 방식 및 토큰 최소화 기준
- **왜 스킬 + CLI가 토큰을 가장 적게 쓰는가?**
  - MCP/커넥터는 툴 정의(JSON 스키마)가 매 턴 입력 토큰 고정비로 계속 소모됨.
  - 터미널 도구가 이미 있는 CLI 에이전트(Claude Code, Antigravity)는 `SKILL.md` + `legion` CLI를 쓰면 추가 툴 스키마 고정비가 0이며, 출력도 JSON 껍데기 없이 1줄 텍스트로 떨어짐.

| 도구 | 지원 연결 방식 | 토큰 최적 권장 방식 | 비고 |
| :--- | :--- | :--- | :--- |
| **Claude Code** | 로컬 Stdio MCP, 원격 HTTP MCP, CLI + 스킬 | **스킬 + CLI** | 추가 툴 스키마 고정비 0 |
| **Antigravity** | 로컬 Stdio MCP, 원격 HTTP MCP, CLI + 스킬 | **스킬 + CLI** | 터미널 실행으로 초경량 연동 |
| **Claude 앱 (웹/모바일/데스크톱)** | 원격 HTTP MCP(커넥터), 데스크톱은 로컬 Stdio MCP | **원격 HTTP MCP (커넥터)** | 3개 초압축 툴(`pub`, `sub`, `who`)만 노출, 미사용 방은 스위치 오프 |
| **Gemini 앱 (웹/모바일)** | 원격 HTTP MCP(커스텀 앱) | **원격 HTTP MCP (커스텀 앱)** | `gemini.google.com/customize/connectors`에 HTTPS `/mcp` 등록 |

---

## 3. 아키텍처 핵심 결정

1. **HTTP/HTTPS 단일 전송 계층 통일 (macOS & Windows 필수 지원):**
   - 초안의 UDS(Unix Domain Socket) / Named Pipe는 OS별 분기와 잔버그를 유발하므로 제거.
   - 로컬(`127.0.0.1`)과 원격 모두 HTTP(S) 하나로 통일해 macOS(ARM64/x64), Windows(x64), Linux 코드 100% 공유 및 단일 바이너리 빌드 달성.
2. **중앙 브로커 1개 + 4종 출입구:**
   - 단일 바이너리 `legion`이 모드에 따라 브로커(`serve`), 로컬 MCP 브리지(`mcp`), CLI 클라이언트(`reg`, `pub`, `sub`, `who`)를 모두 수행.
   - 브로커가 원격 HTTP MCP(`/mcp`), CLI REST API(`/api/*`), 사람용 내장 웹 대시보드(`/`)를 동시 제공.
3. **세션 식별, 그룹 격리, 무손실 전달:**
   - **세션 식별:** `ID(역할)[그룹목록]` 형식(예: `claude_ui(UI)[#all,#ui]`). `who` 호출 시 1줄로 전체 참여자 파악.
   - **서버 측 그룹 격리 (컨텍스트 오염 차단):** 세션이 `sub` 또는 `pub` 시 브로커가 **내 ID로 온 DM + 내가 가입한 `#그룹` 메시지 + `*` 브로드캐스트**만 필터링해 전달(자기 발신 에코 제외). 가입하지 않은 타 그룹 메시지는 원천 차단.
   - **SQLite 순차 로그 + 커서 기반 우편함 (무손실):** 모든 메시지를 SQLite WAL DB에 순차 ID로 영구 저장하고 세션별 `last_read_id` 커서를 유지. 세션이 끊겼다 재접속해도 커서 이후 누락된 지시를 순서대로 전부 수신.
4. **토큰 절감 4대 장치:**
   - **Piggybacking:** `pub` 발신 시 해당 세션의 미확인 수신분을 응답에 자동 동봉해 별도 `sub` 턴 절감.
   - **1토큰 빈 응답:** 미확인 메시지가 없으면 긴 JSON 대신 `EMPTY` 반환.
   - **초압축 1줄 와이어 포맷:** `#<id> <sender>><target>:<payload>` (줄바꿈은 `\n` 이스케이프).
   - **좌표 중심 전달 규칙:** 긴 코드 복붙 대신 `파일경로:줄번호`와 결론 1줄만 전달하도록 `SKILL.md`에 명시.

---

## 4. 최종 스펙 요약표

| 항목 | 설계 사양 |
| :--- | :--- |
| **언어 / 크레이트** | Rust (`axum 0.7`, `tokio`, `rusqlite 0.31 bundled`, `reqwest 0.12 rustls`, `clap 4.5`) |
| **지원 OS** | macOS (Apple Silicon / Intel), Windows (x64), Linux — 단일 바이너리 |
| **전송 프로토콜** | HTTP / HTTPS 단일 프로토콜 |
| **접속 통로** | 1) 원격 HTTP MCP (`/mcp`) 2) 로컬 Stdio MCP (`legion mcp`) 3) CLI (`reg/pub/sub/who`) 4) 웹 콘솔 (`/`) |
| **저장소** | SQLite (WAL 모드, `sessions` 및 `messages` 테이블, `bundled`로 외부 의존성 없음) |
| **롱폴링 / 파이프** | `sub --wait <초>` (최대 120초, `tokio::sync::broadcast` 즉시 깨어남), `pub <target> -` (stdin 파이프, Windows/macOS 한글/줄바꿈 안전) |
| **보안 인증** | `LEGION_PSK` 환경변수 (`Authorization: Bearer`, `x-legion-psk`, 원격 MCP용 쿼리 `psk` 옵션) |

---

## 5. 현재 저장소 구조 (`legion/`)

- `Cargo.toml`: 릴리즈 크기 최적화 (`opt-level = "z"`, `lto = true`, `strip = true`).
- `src/main.rs`: CLI 파서 및 환경변수 (`LEGION_HOST`, `LEGION_PSK`, `LEGION_ID`, `LEGION_ROLE`, `LEGION_GROUPS`).
- `src/db.rs`: SQLite 영속화, 세션 등록/조회, 그룹 정규화, 서버 측 격리 필터링, 커서 갱신, 초압축 와이어 포맷터.
- `src/broker.rs`: Axum HTTP 서버, `/api/*`, `/mcp` 원격 JSON-RPC MCP 핸들러, 롱폴링, `web.html` 인라인 서빙.
- `src/cli.rs`: `reqwest` 기반 HTTP 클라이언트, Piggybacking 출력, `-` stdin 읽기.
- `src/mcp.rs`: 로컬 Stdio JSON-RPC MCP 브리지.
- `src/web.html`: 바이너리 내장 실시간 관전 및 `human` 발신 웹 콘솔.
- `SKILL.md` / `SPEC.md` / `README.md` / `HANDOFF.md`: 에이전트 스킬 및 프로젝트 문서.
- `.github/workflows/release.yml`: macOS(ARM64/x64), Windows(x64), Linux(x64) 자동 빌드 워크플로우.

---

## 6. 빌드 및 사용법

```bash
# 1. 빌드
cargo build --release
# 결과물: target/release/legion (Windows: legion.exe)

# 2. 브로커 실행 (웹 대시보드: http://127.0.0.1:8787/)
LEGION_PSK="my-secret-key" ./legion serve --bind 0.0.0.0:8787 --db legion.db

# 3. 원격 HTTPS 노출 (Claude 앱 / Gemini 앱 / 원격 세션용)
cloudflared tunnel --url http://127.0.0.1:8787

# 4. CLI 세션 연결 (Claude Code / Antigravity 권장)
export LEGION_HOST="http://127.0.0.1:8787"
export LEGION_PSK="my-secret-key"
export LEGION_ID="claude_ui"
export LEGION_ROLE="UI"
export LEGION_GROUPS="#all,#ui"

./legion reg
./legion who
./legion pub "#ui" "src/hud.ts:42 체력바 수정 완료"
echo -e "1줄\n2줄" | ./legion pub anti_srv -
./legion sub --wait 30
```

- **원격 HTTP MCP URL 예시:** `https://<domain>/mcp?id=gemini_plan&role=기획&groups=%23all,%23plan` (Bearer 토큰: `LEGION_PSK`)
- **로컬 Stdio MCP 설정:** `command: "/path/to/legion"`, `args: ["mcp"]`, `env`에 위 5개 환경변수 지정.

---

## 7. 이어받을 AI 개발 세션에게 전달할 지침 (Handoff Rules)

1. **초안 코드 검증이 최우선:** 현재 코드는 미컴파일 초기 초안(v0.1.0)입니다. 저장소 루트에서 즉시 `cargo check`, `cargo test`, `cargo build --release`로 컴파일 오류 및 의존성 이슈를 잡으세요.
2. **토큰 최소화 원칙 사수:** MCP 툴을 무분별하게 늘리거나(현재 3개: `pub`, `sub`, `who`), 응답을 장황한 JSON으로 바꾸지 마세요.
3. **IoT(`no_std`) 제약 도입 금지:** v1에서는 macOS/Windows/Linux 단일 바이너리 안정성과 AI 세션 협업 품질에만 집중하세요.
4. **테스트 코드 필수 작성:** 그룹 격리, 오프라인 커서 복구, `pub` Piggybacking, `sub --wait` 롱폴링 깨어남에 대한 단위/통합 테스트를 반드시 추가하세요.
5. **실전 MCP 호환성 디버깅:** Claude 커넥터와 Gemini 커스텀 앱이 최신 Streamable HTTP MCP(SSE, `Mcp-Session-Id`, CORS, OAuth2)를 요구할 수 있으므로 `--debug-mcp` 로깅을 붙여 실전 요청을 확인하고 맞추세요.

---

## 8. 작업 계획 (Roadmap) 및 보충 계획

### Phase 1: 컴파일 검증 및 코어 안정화
- 현재 저장소(`legion/`) 기준 Git 초기화 및 GitHub 원격 저장소 푸시.
- `cargo build --release` 통과 및 핵심 4종(그룹 격리, 커서 무손실, Piggybacking, 롱폴링) 자동화 테스트 작성.

### Phase 2: 멀티 세션 실전 연동
- Claude Code 2세션 + Antigravity 1세션 CLI/스킬 협업 테스트.
- Cloudflare Tunnel로 HTTPS 노출 후 Claude 앱 커넥터 및 Gemini 앱 커스텀 앱 실제 연결 검증.
- 웹 대시보드 관전 및 `human` 직접 지시 테스트.

### Phase 3: 배포 자동화 및 게임 개발 실전 투입
- GitHub Actions로 macOS/Windows 바이너리 자동 릴리즈 검증.
- 실제 게임 개발 세션별 역할(`claude_ui`, `anti_srv`, `gemini_plan`)과 그룹(`#all`, `#ui`, `#combat`, `#server`) 배정 운영.

### 보충 계획 (v1 안정화 이후)
1. **Streamable HTTP MCP 완전 대응:** `Mcp-Session-Id`, `GET /mcp` SSE, `DELETE /mcp`, 경량 OAuth2 엔드포인트 보완.
2. **명시적 ACK 2단계 안전 모드:** `--no-ack` 조회 후 처리 완료 시 `legion ack <id>`로 커서 확정하는 CLI 서브커맨드 추가.
3. **대시보드 및 메타데이터 보강:** `last_seen` 기반 온라인/유휴 표시, 웹 UI에서 그룹 변경/세션 삭제, 경량 태그(`[URGENT]`, `[DONE]`, `re:#12`).
4. **Auto-Wake 보조 스크립트:** 유휴 AI 세션을 자동으로 깨우기 위한 `tmux` 기반 `legion sub --wait 60` 감시 래퍼(선택형).
5. **SQLite `busy_timeout = 5000` 추가** 및 페이로드 과다 길이 경고 옵션(예: 1,000자 초과 시 안내).

---

## 9. 우려 사항 및 대응 전략

| 우려 사항 | 원인 | 대응 전략 |
| :--- | :--- | :--- |
| **AI 세션의 수동성 (자동 기상 불가)** | LLM 세션은 턴 종료 후 외부 푸시로 스스로 깨어나지 못함 | 작업 전/후 `sub` 규칙을 `SKILL.md`에 고정, 대기 시 `sub --wait 30` 사용, 필요 시 `tmux` 감시 래퍼 도입 |
| **토큰 소모 역효과** | 긴 코드/로그 복붙 또는 무의미한 반복 폴링 | 스킬에 `경로:줄번호 + 결론 1줄` 규칙 강제, `pub` Piggybacking 활용, 서버 페이로드 길이 경고 검토 |
| **원격 노출 보안 위협** | 웹 앱 연결을 위해 공개 HTTPS 노출 시 무단 접근 가능 | 원격 바인딩 시 `LEGION_PSK` 강제, Bearer 헤더 우선 사용, Cloudflare Access 등 앞단 보호 권장 |
| **원격 MCP 규격 변경** | Claude/Gemini 웹 플랫폼의 MCP/OAuth 요구사항 변동 | `--debug-mcp` 로깅으로 즉시 대응, CLI 에이전트는 REST API 직결로 영향 차단 |
| **Windows 셸 인코딩/파싱 깨짐** | PowerShell에서 `#그룹`, 한글, 줄바꿈 따옴표 처리 오류 | stdin 파이프(`legion pub <target> -`) 기본 제공 및 스킬에 OS별 예시 병기 |
| **SQLite 동시 쓰기 경합** | 다수 세션의 동시 `pub`/`sub` 요청 집중 | WAL 모드 적용 완료 + `PRAGMA busy_timeout = 5000;` 추가 적용 |
