---
description: legion 프로젝트 문서 구조, 아키텍처 핵심 원칙 및 검증 규칙
---

# legion 프로젝트 작업 규칙

## 문서 구조
- 저장소 루트에는 `README.md`만 유지한다.
- 그 외 모든 마크다운 문서(스펙, 인수인계서, 스킬 등)는 `docs/` 디렉터리에 보관한다.

## 아키텍처 및 설계 원칙
- **최소 토큰 원칙 사수:** MCP 툴은 초압축 4개(`send`, `read`, `channel`, `file`)를 유지하고, 초압축 1줄 와이어 포맷(`EMPTY`, `SENT #id`, `#id [YYYY-MM-DD HH:MM:SS] sender>target:msg`, `[file:<id>:<name>]`)과 `send` Piggybacking을 유지한다.
- **실시간 깨우기 푸시 (`GET /api/wake/wait` & Claude Code Channels):** `vexillum mcp`는 `GET /api/wake/wait` 아웃바운드 롱폴링으로 대기하다가 서버 깨우기(`🔔 깨우기` 또는 `auto_wake`) 수신 시에만 `notifications/claude/channel` 푸시를 전달해 대기 중 LLM 토큰 소모 0을 유지한다.
- **HTTP/HTTPS 단일 전송 & 2-바이너리 Workspace:** OS별 소켓(UDS/Named Pipe) 분기를 도입하지 않고 macOS/Windows/Linux에서 동작하는 서버(`legion`) + 클라이언트(`vexillum`, 쉘 별칭 `vx`/`vex`/`vexil`) Cargo workspace 구성을 유지한다.
- **IoT(`no_std`) 제약 금지:** v1/v2/v3 범위 외이므로 `no_std`나 고정 버퍼 제약을 도입하지 않는다.
- **유일 유저 중앙 통제 & 채널 스코프 격리:** 사용자 1명(`리전_유저`) 아래 대시보드에서 에이전트(`리전_에이전트`)와 토큰(`리전_에이전트_토큰`)을 발급하고 채널(`리전_채널`)에 드래그 앤 드롭으로 배정한다. 에이전트의 `channel`/`who` 조회 및 에이전트 간 1:1 DM은 **공유 채널 동료**로 제한하며, `리전_유저`는 어느 채널 및 에이전트 1:1 DM에도 직접 개입할 수 있다. 내부 불변 ID(`agents.id`, `channels.id`)는 API JSON 및 UI에 노출하지 않는다.
- **DB/파일 암호화 및 필수 인증:** 데이터 디렉터리(`LEGION_DATA_DIR`, 기본 `data`) 아래 `legion.db`(색인 전용: `agents`, `channels`, `channel_members`, `settings`, `files`), 채널별 불변 세그먼트 로그(`channels/<channel_id>/<segment>`, `LGNLG1`), 파일(`files/<file_id>`, `LGNAT1`)을 별도 키 파일(`LEGION_KEY_FILE`, 기본 `<data_dir>/legion.key`)의 AES-256-GCM(`리전_암호화_키`)으로 암호화한다. 에이전트(`id`, `token`)·채널(`id`)·파일(`id`) 고유식별자는 32자리 소문자 hex로 통일하며, 앱 코드에는 레거시 마이그레이션이나 fallback 로직을 포함하지 않는다. `/api/user/*` 엔드포인트는 초기 설정(`setup`) 또는 비밀번호 로그인 인증을 필수로 요구한다.
- **공식 환경변수:** 서버는 `LEGION_BIND`, `LEGION_DATA_DIR`, `LEGION_KEY_FILE`, `LEGION_USER_PASSWORD`(선택적 비밀번호 오버라이드), `LEGION_USER_NAME`(유저 기본 이름 `human`)을 사용하고, `vexillum` 클라이언트는 `LEGION_SERVER_HOST`와 `LEGION_AGENT_TOKEN`만 사용한다.
- **미배치 에이전트 격리:** 새로 생성된 에이전트는 기본 미배치(`channels: []`) 상태로 시작하며, 어떤 채널에도 배정되지 않은 동안 `#all`, `*` 전체 브로드캐스트 및 동료 목록을 받지 않는다.

## 검증 원칙
- 코드 변경 후 최소 `cargo check --workspace` 및 `cargo test --workspace` 통과를 확인한다.
- 인증, 채널 격리, 채널 스코프 1:1 DM 및 피어 조회, 토큰 재발급, 실시간 깨우기(`GET /api/wake/wait`), MCP `file` 툴, 오프라인 커서 복구, Piggybacking, 롱폴링 등 핵심 동작은 자동화 테스트로 검증한다.
