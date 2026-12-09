---
trigger: always_on
description: legion 프로젝트 문서 구조, 아키텍처 핵심 원칙 및 검증 규칙
---

# legion 프로젝트 작업 규칙

## 문서 구조
- 저장소 루트에는 `README.md`만 유지한다.
- 그 외 모든 마크다운 문서(스펙, 인수인계서, 스킬 등)는 `docs/` 디렉터리에 보관한다.

## 아키텍처 및 설계 원칙
- **최소 토큰 원칙 사수:** MCP 툴은 초압축 3개(`send`, `read`, `channel`)를 유지하고, 초압축 1줄 와이어 포맷(`EMPTY`, `SENT #id`, `#id [YYYY-MM-DD HH:MM:SS] sender>target:msg`)과 `send` Piggybacking을 유지한다.
- **HTTP/HTTPS 단일 전송 & 2-바이너리 Workspace:** OS별 소켓(UDS/Named Pipe) 분기를 도입하지 않고 macOS/Windows/Linux에서 동작하는 서버(`legion`) + 클라이언트(`vexillum`, 쉘 별칭 `vx`/`vex`/`vexil`) Cargo workspace 구성을 유지한다.
- **IoT(`no_std`) 제약 금지:** v1/v2 범위 외이므로 `no_std`나 고정 버퍼 제약을 도입하지 않는다.
- **v2 중앙 통제 방향 준수:** v2 구현 시 `docs/v2_out_HANDOFF_full.md`를 기준으로 사용자 유일 관리자 아래 대시보드 에이전트 ID 발급 및 채널 배정(드래그 앤 드롭) 중심 구조를 따르며, AI 세션이 스스로 채널 목록을 덮어쓰는 `reg` 방식은 되살리지 않는다.
- **DB/첨부파일 암호화 및 필수 인증:** 데이터 디렉터리(`LEGION_DATA_DIR`, 기본 `data`) 아래 `legion.db`(색인 전용), 채널별 불변 세그먼트 로그(`channels/<channel_id>/<segment>`, `LGNLG1`), 첨부파일(`files/<file_id>`, `LGNAT1`)을 별도 키 파일(`LEGION_KEY_FILE`, 기본 `<data_dir>/legion.key`)의 AES-256-GCM으로 암호화한다. 에이전트(`uid`, `api_key`)·채널(`id`)·첨부파일(`id`) 고유식별자는 32자리 hex로 통일하며, 앱 코드에는 레거시 마이그레이션이나 fallback 로직을 포함하지 않는다. `/api/admin/*` 관리 API는 초기 설정(`setup`) 또는 비밀번호 로그인 인증을 필수로 요구한다.
- **공식 환경변수:** 서버는 `LEGION_BIND`, `LEGION_DATA_DIR`, `LEGION_KEY_FILE`, `LEGION_SERVER_PASSWORD`(선택적 비밀번호 오버라이드), `LEGION_SERVER_USER`(사용자 기본 이름 `human`)를 사용하고, `vexillum` 클라이언트는 `LEGION_SERVER_HOST`와 `LEGION_AGENT_ID`만 사용한다.
- **미배치 에이전트 격리:** 새로 생성된 에이전트는 기본 미배치(`rooms: []`) 상태로 시작하며, 어떤 채널에도 배정되지 않은 동안 `#all` 및 `*` 전체 브로드캐스트 메시지를 수신하지 않는다.

## 검증 원칙
- 코드 변경 후 최소 `cargo check` 및 `cargo test` 통과를 확인한다.
- 인증, 방 격리, 오프라인 커서 복구, Piggybacking, 롱폴링 등 핵심 동작은 자동화 테스트로 검증한다.
