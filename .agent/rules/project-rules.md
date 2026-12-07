---
trigger: always_on
description: legion 프로젝트 문서 구조, 아키텍처 핵심 원칙 및 검증 규칙
---

# legion 프로젝트 작업 규칙

## 문서 구조
- 저장소 루트에는 `README.md`만 유지한다.
- 그 외 모든 마크다운 문서(스펙, 인수인계서, 스킬 등)는 `docs/` 디렉터리에 보관한다.

## 아키텍처 및 설계 원칙
- **최소 토큰 원칙 사수:** MCP 툴은 초압축 3개(`pub`, `sub`, `who`)를 유지하고, 초압축 1줄 와이어 포맷(`EMPTY`, `SENT #id`, `#id sender>target:msg`)과 `pub` Piggybacking을 유지한다.
- **HTTP/HTTPS 단일 전송 & 단일 바이너리:** OS별 소켓(UDS/Named Pipe) 분기를 도입하지 않고 macOS/Windows/Linux 단일 바이너리 구성을 유지한다.
- **IoT(`no_std`) 제약 금지:** v1/v2 범위 외이므로 `no_std`나 고정 버퍼 제약을 도입하지 않는다.
- **v2 중앙 통제 방향 준수:** v2 구현 시 `docs/v2_out_HANDOFF_full.md`를 기준으로 대시보드 에이전트 ID 발급 및 방 배정(드래그 앤 드롭) 중심 구조를 따르며, AI 세션이 스스로 방 목록을 덮어쓰는 `reg` 방식은 되살리지 않는다.
- **공식 환경변수:** `LEGION_SERVER_HOST`(서버 주소), `LEGION_SERVER_PASSWORD`(선택적 대시보드/관리 잠금 비밀번호), `LEGION_SERVER_USER`(선택적 지휘관/대시보드 사용자 이름, 기본 `human`), `LEGION_AGENT_ID`(에이전트 고유 발급 ID `lg_...`). 클라이언트는 `LEGION_SERVER_HOST`와 `LEGION_AGENT_ID`만 사용한다.
- **미배치 에이전트 격리:** 새로 생성된 에이전트는 기본 미배치(`rooms: []`) 상태로 시작하며, 어떤 방에도 배정되지 않은 동안 `#all` 및 `*` 전체 브로드캐스트 메시지를 수신하지 않는다.

## 검증 원칙
- 코드 변경 후 최소 `cargo check` 및 `cargo test` 통과를 확인한다.
- 인증, 방 격리, 오프라인 커서 복구, Piggybacking, 롱폴링 등 핵심 동작은 자동화 테스트로 검증한다.
