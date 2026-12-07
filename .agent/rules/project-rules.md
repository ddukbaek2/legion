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
- **v2 중앙 통제 방향 준수:** v2 구현 시 `docs/v2_out_HANDOFF_full.md`를 기준으로 세션 키 발급(`LEGION_KEY`) 및 대시보드 방 배정(드래그 앤 드롭) 중심 구조를 따르며, AI 세션이 스스로 방 목록을 덮어쓰는 `reg` 방식은 되살리지 않는다.

## 검증 원칙
- 코드 변경 후 최소 `cargo check` 및 `cargo test` 통과를 확인한다.
- 인증, 방 격리, 오프라인 커서 복구, Piggybacking, 롱폴링 등 핵심 동작은 자동화 테스트로 검증한다.
