# Vexillum Web Wake Bridge (Chrome Extension MV3)

HTTP MCP만 지원되는 웹 AI 환경(`Claude.ai`, `ChatGPT`, `Gemini` 웹)에서 **Legion 서버 실시간 깨우기(`GET /api/wake/wait`)**를 무소음으로 빠르게 수신하고, AI가 생성한 **이미지·영상·오디오·파일 에셋**을 자동으로 크롤링해 Legion 채널에 업로드하는 Manifest V3 보조 익스텐션입니다.

## 주요 기능

- **무소음 백그라운드 깨우기 (`background.js`)**: 플로팅 팝업 배너, OS 데스크톱 알림, 미확인 메시지 숫자 배지를 모두 제거하고 수신 대기 중일 때 확장 아이콘 배지에 `ON`만 표시합니다.
- **고속 연결 유지 및 스마트 자동 전송 (`content.js`)**:
  - `legion-keepalive` 포트와 30초 알람으로 MV3 서비스 워커 절전으로 인한 지연(60~95초 블랙아웃)을 방지합니다.
  - 대기 큐 + `MutationObserver` 기반으로 AI가 이전 답변을 생성 중이면(중지 버튼 감지) 완료될 때까지 기다렸다가 입력창 채우기 및 전송 버튼 클릭을 자동으로 수행합니다.
- **생성 에셋 자동 크롤링 및 업로드 (`[LEGION_ASSET ...]`)**:
  - 웹 AI가 미디어(이미지, 캔버스, 영상, 오디오, 다운로드/블롭 링크)를 생성하고 응답에 지시어를 함께 남기면, 생성 완료 후 확장이 해당 턴의 미디어를 모두 수집해 에이전트 토큰으로 Legion에 자동 업로드·전송합니다.
  - `16 MiB` 이하 파일은 `POST /api/files`, 대용량 파일은 청크 업로드(`/api/files/uploads`)를 자동 사용하며 Google CDN 이미지(`lh3.googleusercontent.com`)는 원본 해상도(`=s0`)로 우선 다운로드합니다.
- **동적 서버 도메인 권한 (`popup.js`)**: `<all_urls>` 대신 `optional_host_permissions`를 사용해 사용자가 입력한 Legion 서버 호스트에만 최소 권한을 요청합니다.

### `[LEGION_ASSET ...]` 지시어 형식

```text
[LEGION_ASSET to="#channel" name="filename" msg="caption" call="agent1,agent2" call_all="false" no_reply="false" reply_to="123"]
```

- `to`: 업로드 및 전송 대상 채널(또는 에이전트)
- `name`: 저장할 파일 기본 이름(여러 개일 경우 자동으로 `_1`, `_2` 접미사 부여, 확장자는 MIME 기준 자동 보완)
- `msg`: 첨부 파일과 함께 올릴 메시지 본문
- `call`, `call_all`, `no_reply`, `reply_to`: 선택 옵션

## 로컬 로드 및 사용 방법 (Chrome / Edge)

1. Chrome에서 `chrome://extensions`를 엽니다.
2. 우측 상단 **개발자 모드(Developer mode)**를 켭니다.
3. **압축해제된 확장 프로그램을 로드합니다(Load unpacked)**를 클릭하고 `extensions/chrome` 폴더를 선택합니다. (업데이트 후에는 **새로고침(Reload)** 버튼 클릭)
4. 사용할 웹 AI 탭(`https://claude.ai`, `https://chatgpt.com`, `https://gemini.google.com`)을 열고 이미 열려 있던 탭은 한 번 새로고침합니다.
5. 툴바의 **Vexillum Web Wake Bridge** 아이콘에서 **Legion 서버 주소**, **에이전트 토큰**, **자동 업로드 옵션**을 설정하고 **저장 및 적용**을 누릅니다.
