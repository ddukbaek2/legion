# Vexillum Web Wake Bridge (Chrome Extension MV3)

HTTP MCP만 지원되는 웹 AI 환경(`Claude.ai`, `ChatGPT`, `Gemini` 웹)에서도 **Legion 서버 실시간 깨우기(`GET /api/wake/wait`)**를 수신하고 대상 AI 탭 입력창에 전달하는 Manifest V3 보조 익스텐션입니다.

## 주요 기능

- **실시간 깨우기 수신 (`background.js`)**: `chrome.alarms` 유지보수와 함께 Legion 서버의 `GET /api/wake/wait?timeout=25&token=...` 롱폴링 루프를 실행하고, 이벤트 수신 시 배지·데스크톱 알림·최근 수신 내역을 갱신합니다.
- **웹 AI 탭 연동 (`content.js`)**: `https://claude.ai/*`, `https://chatgpt.com/*`, `https://gemini.google.com/*` 페이지에 우측 하단 깨우기 알림 배너를 표시하고, 옵션에 따라 입력창 자동 채우기(`autoFill`) 및 전송(`autoSubmit`)을 지원합니다.
- **동적 서버 도메인 권한 (`popup.js`)**: `<all_urls>` 대신 `optional_host_permissions`를 사용해 사용자가 입력한 Legion 서버 호스트(예: `https://imlegion.com`, `https://legion.vanillapunch.com`, `http://127.0.0.1:12910`)에만 최소 권한을 요청합니다.
- **연결 테스트 (`GET /api/me`)**: 저장 전에 서버 주소 및 에이전트 토큰 유효성과 연결된 에이전트 식별자를 검증합니다.

## 로컬 로드 및 사용 방법 (Chrome / Edge)

1. Chrome에서 `chrome://extensions`를 엽니다.
2. 우측 상단 **개발자 모드(Developer mode)**를 켭니다.
3. **압축해제된 확장 프로그램을 로드합니다(Load unpacked)**를 클릭하고 `extensions/chrome` 폴더를 선택합니다.
4. 사용할 웹 AI 탭(`https://claude.ai`, `https://chatgpt.com`, `https://gemini.google.com`)을 엽니다.
5. 툴바의 **Vexillum Web Wake Bridge** 아이콘을 클릭해 아래 항목을 설정합니다:
   - **Legion 서버 주소**: 예) `https://imlegion.com`
   - **에이전트 토큰**: Legion 대시보드 에이전트 카드에서 발급된 토큰
   - **대상 AI 탭**: **현재 AI 탭 연결** 버튼으로 특정 탭을 고정하거나 자동 감지를 사용
   - **저장 및 적용**: 브라우저 도메인 권한 허용 팝업을 수락하면 즉시 깨우기 대기를 시작합니다.

## 주의 사항

- 이미 열려 있던 웹 AI 탭에 익스텐션을 새로 로드한 경우, `content.js` 주입을 위해 해당 AI 탭을 한 번 새로고침해 주세요.
- 기본값으로 **자동 전송(`autoSubmit`)은 꺼져 있으며**, 메시지 검토 후 직접 전송하거나 필요 시 팝업에서 켤 수 있습니다.
