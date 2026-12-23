const STORAGE_KEYS = {
  serverHost: "legionServerHost",
  agentToken: "legionAgentToken",
  enabled: "legionWakeEnabled",
  autoFill: "legionAutoFill",
  autoSubmit: "legionAutoSubmit",
  autoUploadAssets: "legionAutoUploadAssets",
  freshChatMode: "legionFreshChatMode",
  freshChatTarget: "legionFreshChatTarget",
  boundTabId: "legionBoundTabId",
  boundTabTitle: "legionBoundTabTitle",
  boundTabOrigin: "legionBoundTabOrigin",
  connectionStatus: "legionConnectionStatus",
  agentIdentity: "legionAgentIdentity",
  lastError: "legionLastError",
  recentWakes: "legionRecentWakes"
};

const SUPPORTED_AI_HOSTS = [
  "claude.ai",
  "chatgpt.com",
  "gemini.google.com"
];

/**
 * Returns localized UI text based on browser language.
 * @returns {object}
 */
function getLocalizedStrings() {
  const browserLanguage = typeof navigator.language === "string" ? navigator.language.toLowerCase() : "en";
  if (browserLanguage.startsWith("ko")) {
    return {
      popupTitle: "Vexillum 웹 깨우기 브리지",
      popupSubtitle: "웹 AI 탭용 실시간 /api/wake/wait 수신기",
      statusListening: "대기 중",
      statusError: "오류",
      statusIdle: "꺼짐",
      identityLabel: "연결된 에이전트",
      serverHostLabel: "Legion 서버 주소",
      agentTokenLabel: "에이전트 토큰",
      showToken: "보기",
      hideToken: "숨김",
      wakeEnabledLabel: "백그라운드 실시간 깨우기 활성화",
      autoFillLabel: "깨우기 수신 시 AI 입력창 자동 채우기",
      autoSubmitLabel: "자동 채우기 후 전송 버튼 자동 클릭",
      autoUploadAssetsLabel: "AI 생성 에셋 자동 업로드 ([LEGION_ASSET])",
      freshChatModeLabel: "자동 새 채팅 모드 (세션 오염 방지)",
      freshChatModeOffOption: "사용 안 함",
      freshChatModeAfterAssetOption: "에셋 생성 후 다음 깨우기 시 새 채팅",
      freshChatModeAlwaysOption: "매 깨우기마다 새 채팅",
      freshChatTargetLabel: "새 채팅 대상 노트북(폴더) 이름 또는 URL",
      bindFreshChatTarget: "현재 URL",
      boundTabLabel: "대상 AI 탭",
      autoDetectTab: "자동 선택 (현재 열려 있는 AI 탭)",
      bindCurrentTab: "현재 AI 탭 연결",
      clearBoundTab: "연결 해제",
      saveSettings: "저장 및 적용",
      testConnection: "연결 테스트",
      recentWakesTitle: "최근 수신 내역",
      clearRecent: "비우기",
      emptyRecent: "아직 수신한 깨우기 이벤트가 없습니다.",
      copyPrompt: "프롬프트 복사",
      copiedPrompt: "복사됨",
      invalidUrlError: "유효한 http:// 또는 https:// 서버 주소를 입력해 주세요.",
      permissionDeniedError: "해당 서버 도메인 접근 권한이 거부되었습니다.",
      unsupportedTabError: "현재 탭이 Claude.ai, ChatGPT 또는 Gemini가 아닙니다.",
      testSucceeded: "연결 확인 완료",
      testFailed: "연결 테스트 실패"
    };
  }
  return {
    popupTitle: "Vexillum Web Wake",
    popupSubtitle: "Real-time /api/wake/wait bridge for Web AI",
    statusListening: "LISTENING",
    statusError: "ERROR",
    statusIdle: "IDLE",
    identityLabel: "Connected Agent",
    serverHostLabel: "Legion Server URL",
    agentTokenLabel: "Agent Token",
    showToken: "Show",
    hideToken: "Hide",
    wakeEnabledLabel: "Enable background real-time wake listener",
    autoFillLabel: "Auto-fill web AI composer on wake",
    autoSubmitLabel: "Auto-click send button after fill",
    autoUploadAssetsLabel: "Auto-upload AI generated assets ([LEGION_ASSET])",
    freshChatModeLabel: "Auto Fresh Chat Mode (avoid tool pollution)",
    freshChatModeOffOption: "Off",
    freshChatModeAfterAssetOption: "After media upload on next wake",
    freshChatModeAlwaysOption: "Always start fresh chat per wake",
    freshChatTargetLabel: "Fresh Chat Notebook/Folder Name or URL",
    bindFreshChatTarget: "Current URL",
    boundTabLabel: "Target AI Tab",
    autoDetectTab: "Auto-detect active supported AI tab",
    bindCurrentTab: "Bind Current AI Tab",
    clearBoundTab: "Clear",
    saveSettings: "Save & Apply",
    testConnection: "Test Connection",
    recentWakesTitle: "Recent Wake Events",
    clearRecent: "Clear",
    emptyRecent: "No wake events received yet.",
    copyPrompt: "Copy Prompt",
    copiedPrompt: "Copied",
    invalidUrlError: "Enter a valid http:// or https:// server URL.",
    permissionDeniedError: "Host permission was not granted for this server URL.",
    unsupportedTabError: "Active tab is not Claude.ai, ChatGPT, or Gemini.",
    testSucceeded: "Connection verified",
    testFailed: "Connection test failed"
  };
}

/**
 * Parses a server URL synchronously and builds an origin match pattern.
 * @param {string} rawServerHost
 * @returns {{ normalizedHost: string, originPattern: string }|null}
 */
function parseServerOriginPattern(rawServerHost) {
  if (typeof rawServerHost !== "string") {
    return null;
  }
  const trimmedHost = rawServerHost.trim().replace(/\/+$/, "");
  if (!trimmedHost) {
    return null;
  }
  try {
    const parsedUrl = new URL(trimmedHost);
    if (parsedUrl.protocol !== "http:" && parsedUrl.protocol !== "https:") {
      return null;
    }
    return {
      normalizedHost: trimmedHost,
      originPattern: `${parsedUrl.origin}/*`
    };
  }
  catch (parseError) {
    return null;
  }
}

/**
 * Displays or hides the popup error banner.
 * @param {string} errorMessage
 */
function setErrorMessage(errorMessage) {
  const errorBanner = document.getElementById("errorBanner");
  if (!errorBanner) {
    return;
  }
  if (errorMessage) {
    errorBanner.textContent = errorMessage;
    errorBanner.classList.remove("hidden");
  }
  else {
    errorBanner.textContent = "";
    errorBanner.classList.add("hidden");
  }
}

/**
 * Renders the recent wake event list in the popup.
 * @param {Array<object>} recentWakes
 * @param {object} labels
 */
function renderRecentWakes(recentWakes, labels) {
  const recentList = document.getElementById("recentWakesList");
  const emptyLabel = document.getElementById("emptyRecentLabel");
  if (!recentList || !emptyLabel) {
    return;
  }

  recentList.textContent = "";
  const items = Array.isArray(recentWakes) ? recentWakes : [];
  if (items.length === 0) {
    emptyLabel.classList.remove("hidden");
    return;
  }

  emptyLabel.classList.add("hidden");
  for (let index = 0; index < items.length; index += 1) {
    const wakeItem = items[index];
    const listItem = document.createElement("li");
    listItem.className = "recent-item";

    const topRow = document.createElement("div");
    topRow.className = "recent-item-top";

    const targetLabel = document.createElement("span");
    const targetText = wakeItem && wakeItem.target ? wakeItem.target : "#channel";
    const senderText = wakeItem && wakeItem.sender ? wakeItem.sender : "Legion";
    targetLabel.textContent = `${targetText} / ${senderText}`;

    const timestampLabel = document.createElement("span");
    timestampLabel.textContent = wakeItem && wakeItem.receivedAt
      ? new Date(wakeItem.receivedAt).toLocaleTimeString()
      : "";

    topRow.appendChild(targetLabel);
    topRow.appendChild(timestampLabel);

    const promptParagraph = document.createElement("div");
    promptParagraph.className = "recent-item-prompt";
    const promptValue = wakeItem && wakeItem.promptText ? wakeItem.promptText : "";
    promptParagraph.textContent = promptValue;

    const copyButton = document.createElement("button");
    copyButton.type = "button";
    copyButton.className = "secondary-button compact-button";
    copyButton.textContent = labels.copyPrompt;
    copyButton.addEventListener("click", async function handleCopyWakeClick() {
      try {
        await navigator.clipboard.writeText(promptValue);
        copyButton.textContent = labels.copiedPrompt;
      }
      catch (clipboardError) {
        // Ignore clipboard errors
      }
    });

    listItem.appendChild(topRow);
    listItem.appendChild(promptParagraph);
    listItem.appendChild(copyButton);
    recentList.appendChild(listItem);
  }
}

/**
 * Loads current extension state from chrome.storage.local and populates all popup controls.
 * @param {object} labels
 * @returns {Promise<void>}
 */
async function refreshPopupFromStorage(labels) {
  const storageState = await chrome.storage.local.get({
    [STORAGE_KEYS.serverHost]: "https://imlegion.com",
    [STORAGE_KEYS.agentToken]: "",
    [STORAGE_KEYS.enabled]: false,
    [STORAGE_KEYS.autoFill]: true,
    [STORAGE_KEYS.autoSubmit]: false,
    [STORAGE_KEYS.autoUploadAssets]: true,
    [STORAGE_KEYS.freshChatMode]: "off",
    [STORAGE_KEYS.freshChatTarget]: "",
    [STORAGE_KEYS.boundTabId]: null,
    [STORAGE_KEYS.boundTabTitle]: "",
    [STORAGE_KEYS.boundTabOrigin]: "",
    [STORAGE_KEYS.connectionStatus]: "idle",
    [STORAGE_KEYS.agentIdentity]: "",
    [STORAGE_KEYS.lastError]: "",
    [STORAGE_KEYS.recentWakes]: []
  });

  const serverHostInput = document.getElementById("serverHostInput");
  const agentTokenInput = document.getElementById("agentTokenInput");
  const wakeEnabledCheckbox = document.getElementById("wakeEnabledCheckbox");
  const autoFillCheckbox = document.getElementById("autoFillCheckbox");
  const autoSubmitCheckbox = document.getElementById("autoSubmitCheckbox");
  const autoUploadAssetsCheckbox = document.getElementById("autoUploadAssetsCheckbox");
  const freshChatModeSelect = document.getElementById("freshChatModeSelect");
  const freshChatTargetInput = document.getElementById("freshChatTargetInput");
  const boundTabValue = document.getElementById("boundTabValue");
  const statusBadge = document.getElementById("statusBadge");
  const identityCard = document.getElementById("identityCard");
  const identityValue = document.getElementById("identityValue");

  if (serverHostInput) {
    serverHostInput.value = storageState[STORAGE_KEYS.serverHost] || "https://imlegion.com";
  }
  if (agentTokenInput) {
    agentTokenInput.value = storageState[STORAGE_KEYS.agentToken] || "";
  }
  if (wakeEnabledCheckbox) {
    wakeEnabledCheckbox.checked = Boolean(storageState[STORAGE_KEYS.enabled]);
  }
  if (autoFillCheckbox) {
    autoFillCheckbox.checked = Boolean(storageState[STORAGE_KEYS.autoFill]);
  }
  if (autoSubmitCheckbox) {
    autoSubmitCheckbox.checked = Boolean(storageState[STORAGE_KEYS.autoSubmit]);
  }
  if (autoUploadAssetsCheckbox) {
    autoUploadAssetsCheckbox.checked = storageState[STORAGE_KEYS.autoUploadAssets] !== false;
  }
  if (freshChatModeSelect) {
    freshChatModeSelect.value = storageState[STORAGE_KEYS.freshChatMode] || "off";
  }
  if (freshChatTargetInput) {
    freshChatTargetInput.value = storageState[STORAGE_KEYS.freshChatTarget] || "";
  }

  if (boundTabValue) {
    if (storageState[STORAGE_KEYS.boundTabId]) {
      const boundTitle = storageState[STORAGE_KEYS.boundTabTitle] || `Tab #${storageState[STORAGE_KEYS.boundTabId]}`;
      boundTabValue.textContent = boundTitle;
    }
    else {
      boundTabValue.textContent = labels.autoDetectTab;
    }
  }

  const statusValue = storageState[STORAGE_KEYS.connectionStatus] || "idle";
  if (statusBadge) {
    statusBadge.dataset.state = statusValue;
    switch (statusValue) {
      case "listening": {
        statusBadge.textContent = labels.statusListening;
        break;
      }
      case "error": {
        statusBadge.textContent = labels.statusError;
        break;
      }
      default: {
        statusBadge.textContent = labels.statusIdle;
        break;
      }
    }
  }

  const identityText = storageState[STORAGE_KEYS.agentIdentity] || "";
  if (identityCard && identityValue) {
    if (identityText) {
      identityValue.textContent = identityText;
      identityCard.classList.remove("hidden");
    }
    else {
      identityCard.classList.add("hidden");
    }
  }

  setErrorMessage(storageState[STORAGE_KEYS.lastError] || "");
  renderRecentWakes(storageState[STORAGE_KEYS.recentWakes], labels);
}

/**
 * Applies localized text strings to static popup elements.
 * @param {object} labels
 */
function applyLocalizedLabels(labels) {
  const assignments = {
    popupTitle: labels.popupTitle,
    popupSubtitle: labels.popupSubtitle,
    identityLabel: labels.identityLabel,
    serverHostLabel: labels.serverHostLabel,
    agentTokenLabel: labels.agentTokenLabel,
    toggleTokenButton: labels.showToken,
    wakeEnabledLabel: labels.wakeEnabledLabel,
    autoFillLabel: labels.autoFillLabel,
    autoSubmitLabel: labels.autoSubmitLabel,
    autoUploadAssetsLabel: labels.autoUploadAssetsLabel,
    freshChatModeLabel: labels.freshChatModeLabel,
    freshChatModeOffOption: labels.freshChatModeOffOption,
    freshChatModeAfterAssetOption: labels.freshChatModeAfterAssetOption,
    freshChatModeAlwaysOption: labels.freshChatModeAlwaysOption,
    freshChatTargetLabel: labels.freshChatTargetLabel,
    bindFreshChatTargetButton: labels.bindFreshChatTarget,
    boundTabLabel: labels.boundTabLabel,
    bindCurrentTabButton: labels.bindCurrentTab,
    clearBoundTabButton: labels.clearBoundTab,
    saveSettingsButton: labels.saveSettings,
    testConnectionButton: labels.testConnection,
    recentWakesTitle: labels.recentWakesTitle,
    clearRecentButton: labels.clearRecent,
    emptyRecentLabel: labels.emptyRecent
  };

  const elementIds = Object.keys(assignments);
  for (let index = 0; index < elementIds.length; index += 1) {
    const elementId = elementIds[index];
    const targetElement = document.getElementById(elementId);
    if (targetElement) {
      targetElement.textContent = assignments[elementId];
    }
  }
}

document.addEventListener("DOMContentLoaded", async function handlePopupReady() {
  const labels = getLocalizedStrings();
  applyLocalizedLabels(labels);
  await refreshPopupFromStorage(labels);

  const toggleTokenButton = document.getElementById("toggleTokenButton");
  const agentTokenInput = document.getElementById("agentTokenInput");
  if (toggleTokenButton && agentTokenInput) {
    toggleTokenButton.addEventListener("click", function handleToggleToken() {
      if (agentTokenInput.type === "password") {
        agentTokenInput.type = "text";
        toggleTokenButton.textContent = labels.hideToken;
      }
      else {
        agentTokenInput.type = "password";
        toggleTokenButton.textContent = labels.showToken;
      }
    });
  }

  const bindCurrentTabButton = document.getElementById("bindCurrentTabButton");
  if (bindCurrentTabButton) {
    bindCurrentTabButton.addEventListener("click", async function handleBindTab() {
      setErrorMessage("");
      const activeTabs = await chrome.tabs.query({
        active: true,
        currentWindow: true
      });
      if (activeTabs.length === 0 || !activeTabs[0].url) {
        setErrorMessage(labels.unsupportedTabError);
        return;
      }
      const activeTab = activeTabs[0];
      let parsedTabUrl = null;
      try {
        parsedTabUrl = new URL(activeTab.url);
      }
      catch (urlError) {
        setErrorMessage(labels.unsupportedTabError);
        return;
      }
      if (!SUPPORTED_AI_HOSTS.includes(parsedTabUrl.hostname)) {
        setErrorMessage(labels.unsupportedTabError);
        return;
      }
      await chrome.storage.local.set({
        [STORAGE_KEYS.boundTabId]: activeTab.id,
        [STORAGE_KEYS.boundTabTitle]: activeTab.title || parsedTabUrl.hostname,
        [STORAGE_KEYS.boundTabOrigin]: parsedTabUrl.origin
      });
      await refreshPopupFromStorage(labels);
    });
  }

  const clearBoundTabButton = document.getElementById("clearBoundTabButton");
  if (clearBoundTabButton) {
    clearBoundTabButton.addEventListener("click", async function handleClearBoundTab() {
      await chrome.storage.local.set({
        [STORAGE_KEYS.boundTabId]: null,
        [STORAGE_KEYS.boundTabTitle]: "",
        [STORAGE_KEYS.boundTabOrigin]: ""
      });
      await refreshPopupFromStorage(labels);
    });
  }

  const bindFreshChatTargetButton = document.getElementById("bindFreshChatTargetButton");
  if (bindFreshChatTargetButton) {
    bindFreshChatTargetButton.addEventListener("click", async function handleBindFreshChatTarget() {
      const activeTabs = await chrome.tabs.query({
        active: true,
        currentWindow: true
      });
      if (activeTabs.length === 0 || !activeTabs[0].url) {
        setErrorMessage(labels.unsupportedTabError);
        return;
      }
      const activeTab = activeTabs[0];
      let parsedTabUrl = null;
      try {
        parsedTabUrl = new URL(activeTab.url);
      }
      catch (urlError) {
        setErrorMessage(labels.unsupportedTabError);
        return;
      }
      if (!SUPPORTED_AI_HOSTS.includes(parsedTabUrl.hostname)) {
        setErrorMessage(labels.unsupportedTabError);
        return;
      }
      const freshChatTargetInput = document.getElementById("freshChatTargetInput");
      if (freshChatTargetInput) {
        freshChatTargetInput.value = activeTab.url;
      }
      setErrorMessage("");
    });
  }

  const saveSettingsButton = document.getElementById("saveSettingsButton");
  if (saveSettingsButton) {
    saveSettingsButton.addEventListener("click", async function handleSaveSettings() {
      const serverHostInput = document.getElementById("serverHostInput");
      const tokenInput = document.getElementById("agentTokenInput");
      const wakeEnabledCheckbox = document.getElementById("wakeEnabledCheckbox");
      const autoFillCheckbox = document.getElementById("autoFillCheckbox");
      const autoSubmitCheckbox = document.getElementById("autoSubmitCheckbox");
      const autoUploadAssetsCheckbox = document.getElementById("autoUploadAssetsCheckbox");
      const freshChatModeSelect = document.getElementById("freshChatModeSelect");
      const freshChatTargetInput = document.getElementById("freshChatTargetInput");

      const parsedOrigin = parseServerOriginPattern(serverHostInput ? serverHostInput.value : "");
      if (!parsedOrigin) {
        setErrorMessage(labels.invalidUrlError);
        return;
      }

      // Must call chrome.permissions.request synchronously before any other await to keep the user gesture alive
      const permissionGranted = await chrome.permissions.request({
        origins: [parsedOrigin.originPattern]
      });
      if (!permissionGranted) {
        setErrorMessage(labels.permissionDeniedError);
        return;
      }

      setErrorMessage("");
      const trimmedToken = tokenInput ? tokenInput.value.trim() : "";
      const isEnabled = wakeEnabledCheckbox ? Boolean(wakeEnabledCheckbox.checked) : false;
      const isAutoFill = autoFillCheckbox ? Boolean(autoFillCheckbox.checked) : true;
      const isAutoSubmit = autoSubmitCheckbox ? Boolean(autoSubmitCheckbox.checked) : false;
      const isAutoUploadAssets = autoUploadAssetsCheckbox ? Boolean(autoUploadAssetsCheckbox.checked) : true;
      const freshChatMode = freshChatModeSelect ? freshChatModeSelect.value : "off";
      const freshChatTarget = freshChatTargetInput ? freshChatTargetInput.value.trim() : "";

      await chrome.storage.local.set({
        [STORAGE_KEYS.serverHost]: parsedOrigin.normalizedHost,
        [STORAGE_KEYS.agentToken]: trimmedToken,
        [STORAGE_KEYS.enabled]: isEnabled,
        [STORAGE_KEYS.autoFill]: isAutoFill,
        [STORAGE_KEYS.autoSubmit]: isAutoSubmit,
        [STORAGE_KEYS.autoUploadAssets]: isAutoUploadAssets,
        [STORAGE_KEYS.freshChatMode]: freshChatMode,
        [STORAGE_KEYS.freshChatTarget]: freshChatTarget,
        [STORAGE_KEYS.lastError]: ""
      });

      await chrome.runtime.sendMessage({ type: "LEGION_SETTINGS_SAVED" });
      await refreshPopupFromStorage(labels);
    });
  }

  const testConnectionButton = document.getElementById("testConnectionButton");
  if (testConnectionButton) {
    testConnectionButton.addEventListener("click", async function handleTestConnection() {
      const serverHostInput = document.getElementById("serverHostInput");
      const tokenInput = document.getElementById("agentTokenInput");

      const parsedOrigin = parseServerOriginPattern(serverHostInput ? serverHostInput.value : "");
      if (!parsedOrigin) {
        setErrorMessage(labels.invalidUrlError);
        return;
      }

      const permissionGranted = await chrome.permissions.request({
        origins: [parsedOrigin.originPattern]
      });
      if (!permissionGranted) {
        setErrorMessage(labels.permissionDeniedError);
        return;
      }

      setErrorMessage("");
      const trimmedToken = tokenInput ? tokenInput.value.trim() : "";
      const testResult = await chrome.runtime.sendMessage({
        type: "LEGION_TEST_CONNECTION",
        serverHost: parsedOrigin.normalizedHost,
        agentToken: trimmedToken
      });
      if (testResult && testResult.ok) {
        await chrome.storage.local.set({
          [STORAGE_KEYS.serverHost]: parsedOrigin.normalizedHost,
          [STORAGE_KEYS.agentToken]: trimmedToken,
          [STORAGE_KEYS.lastError]: ""
        });
        await refreshPopupFromStorage(labels);
      }
      else {
        const failureReason = testResult && testResult.error ? testResult.error : labels.testFailed;
        setErrorMessage(`${labels.testFailed}: ${failureReason}`);
      }
    });
  }

  const clearRecentButton = document.getElementById("clearRecentButton");
  if (clearRecentButton) {
    clearRecentButton.addEventListener("click", async function handleClearRecent() {
      await chrome.runtime.sendMessage({ type: "LEGION_CLEAR_RECENT_WAKES" });
      await refreshPopupFromStorage(labels);
    });
  }
});
