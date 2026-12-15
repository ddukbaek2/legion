const STORAGE_KEYS = {
  serverHost: "legionServerHost",
  agentToken: "legionAgentToken",
  enabled: "legionWakeEnabled",
  autoFill: "legionAutoFill",
  autoSubmit: "legionAutoSubmit",
  boundTabId: "legionBoundTabId",
  boundTabTitle: "legionBoundTabTitle",
  boundTabOrigin: "legionBoundTabOrigin",
  connectionStatus: "legionConnectionStatus",
  agentIdentity: "legionAgentIdentity",
  lastError: "legionLastError",
  recentWakes: "legionRecentWakes",
  pollLeaseUntil: "legionPollLeaseUntil",
  pollNonce: "legionPollNonce"
};

const KEEPALIVE_ALARM_NAME = "legion-wake-keepalive";
const WAKE_WAIT_TIMEOUT_SECONDS = 25;
const LEASE_DURATION_MILLISECONDS = 35000;
const RETRY_DELAY_MILLISECONDS = 3000;
const SUPPORTED_AI_PATTERNS = [
  "https://claude.ai/*",
  "https://chatgpt.com/*",
  "https://gemini.google.com/*"
];

/**
 * Normalizes a server host URL by trimming whitespace and trailing slashes.
 * @param {string} rawServerHost
 * @returns {string}
 */
function normalizeServerHost(rawServerHost) {
  if (typeof rawServerHost !== "string") {
    return "";
  }
  const trimmedHost = rawServerHost.trim();
  return trimmedHost.replace(/\/+$/, "");
}

/**
 * Reads extension configuration and state from chrome.storage.local.
 * @returns {Promise<object>}
 */
async function readStorageState() {
  const defaults = {
    [STORAGE_KEYS.serverHost]: "https://imlegion.com",
    [STORAGE_KEYS.agentToken]: "",
    [STORAGE_KEYS.enabled]: false,
    [STORAGE_KEYS.autoFill]: true,
    [STORAGE_KEYS.autoSubmit]: false,
    [STORAGE_KEYS.boundTabId]: null,
    [STORAGE_KEYS.boundTabTitle]: "",
    [STORAGE_KEYS.boundTabOrigin]: "",
    [STORAGE_KEYS.connectionStatus]: "idle",
    [STORAGE_KEYS.agentIdentity]: "",
    [STORAGE_KEYS.lastError]: "",
    [STORAGE_KEYS.recentWakes]: [],
    [STORAGE_KEYS.pollLeaseUntil]: 0,
    [STORAGE_KEYS.pollNonce]: ""
  };
  return await chrome.storage.local.get(defaults);
}

/**
 * Updates extension action badge text and color based on current state.
 * @param {string} status
 * @param {number} recentCount
 * @returns {Promise<void>}
 */
async function updateActionBadge(status, recentCount) {
  let badgeText = "";
  let badgeColor = "#64748b";
  switch (status) {
    case "listening": {
      if (recentCount > 0) {
        badgeText = String(recentCount);
      }
      else {
        badgeText = "ON";
      }
      badgeColor = "#15803d";
      break;
    }
    case "error": {
      badgeText = "ERR";
      badgeColor = "#b91c1c";
      break;
    }
    default: {
      badgeText = "";
      badgeColor = "#64748b";
      break;
    }
  }
  await chrome.action.setBadgeText({ text: badgeText });
  await chrome.action.setBadgeBackgroundColor({ color: badgeColor });
}

/**
 * Sleeps for the specified duration in milliseconds.
 * @param {number} durationMilliseconds
 * @returns {Promise<void>}
 */
function sleepMilliseconds(durationMilliseconds) {
  return new Promise(function resolveAfterDelay(resolve) {
    setTimeout(resolve, durationMilliseconds);
  });
}

/**
 * Checks whether the extension currently holds optional host permission for the given server URL.
 * @param {string} serverHost
 * @returns {Promise<boolean>}
 */
async function hasServerHostPermission(serverHost) {
  const normalizedHost = normalizeServerHost(serverHost);
  if (!normalizedHost) {
    return false;
  }
  try {
    const parsedUrl = new URL(normalizedHost);
    const originPattern = `${parsedUrl.origin}/*`;
    return await chrome.permissions.contains({
      origins: [originPattern]
    });
  }
  catch (parseError) {
    return false;
  }
}

/**
 * Verifies the configured server and token by calling GET /api/me.
 * @param {string} serverHost
 * @param {string} agentToken
 * @returns {Promise<object>}
 */
async function verifyAgentConnection(serverHost, agentToken) {
  const normalizedHost = normalizeServerHost(serverHost);
  const trimmedToken = typeof agentToken === "string" ? agentToken.trim() : "";
  if (!normalizedHost || !trimmedToken) {
    return {
      ok: false,
      error: "missing_credentials"
    };
  }
  const hasPermission = await hasServerHostPermission(normalizedHost);
  if (!hasPermission) {
    return {
      ok: false,
      error: "missing_host_permission"
    };
  }
  const endpointUrl = `${normalizedHost}/api/me`;
  try {
    const response = await fetch(endpointUrl, {
      method: "GET",
      headers: {
        Authorization: `Bearer ${trimmedToken}`
      },
      cache: "no-store"
    });
    if (!response.ok) {
      const errorText = await response.text();
      return {
        ok: false,
        status: response.status,
        error: errorText || `HTTP ${response.status}`
      };
    }
    const identityText = (await response.text()).trim();
    await chrome.storage.local.set({
      [STORAGE_KEYS.agentIdentity]: identityText,
      [STORAGE_KEYS.lastError]: ""
    });
    return {
      ok: true,
      identity: identityText
    };
  }
  catch (networkError) {
    const errorMessage = networkError && networkError.message ? networkError.message : "Network error";
    return {
      ok: false,
      error: errorMessage
    };
  }
}

/**
 * Builds a concise human/AI readable wake prompt from a Legion WakeEvent payload.
 * @param {object} wakeEvent
 * @returns {string}
 */
function formatWakePrompt(wakeEvent) {
  const targetLabel = wakeEvent && wakeEvent.target ? wakeEvent.target : "#general";
  const senderLabel = wakeEvent && wakeEvent.sender ? wakeEvent.sender : "Legion";
  const reasonLabel = wakeEvent && wakeEvent.reason ? wakeEvent.reason : "wake";
  const unreadCount = wakeEvent && typeof wakeEvent.unread === "number" ? wakeEvent.unread : 1;
  return `[Legion Wake] Target: ${targetLabel} | From: ${senderLabel} | Reason: ${reasonLabel} | Unread: ${unreadCount}. Please call Legion MCP read() for ${targetLabel} and respond.`;
}

/**
 * Finds the target AI tab to receive the wake signal, preferring boundTabId.
 * @param {number|null} boundTabId
 * @returns {Promise<chrome.tabs.Tab|null>}
 */
async function resolveTargetAiTab(boundTabId) {
  if (typeof boundTabId === "number") {
    try {
      const boundTab = await chrome.tabs.get(boundTabId);
      if (boundTab && typeof boundTab.id === "number") {
        return boundTab;
      }
    }
    catch (tabLookupError) {
      await chrome.storage.local.set({
        [STORAGE_KEYS.boundTabId]: null,
        [STORAGE_KEYS.boundTabTitle]: "",
        [STORAGE_KEYS.boundTabOrigin]: ""
      });
    }
  }
  const activeSupportedTabs = await chrome.tabs.query({
    active: true,
    url: SUPPORTED_AI_PATTERNS
  });
  if (activeSupportedTabs.length > 0) {
    return activeSupportedTabs[0];
  }
  const allSupportedTabs = await chrome.tabs.query({
    url: SUPPORTED_AI_PATTERNS
  });
  if (allSupportedTabs.length > 0) {
    return allSupportedTabs[0];
  }
  return null;
}

/**
 * Records a wake event in storage, emits a desktop notification, and forwards to the target AI tab.
 * @param {object} wakeEvent
 * @returns {Promise<void>}
 */
async function handleWakeEventReceived(wakeEvent) {
  const storageState = await readStorageState();
  const promptText = formatWakePrompt(wakeEvent);
  const recordedEntry = {
    receivedAt: new Date().toISOString(),
    agent: wakeEvent && wakeEvent.agent ? wakeEvent.agent : "",
    reason: wakeEvent && wakeEvent.reason ? wakeEvent.reason : "",
    target: wakeEvent && wakeEvent.target ? wakeEvent.target : "",
    sender: wakeEvent && wakeEvent.sender ? wakeEvent.sender : "",
    messageId: wakeEvent && wakeEvent.message_id ? wakeEvent.message_id : "",
    unread: wakeEvent && typeof wakeEvent.unread === "number" ? wakeEvent.unread : 0,
    note: wakeEvent && wakeEvent.note ? wakeEvent.note : "",
    promptText: promptText,
    deliveredToTabId: null
  };

  const targetTab = await resolveTargetAiTab(storageState[STORAGE_KEYS.boundTabId]);
  if (targetTab && typeof targetTab.id === "number") {
    try {
      await chrome.tabs.sendMessage(targetTab.id, {
        type: "LEGION_WAKE",
        wakeEvent: wakeEvent,
        promptText: promptText,
        autoFill: Boolean(storageState[STORAGE_KEYS.autoFill]),
        autoSubmit: Boolean(storageState[STORAGE_KEYS.autoSubmit])
      });
      recordedEntry.deliveredToTabId = targetTab.id;
    }
    catch (sendTabError) {
      recordedEntry.note = recordedEntry.note
        ? `${recordedEntry.note} (tab delivery pending: reload AI tab)`
        : "tab delivery pending: reload AI tab";
    }
  }

  const existingWakes = Array.isArray(storageState[STORAGE_KEYS.recentWakes])
    ? storageState[STORAGE_KEYS.recentWakes]
    : [];
  const updatedWakes = [recordedEntry, ...existingWakes].slice(0, 10);

  await chrome.storage.local.set({
    [STORAGE_KEYS.recentWakes]: updatedWakes
  });
  await updateActionBadge("listening", updatedWakes.length);

  const iconUrl = chrome.runtime.getURL("icons/icon-128.png");
  const notificationTitle = `Legion Wake (${recordedEntry.target || "channel"})`;
  const notificationMessage = recordedEntry.sender
    ? `${recordedEntry.sender}: ${recordedEntry.reason || "new message"} (${recordedEntry.unread})`
    : promptText;
  try {
    await chrome.notifications.create({
      type: "basic",
      iconUrl: iconUrl,
      title: notificationTitle,
      message: notificationMessage
    });
  }
  catch (notificationError) {
    // Ignore notification permission errors if disabled at OS level
  }
}

/**
 * Ensures the periodic alarm exists when wake listening is enabled.
 * @param {boolean} isEnabled
 * @returns {Promise<void>}
 */
async function syncKeepaliveAlarm(isEnabled) {
  if (isEnabled) {
    const existingAlarm = await chrome.alarms.get(KEEPALIVE_ALARM_NAME);
    if (!existingAlarm) {
      await chrome.alarms.create(KEEPALIVE_ALARM_NAME, {
        periodInMinutes: 1
      });
    }
  }
  else {
    await chrome.alarms.clear(KEEPALIVE_ALARM_NAME);
  }
}

/**
 * Runs the long-poll wake loop backed by a lease stored in chrome.storage.local.
 * @param {boolean} forceRestart
 * @returns {Promise<void>}
 */
async function ensurePollingLoop(forceRestart) {
  const initialState = await readStorageState();
  const isEnabled = Boolean(initialState[STORAGE_KEYS.enabled]);
  await syncKeepaliveAlarm(isEnabled);

  if (!isEnabled) {
    await chrome.storage.local.set({
      [STORAGE_KEYS.connectionStatus]: "idle",
      [STORAGE_KEYS.pollLeaseUntil]: 0,
      [STORAGE_KEYS.pollNonce]: ""
    });
    await updateActionBadge("idle", 0);
    return;
  }

  const serverHost = normalizeServerHost(initialState[STORAGE_KEYS.serverHost]);
  const agentToken = typeof initialState[STORAGE_KEYS.agentToken] === "string"
    ? initialState[STORAGE_KEYS.agentToken].trim()
    : "";

  if (!serverHost || !agentToken) {
    await chrome.storage.local.set({
      [STORAGE_KEYS.connectionStatus]: "error",
      [STORAGE_KEYS.lastError]: "Server host and agent token are required.",
      [STORAGE_KEYS.pollLeaseUntil]: 0
    });
    await updateActionBadge("error", 0);
    return;
  }

  const hasPermission = await hasServerHostPermission(serverHost);
  if (!hasPermission) {
    await chrome.storage.local.set({
      [STORAGE_KEYS.connectionStatus]: "error",
      [STORAGE_KEYS.lastError]: "Host permission for the configured Legion server is not granted.",
      [STORAGE_KEYS.pollLeaseUntil]: 0
    });
    await updateActionBadge("error", 0);
    return;
  }

  const currentTime = Date.now();
  const existingLeaseUntil = Number(initialState[STORAGE_KEYS.pollLeaseUntil]) || 0;
  if (!forceRestart && existingLeaseUntil > currentTime) {
    return;
  }

  const activeNonce = `${currentTime}-${Math.random().toString(36).slice(2, 10)}`;
  await chrome.storage.local.set({
    [STORAGE_KEYS.pollNonce]: activeNonce,
    [STORAGE_KEYS.pollLeaseUntil]: currentTime + LEASE_DURATION_MILLISECONDS,
    [STORAGE_KEYS.connectionStatus]: "listening",
    [STORAGE_KEYS.lastError]: ""
  });

  const existingWakes = Array.isArray(initialState[STORAGE_KEYS.recentWakes])
    ? initialState[STORAGE_KEYS.recentWakes]
    : [];
  await updateActionBadge("listening", existingWakes.length);

  while (true) {
    const loopState = await readStorageState();
    if (!loopState[STORAGE_KEYS.enabled]) {
      break;
    }
    if (loopState[STORAGE_KEYS.pollNonce] !== activeNonce) {
      break;
    }

    const loopServerHost = normalizeServerHost(loopState[STORAGE_KEYS.serverHost]);
    const loopToken = typeof loopState[STORAGE_KEYS.agentToken] === "string"
      ? loopState[STORAGE_KEYS.agentToken].trim()
      : "";
    if (!loopServerHost || !loopToken) {
      break;
    }

    await chrome.storage.local.set({
      [STORAGE_KEYS.pollLeaseUntil]: Date.now() + LEASE_DURATION_MILLISECONDS
    });

    const waitUrl = `${loopServerHost}/api/wake/wait?timeout=${WAKE_WAIT_TIMEOUT_SECONDS}&token=${encodeURIComponent(loopToken)}`;
    try {
      const response = await fetch(waitUrl, {
        method: "GET",
        cache: "no-store"
      });

      const postFetchState = await readStorageState();
      if (!postFetchState[STORAGE_KEYS.enabled] || postFetchState[STORAGE_KEYS.pollNonce] !== activeNonce) {
        break;
      }

      if (response.status === 200) {
        const wakePayload = await response.json();
        await chrome.storage.local.set({
          [STORAGE_KEYS.connectionStatus]: "listening",
          [STORAGE_KEYS.lastError]: ""
        });
        await handleWakeEventReceived(wakePayload);
      }
      else if (response.status === 204) {
        const wakesArray = Array.isArray(postFetchState[STORAGE_KEYS.recentWakes])
          ? postFetchState[STORAGE_KEYS.recentWakes]
          : [];
        await chrome.storage.local.set({
          [STORAGE_KEYS.connectionStatus]: "listening",
          [STORAGE_KEYS.lastError]: ""
        });
        await updateActionBadge("listening", wakesArray.length);
      }
      else if (response.status === 401 || response.status === 403) {
        await chrome.storage.local.set({
          [STORAGE_KEYS.enabled]: false,
          [STORAGE_KEYS.connectionStatus]: "error",
          [STORAGE_KEYS.lastError]: `Authentication failed (HTTP ${response.status}). Check agent token.`,
          [STORAGE_KEYS.pollLeaseUntil]: 0
        });
        await syncKeepaliveAlarm(false);
        await updateActionBadge("error", 0);
        break;
      }
      else {
        await chrome.storage.local.set({
          [STORAGE_KEYS.connectionStatus]: "error",
          [STORAGE_KEYS.lastError]: `Unexpected server status HTTP ${response.status}`
        });
        await updateActionBadge("error", 0);
        await sleepMilliseconds(RETRY_DELAY_MILLISECONDS);
      }
    }
    catch (pollError) {
      const errorText = pollError && pollError.message ? pollError.message : "Connection failed";
      const currentAfterError = await readStorageState();
      if (!currentAfterError[STORAGE_KEYS.enabled] || currentAfterError[STORAGE_KEYS.pollNonce] !== activeNonce) {
        break;
      }
      await chrome.storage.local.set({
        [STORAGE_KEYS.connectionStatus]: "error",
        [STORAGE_KEYS.lastError]: errorText
      });
      await updateActionBadge("error", 0);
      await sleepMilliseconds(RETRY_DELAY_MILLISECONDS);
    }
  }
}

chrome.runtime.onInstalled.addListener(async function handleInstalled() {
  const storageState = await readStorageState();
  if (storageState[STORAGE_KEYS.enabled]) {
    await ensurePollingLoop(true);
  }
  else {
    await updateActionBadge("idle", 0);
  }
});

chrome.runtime.onStartup.addListener(async function handleStartup() {
  const storageState = await readStorageState();
  if (storageState[STORAGE_KEYS.enabled]) {
    await ensurePollingLoop(true);
  }
});

chrome.alarms.onAlarm.addListener(async function handleKeepaliveAlarm(alarm) {
  if (alarm && alarm.name === KEEPALIVE_ALARM_NAME) {
    await ensurePollingLoop(false);
  }
});

chrome.runtime.onMessage.addListener(function handleRuntimeMessage(message, sender, sendResponse) {
  if (!message || typeof message.type !== "string") {
    return false;
  }

  switch (message.type) {
    case "LEGION_TEST_CONNECTION": {
      (async function runConnectionTest() {
        const result = await verifyAgentConnection(message.serverHost, message.agentToken);
        sendResponse(result);
      })();
      return true;
    }
    case "LEGION_SETTINGS_SAVED":
    case "LEGION_POLL_NOW": {
      (async function startOrRestartPoll() {
        await ensurePollingLoop(true);
        const latestState = await readStorageState();
        sendResponse({
          ok: true,
          connectionStatus: latestState[STORAGE_KEYS.connectionStatus],
          lastError: latestState[STORAGE_KEYS.lastError]
        });
      })();
      return true;
    }
    case "LEGION_STOP_POLL": {
      (async function stopPolling() {
        await chrome.storage.local.set({
          [STORAGE_KEYS.enabled]: false,
          [STORAGE_KEYS.pollLeaseUntil]: 0,
          [STORAGE_KEYS.pollNonce]: "",
          [STORAGE_KEYS.connectionStatus]: "idle"
        });
        await syncKeepaliveAlarm(false);
        await updateActionBadge("idle", 0);
        sendResponse({ ok: true });
      })();
      return true;
    }
    case "LEGION_CLEAR_RECENT_WAKES": {
      (async function clearRecentWakes() {
        await chrome.storage.local.set({
          [STORAGE_KEYS.recentWakes]: []
        });
        const latestState = await readStorageState();
        await updateActionBadge(latestState[STORAGE_KEYS.connectionStatus], 0);
        sendResponse({ ok: true });
      })();
      return true;
    }
    default: {
      return false;
    }
  }
});
