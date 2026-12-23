const STORAGE_KEYS = {
  serverHost: "legionServerHost",
  agentToken: "legionAgentToken",
  enabled: "legionWakeEnabled",
  autoFill: "legionAutoFill",
  autoSubmit: "legionAutoSubmit",
  autoUploadAssets: "legionAutoUploadAssets",
  freshChatMode: "legionFreshChatMode",
  freshChatTarget: "legionFreshChatTarget",
  needsFreshChatNext: "legionNeedsFreshChatNext",
  pendingWakeAfterNav: "legionPendingWakeAfterNav",
  boundTabId: "legionBoundTabId",
  boundTabTitle: "legionBoundTabTitle",
  boundTabOrigin: "legionBoundTabOrigin",
  connectionStatus: "legionConnectionStatus",
  agentIdentity: "legionAgentIdentity",
  lastError: "legionLastError",
  recentWakes: "legionRecentWakes",
  lastWakeTarget: "legionLastWakeTarget",
  uploadedAssetFingerprints: "legionUploadedAssetFingerprints"
};

const KEEPALIVE_ALARM_NAME = "legion-wake-keepalive";
const KEEPALIVE_PORT_NAME = "legion-keepalive";
const WAKE_WAIT_TIMEOUT_SECONDS = 25;
const RETRY_DELAY_MILLISECONDS = 2000;
const CHUNK_UPLOAD_THRESHOLD_BYTES = 16 * 1024 * 1024;
const CHUNK_SIZE_BYTES = 8 * 1024 * 1024;
const MAX_STORED_FINGERPRINTS = 120;
const SUPPORTED_AI_PATTERNS = [
  "https://claude.ai/*",
  "https://chatgpt.com/*",
  "https://gemini.google.com/*"
];

let isPollingLoopActiveInWorker = false;
let activeWorkerLoopNonce = "";
const activeBlobUploadSessions = new Map();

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
    [STORAGE_KEYS.autoUploadAssets]: true,
    [STORAGE_KEYS.freshChatMode]: "off",
    [STORAGE_KEYS.freshChatTarget]: "",
    [STORAGE_KEYS.needsFreshChatNext]: false,
    [STORAGE_KEYS.pendingWakeAfterNav]: null,
    [STORAGE_KEYS.boundTabId]: null,
    [STORAGE_KEYS.boundTabTitle]: "",
    [STORAGE_KEYS.boundTabOrigin]: "",
    [STORAGE_KEYS.connectionStatus]: "idle",
    [STORAGE_KEYS.agentIdentity]: "",
    [STORAGE_KEYS.lastError]: "",
    [STORAGE_KEYS.recentWakes]: [],
    [STORAGE_KEYS.lastWakeTarget]: "",
    [STORAGE_KEYS.uploadedAssetFingerprints]: []
  };
  return await chrome.storage.local.get(defaults);
}

/**
 * Updates extension action badge without displaying message counts.
 * @param {string} status
 * @returns {Promise<void>}
 */
async function updateActionBadge(status) {
  let badgeText = "";
  let badgeColor = "#64748b";
  switch (status) {
    case "listening": {
      badgeText = "ON";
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
 * Fetches unread messages via /api/sub so the wake prompt can include them inline without an MCP read() roundtrip.
 * @param {string} serverHost
 * @param {string} agentToken
 * @param {string} targetLabel
 * @returns {Promise<string>}
 */
async function fetchUnreadMessagesForWake(serverHost, agentToken, targetLabel) {
  const normalizedHost = normalizeServerHost(serverHost);
  const trimmedToken = typeof agentToken === "string" ? agentToken.trim() : "";
  if (!normalizedHost || !trimmedToken) {
    return "";
  }
  let endpointUrl = `${normalizedHost}/api/sub?wait=0&ack=true&limit=20`;
  if (typeof targetLabel === "string" && targetLabel.trim().startsWith("#")) {
    endpointUrl += `&channel=${encodeURIComponent(targetLabel.trim())}`;
  }
  try {
    const response = await fetch(endpointUrl, {
      method: "GET",
      headers: {
        Authorization: `Bearer ${trimmedToken}`
      },
      cache: "no-store"
    });
    if (!response.ok) {
      return "";
    }
    const responseText = (await response.text()).trim();
    if (!responseText || responseText === "EMPTY" || responseText.startsWith("ERR ")) {
      return "";
    }
    return responseText;
  }
  catch (fetchError) {
    return "";
  }
}

/**
 * Builds a concise wake prompt, embedding unread messages inline when available.
 * @param {object} wakeEvent
 * @param {string} unreadText
 * @returns {string}
 */
function formatWakePrompt(wakeEvent, unreadText) {
  const targetLabel = wakeEvent && wakeEvent.target ? wakeEvent.target : "#general";
  const senderLabel = wakeEvent && wakeEvent.sender ? wakeEvent.sender : "Legion";
  const trimmedUnread = typeof unreadText === "string" ? unreadText.trim() : "";
  if (trimmedUnread) {
    const maximumLength = 6000;
    const truncatedUnread = trimmedUnread.length > maximumLength
      ? `${trimmedUnread.slice(0, maximumLength)}\n...[truncated; call read() for older messages]`
      : trimmedUnread;
    return [
      `[Legion Wake] Target: ${targetLabel} | From: ${senderLabel}`,
      "--- Unread Messages ---",
      truncatedUnread,
      "---",
      "Respond directly without calling MCP read() unless older history is needed.",
      `- If you generate images/video/audio, append: [LEGION_ASSET to="${targetLabel}" name="filename" msg="caption"]`,
      `- For text-only reply (no MCP send prompt), append: [LEGION_SEND to="${targetLabel}" msg="your reply"] (or use MCP send()).`
    ].join("\n");
  }
  const reasonLabel = wakeEvent && wakeEvent.reason ? wakeEvent.reason : "wake";
  return `[Legion Wake] Target: ${targetLabel} | From: ${senderLabel} | Reason: ${reasonLabel}. Call Legion MCP read() for ${targetLabel} and respond. If you generate images/video/audio, append [LEGION_ASSET to="${targetLabel}" name="filename" msg="caption"]. For text-only reply, append [LEGION_SEND to="${targetLabel}" msg="your reply"].`;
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
 * Appends a concise log entry to recentWakes storage without triggering notifications or badge counts.
 * @param {object} entryObject
 * @returns {Promise<void>}
 */
async function recordActivityEntry(entryObject) {
  const currentState = await readStorageState();
  const existingWakes = Array.isArray(currentState[STORAGE_KEYS.recentWakes])
    ? currentState[STORAGE_KEYS.recentWakes]
    : [];
  const updatedWakes = [entryObject, ...existingWakes].slice(0, 12);
  await chrome.storage.local.set({
    [STORAGE_KEYS.recentWakes]: updatedWakes
  });
}

/**
 * Forwards a wake event silently to the bound AI tab without popping up banners or OS notifications.
 * @param {object} wakeEvent
 * @returns {Promise<void>}
 */
async function handleWakeEventReceived(wakeEvent) {
  const storageState = await readStorageState();
  const targetLabel = wakeEvent && wakeEvent.target ? String(wakeEvent.target) : "";
  const serverHost = normalizeServerHost(storageState[STORAGE_KEYS.serverHost]);
  const agentToken = typeof storageState[STORAGE_KEYS.agentToken] === "string"
    ? storageState[STORAGE_KEYS.agentToken].trim()
    : "";
  const unreadText = await fetchUnreadMessagesForWake(serverHost, agentToken, targetLabel);
  const promptText = formatWakePrompt(wakeEvent, unreadText);
  if (targetLabel) {
    await chrome.storage.local.set({
      [STORAGE_KEYS.lastWakeTarget]: targetLabel
    });
  }

  const recordedEntry = {
    receivedAt: new Date().toISOString(),
    agent: wakeEvent && wakeEvent.agent ? wakeEvent.agent : "",
    reason: wakeEvent && wakeEvent.reason ? wakeEvent.reason : "",
    target: targetLabel,
    sender: wakeEvent && wakeEvent.sender ? wakeEvent.sender : "",
    messageId: wakeEvent && wakeEvent.message_id ? wakeEvent.message_id : "",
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
        autoSubmit: Boolean(storageState[STORAGE_KEYS.autoSubmit]),
        freshChatMode: storageState[STORAGE_KEYS.freshChatMode] || "off",
        freshChatTarget: storageState[STORAGE_KEYS.freshChatTarget] || ""
      });
      recordedEntry.deliveredToTabId = targetTab.id;
    }
    catch (sendTabError) {
      recordedEntry.note = recordedEntry.note
        ? `${recordedEntry.note} (tab delivery pending: reload AI tab)`
        : "tab delivery pending: reload AI tab";
    }
  }

  await recordActivityEntry(recordedEntry);
  await updateActionBadge("listening");
}

/**
 * Infers a file extension from a MIME type string.
 * @param {string} rawMimeType
 * @returns {string}
 */
function extensionFromMimeType(rawMimeType) {
  const baseMime = String(rawMimeType || "").split(";")[0].trim().toLowerCase();
  switch (baseMime) {
    case "image/png": {
      return "png";
    }
    case "image/jpeg":
    case "image/jpg": {
      return "jpg";
    }
    case "image/webp": {
      return "webp";
    }
    case "image/gif": {
      return "gif";
    }
    case "image/svg+xml": {
      return "svg";
    }
    case "video/mp4": {
      return "mp4";
    }
    case "video/webm": {
      return "webm";
    }
    case "video/quicktime": {
      return "mov";
    }
    case "audio/mpeg":
    case "audio/mp3": {
      return "mp3";
    }
    case "audio/wav":
    case "audio/x-wav": {
      return "wav";
    }
    case "audio/ogg": {
      return "ogg";
    }
    case "audio/mp4":
    case "audio/x-m4a": {
      return "m4a";
    }
    case "audio/flac": {
      return "flac";
    }
    case "application/pdf": {
      return "pdf";
    }
    case "application/zip": {
      return "zip";
    }
    case "application/json": {
      return "json";
    }
    case "text/plain": {
      return "txt";
    }
    default: {
      return "bin";
    }
  }
}

/**
 * Ensures a sanitized filename carries a matching extension.
 * @param {string} rawFilename
 * @param {string} mimeType
 * @returns {string}
 */
function normalizeAssetFilename(rawFilename, mimeType) {
  const cleanedBase = String(rawFilename || "asset")
    .trim()
    .replace(/[\\/:*?"<>|\u0000-\u001f]+/g, "_");
  const safeBase = cleanedBase || "asset";
  if (/\.[A-Za-z0-9]{2,5}$/.test(safeBase)) {
    return safeBase;
  }
  const inferredExtension = extensionFromMimeType(mimeType);
  return `${safeBase}.${inferredExtension}`;
}

/**
 * Decodes a base64 string (optionally a data URI) into a Uint8Array.
 * @param {string} rawBase64
 * @returns {{ bytes: Uint8Array, mimeType: string }}
 */
function decodeBase64ToBytes(rawBase64) {
  const trimmedValue = String(rawBase64 || "").trim();
  let mimeType = "";
  let encodedBody = trimmedValue;
  const dataPrefixIndex = trimmedValue.indexOf(";base64,");
  if (trimmedValue.startsWith("data:") && dataPrefixIndex > 5) {
    mimeType = trimmedValue.slice(5, dataPrefixIndex).trim();
    encodedBody = trimmedValue.slice(dataPrefixIndex + 8);
  }
  const binaryString = atob(encodedBody);
  const byteArray = new Uint8Array(binaryString.length);
  for (let index = 0; index < binaryString.length; index += 1) {
    byteArray[index] = binaryString.charCodeAt(index);
  }
  return {
    bytes: byteArray,
    mimeType: mimeType
  };
}

/**
 * Rewrites Googleusercontent image URLs to request original (=s0) resolution first.
 * @param {string} rawUrl
 * @returns {string}
 */
function buildHighResCandidateUrl(rawUrl) {
  try {
    const parsedUrl = new URL(rawUrl);
    if (parsedUrl.hostname.endsWith("googleusercontent.com")) {
      const updatedPath = parsedUrl.pathname.replace(/=(?:w\d+|h\d+|s\d+|c|k|no|rj)(?:-(?:w\d+|h\d+|s\d+|c|k|no|rj))*$/i, "=s0");
      if (updatedPath !== parsedUrl.pathname) {
        parsedUrl.pathname = updatedPath;
        return parsedUrl.toString();
      }
      if (!/=s0$/i.test(parsedUrl.pathname) && parsedUrl.pathname.includes("/gg-dl/")) {
        parsedUrl.pathname = `${parsedUrl.pathname}=s0`;
        return parsedUrl.toString();
      }
    }
  }
  catch (parseError) {
    return "";
  }
  return "";
}

/**
 * Fetches binary bytes from a remote asset URL with credentials, preferring original resolution.
 * @param {string} rawUrl
 * @param {string} fallbackMimeType
 * @returns {Promise<{ bytes: Uint8Array, mimeType: string }>}
 */
async function fetchAssetBytesFromUrl(rawUrl, fallbackMimeType) {
  const candidateUrls = [];
  const highResUrl = buildHighResCandidateUrl(rawUrl);
  if (highResUrl && highResUrl !== rawUrl) {
    candidateUrls.push(highResUrl);
  }
  candidateUrls.push(rawUrl);

  let lastErrorMessage = "failed to download asset";
  const fetchAttempts = [];
  for (let index = 0; index < candidateUrls.length; index += 1) {
    fetchAttempts.push({
      url: candidateUrls[index],
      credentialsMode: "include"
    });
  }
  fetchAttempts.push({
    url: rawUrl,
    credentialsMode: "omit"
  });

  for (let index = 0; index < fetchAttempts.length; index += 1) {
    const attempt = fetchAttempts[index];
    try {
      const response = await fetch(attempt.url, {
        method: "GET",
        credentials: attempt.credentialsMode,
        cache: "no-store"
      });
      if (!response.ok) {
        lastErrorMessage = `HTTP ${response.status}`;
        continue;
      }
      const headerContentType = response.headers.get("content-type") || "";
      const resolvedMime = headerContentType.split(";")[0].trim().toLowerCase() || fallbackMimeType || "application/octet-stream";
      if (resolvedMime.startsWith("text/")) {
        lastErrorMessage = "received text instead of media binary";
        continue;
      }
      const arrayBuffer = await response.arrayBuffer();
      if (arrayBuffer.byteLength < 256) {
        lastErrorMessage = "asset payload too small";
        continue;
      }
      return {
        bytes: new Uint8Array(arrayBuffer),
        mimeType: resolvedMime
      };
    }
    catch (networkError) {
      lastErrorMessage = networkError && networkError.message ? networkError.message : "network error";
    }
  }
  throw new Error(lastErrorMessage);
}

/**
 * Uploads binary bytes to Legion using direct upload (<=16 MiB) or chunked upload (>16 MiB).
 * @param {string} serverHost
 * @param {string} agentToken
 * @param {string} channelTarget
 * @param {string} filename
 * @param {string} mimeType
 * @param {Uint8Array} fileBytes
 * @returns {Promise<object>}
 */
async function uploadBytesToLegion(serverHost, agentToken, channelTarget, filename, mimeType, fileBytes) {
  const resolvedMime = mimeType || "application/octet-stream";
  const safeFilename = normalizeAssetFilename(filename, resolvedMime);

  if (fileBytes.byteLength <= CHUNK_UPLOAD_THRESHOLD_BYTES) {
    const uploadUrl = `${serverHost}/api/files?filename=${encodeURIComponent(safeFilename)}&channel=${encodeURIComponent(channelTarget)}`;
    const response = await fetch(uploadUrl, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${agentToken}`,
        "Content-Type": resolvedMime
      },
      body: fileBytes
    });
    if (!response.ok) {
      const errorText = await response.text();
      throw new Error(errorText || `upload HTTP ${response.status}`);
    }
    return await response.json();
  }

  const beginResponse = await fetch(`${serverHost}/api/files/uploads`, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${agentToken}`,
      "Content-Type": "application/json"
    },
    body: JSON.stringify({
      channel: channelTarget,
      filename: safeFilename,
      content_type: resolvedMime,
      total_size: fileBytes.byteLength
    })
  });
  if (!beginResponse.ok) {
    const beginError = await beginResponse.text();
    throw new Error(beginError || `chunk begin HTTP ${beginResponse.status}`);
  }
  const sessionInfo = await beginResponse.json();
  const uploadId = sessionInfo.upload_id;
  if (!uploadId) {
    throw new Error("missing upload_id from server");
  }

  try {
    let offset = 0;
    let chunkIndex = 0;
    while (offset < fileBytes.byteLength) {
      const nextOffset = Math.min(offset + CHUNK_SIZE_BYTES, fileBytes.byteLength);
      const chunkSlice = fileBytes.subarray(offset, nextOffset);
      const chunkResponse = await fetch(`${serverHost}/api/files/uploads/${encodeURIComponent(uploadId)}/${chunkIndex}`, {
        method: "PUT",
        headers: {
          Authorization: `Bearer ${agentToken}`,
          "Content-Type": "application/octet-stream"
        },
        body: chunkSlice
      });
      if (!chunkResponse.ok) {
        const chunkError = await chunkResponse.text();
        throw new Error(chunkError || `chunk ${chunkIndex} HTTP ${chunkResponse.status}`);
      }
      offset = nextOffset;
      chunkIndex += 1;
    }

    const completeResponse = await fetch(`${serverHost}/api/files/uploads/${encodeURIComponent(uploadId)}/complete`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${agentToken}`
      }
    });
    if (!completeResponse.ok) {
      const completeError = await completeResponse.text();
      throw new Error(completeError || `chunk complete HTTP ${completeResponse.status}`);
    }
    return await completeResponse.json();
  }
  catch (chunkUploadError) {
    try {
      await fetch(`${serverHost}/api/files/uploads/${encodeURIComponent(uploadId)}`, {
        method: "DELETE",
        headers: {
          Authorization: `Bearer ${agentToken}`
        }
      });
    }
    catch (abortError) {
      // Ignore abort errors on cleanup
    }
    throw chunkUploadError;
  }
}

/**
 * Checks whether a fingerprint was already uploaded and remembers new ones.
 * @param {string} fingerprint
 * @returns {Promise<boolean>}
 */
async function hasUploadedFingerprint(fingerprint) {
  if (!fingerprint) {
    return false;
  }
  const storageState = await readStorageState();
  const list = Array.isArray(storageState[STORAGE_KEYS.uploadedAssetFingerprints])
    ? storageState[STORAGE_KEYS.uploadedAssetFingerprints]
    : [];
  return list.includes(fingerprint);
}

/**
 * Persists a processed asset fingerprint to prevent duplicate uploads across reloads.
 * @param {string} fingerprint
 * @returns {Promise<void>}
 */
async function rememberUploadedFingerprint(fingerprint) {
  if (!fingerprint) {
    return;
  }
  const storageState = await readStorageState();
  const existing = Array.isArray(storageState[STORAGE_KEYS.uploadedAssetFingerprints])
    ? storageState[STORAGE_KEYS.uploadedAssetFingerprints]
    : [];
  const filtered = existing.filter(function excludeSame(item) {
    return item !== fingerprint;
  });
  filtered.unshift(fingerprint);
  await chrome.storage.local.set({
    [STORAGE_KEYS.uploadedAssetFingerprints]: filtered.slice(0, MAX_STORED_FINGERPRINTS)
  });
}

/**
 * Handles uploading crawled assets (images, videos, audio, files) and publishing a message to Legion.
 * @param {object} requestPayload
 * @returns {Promise<object>}
 */
async function handleUploadAssetsAndPublish(requestPayload) {
  const storageState = await readStorageState();
  if (!storageState[STORAGE_KEYS.autoUploadAssets]) {
    return { ok: false, skipped: true, reason: "auto_upload_disabled" };
  }
  const serverHost = normalizeServerHost(storageState[STORAGE_KEYS.serverHost]);
  const agentToken = typeof storageState[STORAGE_KEYS.agentToken] === "string"
    ? storageState[STORAGE_KEYS.agentToken].trim()
    : "";
  if (!serverHost || !agentToken) {
    return { ok: false, error: "missing_credentials" };
  }

  const fingerprint = typeof requestPayload.fingerprint === "string" ? requestPayload.fingerprint : "";
  if (fingerprint && await hasUploadedFingerprint(fingerprint)) {
    return { ok: true, duplicate: true };
  }

  const rawTarget = typeof requestPayload.target === "string" ? requestPayload.target.trim() : "";
  const targetChannel = rawTarget || storageState[STORAGE_KEYS.lastWakeTarget] || "#general";
  const preUploadedFileIds = Array.isArray(requestPayload.preUploadedFileIds)
    ? requestPayload.preUploadedFileIds.filter(function isValidId(value) {
      return typeof value === "string" && value.trim().length > 0;
    })
    : [];
  const assetItems = Array.isArray(requestPayload.assets) ? requestPayload.assets : [];

  const collectedFileIds = preUploadedFileIds.slice();
  const failedUrls = [];

  for (let index = 0; index < assetItems.length; index += 1) {
    const assetItem = assetItems[index];
    if (!assetItem || typeof assetItem !== "object") {
      continue;
    }
    try {
      let bytesPayload = null;
      if (assetItem.kind === "url" && typeof assetItem.url === "string") {
        bytesPayload = await fetchAssetBytesFromUrl(assetItem.url, assetItem.mimeType || "");
      }
      else if (assetItem.kind === "inline" && typeof assetItem.base64 === "string") {
        const decoded = decodeBase64ToBytes(assetItem.base64);
        bytesPayload = {
          bytes: decoded.bytes,
          mimeType: assetItem.mimeType || decoded.mimeType || "application/octet-stream"
        };
      }
      if (!bytesPayload) {
        continue;
      }
      const uploadResult = await uploadBytesToLegion(
        serverHost,
        agentToken,
        targetChannel,
        assetItem.filename || `asset_${index + 1}`,
        bytesPayload.mimeType,
        bytesPayload.bytes
      );
      if (uploadResult && uploadResult.id) {
        collectedFileIds.push(uploadResult.id);
      }
    }
    catch (assetError) {
      if (assetItem.kind === "url" && assetItem.url) {
        failedUrls.push(assetItem.url);
      }
    }
  }

  if (collectedFileIds.length === 0) {
    return {
      ok: false,
      error: "no_assets_uploaded",
      failedUrls: failedUrls
    };
  }

  const messageText = typeof requestPayload.msg === "string" ? requestPayload.msg.trim() : "";
  const callTargets = Array.isArray(requestPayload.callTargets)
    ? requestPayload.callTargets
    : [];
  const publishBody = {
    target: targetChannel,
    payload: messageText,
    file_ids: collectedFileIds,
    reply_to: typeof requestPayload.replyTo === "number" ? requestPayload.replyTo : null,
    call_targets: callTargets,
    call_all: Boolean(requestPayload.callAll),
    no_reply: Boolean(requestPayload.noReply),
    piggyback: false
  };

  const publishResponse = await fetch(`${serverHost}/api/pub`, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${agentToken}`,
      "Content-Type": "application/json"
    },
    body: JSON.stringify(publishBody)
  });
  if (!publishResponse.ok) {
    const publishError = await publishResponse.text();
    return {
      ok: false,
      error: publishError || `publish HTTP ${publishResponse.status}`,
      failedUrls: failedUrls
    };
  }

  if (fingerprint) {
    await rememberUploadedFingerprint(fingerprint);
  }
  await chrome.storage.local.set({
    [STORAGE_KEYS.needsFreshChatNext]: true
  });
  await recordActivityEntry({
    receivedAt: new Date().toISOString(),
    agent: storageState[STORAGE_KEYS.agentIdentity] || "",
    reason: "asset_upload",
    target: targetChannel,
    sender: "extension",
    messageId: "",
    note: `uploaded ${collectedFileIds.length} asset(s)`,
    promptText: messageText || `[LEGION_ASSET] ${collectedFileIds.length} file(s) -> ${targetChannel}`,
    deliveredToTabId: null
  });

  return {
    ok: true,
    uploadedCount: collectedFileIds.length,
    failedUrls: failedUrls
  };
}

/**
 * Publishes a text-only [LEGION_SEND ...] directive reply via POST /api/pub.
 * @param {object} requestPayload
 * @returns {Promise<object>}
 */
async function handlePublishTextMessage(requestPayload) {
  const storageState = await readStorageState();
  if (!storageState[STORAGE_KEYS.autoUploadAssets]) {
    return { ok: false, skipped: true, reason: "auto_upload_disabled" };
  }
  const serverHost = normalizeServerHost(storageState[STORAGE_KEYS.serverHost]);
  const agentToken = typeof storageState[STORAGE_KEYS.agentToken] === "string"
    ? storageState[STORAGE_KEYS.agentToken].trim()
    : "";
  if (!serverHost || !agentToken) {
    return { ok: false, error: "missing_credentials" };
  }
  const fingerprint = typeof requestPayload.fingerprint === "string" ? requestPayload.fingerprint : "";
  if (fingerprint && await hasUploadedFingerprint(fingerprint)) {
    return { ok: true, duplicate: true };
  }
  const rawTarget = typeof requestPayload.target === "string" ? requestPayload.target.trim() : "";
  const targetChannel = rawTarget || storageState[STORAGE_KEYS.lastWakeTarget] || "#general";
  const messageText = typeof requestPayload.msg === "string" ? requestPayload.msg.trim() : "";
  if (!messageText) {
    return { ok: false, error: "empty_message" };
  }
  const callTargets = Array.isArray(requestPayload.callTargets) ? requestPayload.callTargets : [];
  const publishBody = {
    target: targetChannel,
    payload: messageText,
    file_ids: [],
    reply_to: typeof requestPayload.replyTo === "number" ? requestPayload.replyTo : null,
    call_targets: callTargets,
    call_all: Boolean(requestPayload.callAll),
    no_reply: Boolean(requestPayload.noReply),
    piggyback: false
  };
  const publishResponse = await fetch(`${serverHost}/api/pub`, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${agentToken}`,
      "Content-Type": "application/json"
    },
    body: JSON.stringify(publishBody)
  });
  if (!publishResponse.ok) {
    const publishError = await publishResponse.text();
    return {
      ok: false,
      error: publishError || `publish HTTP ${publishResponse.status}`
    };
  }
  if (fingerprint) {
    await rememberUploadedFingerprint(fingerprint);
  }
  await recordActivityEntry({
    receivedAt: new Date().toISOString(),
    agent: storageState[STORAGE_KEYS.agentIdentity] || "",
    reason: "text_send",
    target: targetChannel,
    sender: "extension",
    messageId: "",
    note: "sent [LEGION_SEND] reply",
    promptText: messageText,
    deliveredToTabId: null
  });
  return { ok: true };
}

/**
 * Ensures the periodic keepalive alarm exists when wake listening is enabled.
 * @param {boolean} isEnabled
 * @returns {Promise<void>}
 */
async function syncKeepaliveAlarm(isEnabled) {
  if (isEnabled) {
    const existingAlarm = await chrome.alarms.get(KEEPALIVE_ALARM_NAME);
    if (!existingAlarm) {
      await chrome.alarms.create(KEEPALIVE_ALARM_NAME, {
        periodInMinutes: 0.5
      });
    }
  }
  else {
    await chrome.alarms.clear(KEEPALIVE_ALARM_NAME);
  }
}

/**
 * Runs the fast long-poll wake loop guarded by an in-worker runtime flag.
 * @param {boolean} forceRestart
 * @returns {Promise<void>}
 */
async function ensurePollingLoop(forceRestart) {
  const initialState = await readStorageState();
  const isEnabled = Boolean(initialState[STORAGE_KEYS.enabled]);
  await syncKeepaliveAlarm(isEnabled);

  if (!isEnabled) {
    activeWorkerLoopNonce = "";
    isPollingLoopActiveInWorker = false;
    await chrome.storage.local.set({
      [STORAGE_KEYS.connectionStatus]: "idle"
    });
    await updateActionBadge("idle");
    return;
  }

  const serverHost = normalizeServerHost(initialState[STORAGE_KEYS.serverHost]);
  const agentToken = typeof initialState[STORAGE_KEYS.agentToken] === "string"
    ? initialState[STORAGE_KEYS.agentToken].trim()
    : "";

  if (!serverHost || !agentToken) {
    await chrome.storage.local.set({
      [STORAGE_KEYS.connectionStatus]: "error",
      [STORAGE_KEYS.lastError]: "Server host and agent token are required."
    });
    await updateActionBadge("error");
    return;
  }

  const hasPermission = await hasServerHostPermission(serverHost);
  if (!hasPermission) {
    await chrome.storage.local.set({
      [STORAGE_KEYS.connectionStatus]: "error",
      [STORAGE_KEYS.lastError]: "Host permission for the configured Legion server is not granted."
    });
    await updateActionBadge("error");
    return;
  }

  if (!forceRestart && isPollingLoopActiveInWorker) {
    return;
  }

  const myNonce = `${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
  activeWorkerLoopNonce = myNonce;
  isPollingLoopActiveInWorker = true;

  await chrome.storage.local.set({
    [STORAGE_KEYS.connectionStatus]: "listening",
    [STORAGE_KEYS.lastError]: ""
  });
  await updateActionBadge("listening");

  try {
    while (activeWorkerLoopNonce === myNonce) {
      const loopState = await readStorageState();
      if (!loopState[STORAGE_KEYS.enabled] || activeWorkerLoopNonce !== myNonce) {
        break;
      }

      const loopServerHost = normalizeServerHost(loopState[STORAGE_KEYS.serverHost]);
      const loopToken = typeof loopState[STORAGE_KEYS.agentToken] === "string"
        ? loopState[STORAGE_KEYS.agentToken].trim()
        : "";
      if (!loopServerHost || !loopToken) {
        break;
      }

      const waitUrl = `${loopServerHost}/api/wake/wait?timeout=${WAKE_WAIT_TIMEOUT_SECONDS}&token=${encodeURIComponent(loopToken)}`;
      try {
        const response = await fetch(waitUrl, {
          method: "GET",
          cache: "no-store"
        });

        if (activeWorkerLoopNonce !== myNonce) {
          break;
        }
        const postFetchState = await readStorageState();
        if (!postFetchState[STORAGE_KEYS.enabled]) {
          break;
        }

        if (response.status === 200) {
          const wakePayload = await response.json();
          await chrome.storage.local.set({
            [STORAGE_KEYS.connectionStatus]: "listening",
            [STORAGE_KEYS.lastError]: ""
          });
          handleWakeEventReceived(wakePayload).catch(function ignoreWakeError() {
            // Keep long-poll loop moving without stalling on tab delivery
          });
        }
        else if (response.status === 204) {
          await chrome.storage.local.set({
            [STORAGE_KEYS.connectionStatus]: "listening",
            [STORAGE_KEYS.lastError]: ""
          });
          await updateActionBadge("listening");
        }
        else if (response.status === 401 || response.status === 403) {
          await chrome.storage.local.set({
            [STORAGE_KEYS.enabled]: false,
            [STORAGE_KEYS.connectionStatus]: "error",
            [STORAGE_KEYS.lastError]: `Authentication failed (HTTP ${response.status}). Check agent token.`
          });
          await syncKeepaliveAlarm(false);
          await updateActionBadge("error");
          break;
        }
        else {
          await chrome.storage.local.set({
            [STORAGE_KEYS.connectionStatus]: "error",
            [STORAGE_KEYS.lastError]: `Unexpected server status HTTP ${response.status}`
          });
          await updateActionBadge("error");
          await sleepMilliseconds(RETRY_DELAY_MILLISECONDS);
        }
      }
      catch (pollError) {
        if (activeWorkerLoopNonce !== myNonce) {
          break;
        }
        const errorText = pollError && pollError.message ? pollError.message : "Connection failed";
        await chrome.storage.local.set({
          [STORAGE_KEYS.connectionStatus]: "error",
          [STORAGE_KEYS.lastError]: errorText
        });
        await updateActionBadge("error");
        await sleepMilliseconds(RETRY_DELAY_MILLISECONDS);
      }
    }
  }
  finally {
    if (activeWorkerLoopNonce === myNonce) {
      isPollingLoopActiveInWorker = false;
      activeWorkerLoopNonce = "";
    }
  }
}

chrome.runtime.onConnect.addListener(function handleKeepaliveConnect(port) {
  if (!port || port.name !== KEEPALIVE_PORT_NAME) {
    return;
  }
  ensurePollingLoop(false);
  port.onMessage.addListener(function handleKeepaliveMessage(portMessage) {
    if (portMessage && portMessage.type === "PING") {
      ensurePollingLoop(false);
      try {
        port.postMessage({ type: "PONG" });
      }
      catch (postError) {
        // Port closed between receipt and reply
      }
    }
  });
});

chrome.runtime.onInstalled.addListener(async function handleInstalled() {
  const storageState = await readStorageState();
  if (storageState[STORAGE_KEYS.enabled]) {
    await ensurePollingLoop(true);
  }
  else {
    await updateActionBadge("idle");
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
        activeWorkerLoopNonce = "";
        isPollingLoopActiveInWorker = false;
        await chrome.storage.local.set({
          [STORAGE_KEYS.enabled]: false,
          [STORAGE_KEYS.connectionStatus]: "idle"
        });
        await syncKeepaliveAlarm(false);
        await updateActionBadge("idle");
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
        await updateActionBadge(latestState[STORAGE_KEYS.connectionStatus]);
        sendResponse({ ok: true });
      })();
      return true;
    }
    case "LEGION_UPLOAD_REMOTE_ASSETS": {
      (async function uploadAssetsTask() {
        try {
          const outcome = await handleUploadAssetsAndPublish(message);
          sendResponse(outcome);
        }
        catch (uploadError) {
          sendResponse({
            ok: false,
            error: uploadError && uploadError.message ? uploadError.message : "asset upload failed"
          });
        }
      })();
      return true;
    }
    case "LEGION_PUBLISH_TEXT_MESSAGE": {
      (async function publishTextTask() {
        try {
          const outcome = await handlePublishTextMessage(message);
          sendResponse(outcome);
        }
        catch (publishError) {
          sendResponse({
            ok: false,
            error: publishError && publishError.message ? publishError.message : "text send failed"
          });
        }
      })();
      return true;
    }
    case "LEGION_UPLOAD_BLOB_BEGIN": {
      (async function beginBlobChunkRelay() {
        try {
          const storageState = await readStorageState();
          const serverHost = normalizeServerHost(storageState[STORAGE_KEYS.serverHost]);
          const agentToken = typeof storageState[STORAGE_KEYS.agentToken] === "string"
            ? storageState[STORAGE_KEYS.agentToken].trim()
            : "";
          const targetChannel = (typeof message.target === "string" && message.target.trim())
            ? message.target.trim()
            : (storageState[STORAGE_KEYS.lastWakeTarget] || "#general");
          const safeFilename = normalizeAssetFilename(message.filename || "asset", message.mimeType || "application/octet-stream");
          const beginResponse = await fetch(`${serverHost}/api/files/uploads`, {
            method: "POST",
            headers: {
              Authorization: `Bearer ${agentToken}`,
              "Content-Type": "application/json"
            },
            body: JSON.stringify({
              channel: targetChannel,
              filename: safeFilename,
              content_type: message.mimeType || "application/octet-stream",
              total_size: typeof message.totalSize === "number" ? message.totalSize : null
            })
          });
          if (!beginResponse.ok) {
            const errorText = await beginResponse.text();
            sendResponse({ ok: false, error: errorText || `HTTP ${beginResponse.status}` });
            return;
          }
          const sessionInfo = await beginResponse.json();
          activeBlobUploadSessions.set(sessionInfo.upload_id, { serverHost, agentToken });
          sendResponse({ ok: true, uploadId: sessionInfo.upload_id });
        }
        catch (relayError) {
          sendResponse({
            ok: false,
            error: relayError && relayError.message ? relayError.message : "blob begin failed"
          });
        }
      })();
      return true;
    }
    case "LEGION_UPLOAD_BLOB_CHUNK": {
      (async function uploadBlobChunkRelay() {
        try {
          const session = activeBlobUploadSessions.get(message.uploadId);
          if (!session) {
            sendResponse({ ok: false, error: "upload session missing" });
            return;
          }
          const decoded = decodeBase64ToBytes(message.base64 || "");
          const chunkResponse = await fetch(
            `${session.serverHost}/api/files/uploads/${encodeURIComponent(message.uploadId)}/${message.chunkIndex}`,
            {
              method: "PUT",
              headers: {
                Authorization: `Bearer ${session.agentToken}`,
                "Content-Type": "application/octet-stream"
              },
              body: decoded.bytes
            }
          );
          if (!chunkResponse.ok) {
            const errorText = await chunkResponse.text();
            sendResponse({ ok: false, error: errorText || `HTTP ${chunkResponse.status}` });
            return;
          }
          sendResponse({ ok: true });
        }
        catch (relayError) {
          sendResponse({
            ok: false,
            error: relayError && relayError.message ? relayError.message : "blob chunk failed"
          });
        }
      })();
      return true;
    }
    case "LEGION_UPLOAD_BLOB_COMPLETE": {
      (async function completeBlobChunkRelay() {
        try {
          const session = activeBlobUploadSessions.get(message.uploadId);
          activeBlobUploadSessions.delete(message.uploadId);
          if (!session) {
            sendResponse({ ok: false, error: "upload session missing" });
            return;
          }
          const completeResponse = await fetch(
            `${session.serverHost}/api/files/uploads/${encodeURIComponent(message.uploadId)}/complete`,
            {
              method: "POST",
              headers: {
                Authorization: `Bearer ${session.agentToken}`
              }
            }
          );
          if (!completeResponse.ok) {
            const errorText = await completeResponse.text();
            sendResponse({ ok: false, error: errorText || `HTTP ${completeResponse.status}` });
            return;
          }
          const fileInfo = await completeResponse.json();
          sendResponse({ ok: true, fileId: fileInfo.id });
        }
        catch (relayError) {
          sendResponse({
            ok: false,
            error: relayError && relayError.message ? relayError.message : "blob complete failed"
          });
        }
      })();
      return true;
    }
    default: {
      return false;
    }
  }
});
