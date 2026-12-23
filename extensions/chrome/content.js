const COMPOSER_SELECTORS = [
  "rich-textarea div.ql-editor[contenteditable='true']",
  "div.ProseMirror[contenteditable='true']",
  "#prompt-textarea",
  "div[contenteditable='true'][role='textbox']",
  "fieldset textarea",
  "textarea"
];

const SEND_BUTTON_SELECTORS = [
  "button[data-testid='send-button']",
  "button[aria-label*='Send message' i]",
  "button[aria-label*='Send prompt' i]",
  "button[aria-label*='Send' i]",
  "button[aria-label*='전송']",
  "button[aria-label*='보내기']",
  "button.send-button"
];

const STOP_BUTTON_SELECTORS = [
  "button[data-testid='stop-button']",
  "button[aria-label*='Stop' i]",
  "button[aria-label*='중지']",
  "button[aria-label*='정지']",
  "button.stop-button"
];

const ASSISTANT_TURN_SELECTORS = [
  "model-response",
  "response-container",
  ".model-response-text",
  "article[data-testid^='conversation-turn-'] [data-message-author-role='assistant']",
  "[data-message-author-role='assistant']",
  "[data-is-streaming]",
  ".font-claude-response",
  ".font-claude-message"
];

const TURN_ROOT_SELECTORS = [
  "model-response",
  "response-container",
  "article[data-testid^='conversation-turn-']",
  "[data-testid^='conversation-turn-']",
  "[data-test-render-count]"
];

const KEEPALIVE_PORT_NAME = "legion-keepalive";
const KEEPALIVE_PING_INTERVAL_MILLISECONDS = 24000;
const KEEPALIVE_RECONNECT_DELAY_MILLISECONDS = 2000;
const READY_TO_SUBMIT_TIMEOUT_MILLISECONDS = 120000;
const SEND_BUTTON_TIMEOUT_MILLISECONDS = 6000;
const IMAGE_LOAD_TIMEOUT_MILLISECONDS = 4000;
const ASSET_SCAN_DEBOUNCE_MILLISECONDS = 800;
const ASSET_GENERATION_RETRY_MILLISECONDS = 1000;
const INITIAL_HYDRATION_GUARD_MILLISECONDS = 5000;
const ROUTE_SWITCH_HYDRATION_GUARD_MILLISECONDS = 4000;
const FRESH_CHAT_WAIT_TIMEOUT_MILLISECONDS = 4500;
const PENDING_WAKE_TTL_MILLISECONDS = 30000;
const INLINE_BLOB_LIMIT_BYTES = 10 * 1024 * 1024;
const BLOB_RELAY_CHUNK_BYTES = 4 * 1024 * 1024;
const MIN_MEDIA_DIMENSION_PIXELS = 128;

const FRESH_CHAT_STORAGE_KEYS = {
  needsFreshChatNext: "legionNeedsFreshChatNext",
  pendingWakeAfterNav: "legionPendingWakeAfterNav"
};

const LEGION_ASSET_DIRECTIVE_PATTERN = /\[LEGION_ASSET\s+([^\]]+)\]/g;
const LEGION_SEND_DIRECTIVE_PATTERN = /\[LEGION_SEND\s+([^\]]+)\]/g;
const DIRECTIVE_ATTRIBUTE_PATTERN = /([a-zA-Z_][a-zA-Z0-9_-]*)\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s\]]+))/g;

let keepalivePort = null;
let keepalivePingTimerIdentifier = null;
let keepaliveReconnectTimerIdentifier = null;

const pendingWakeQueue = [];
let isProcessingWakeQueue = false;

const seenDirectiveFingerprints = new Set();
const inFlightFingerprints = new Set();
let assetScanDebounceTimerIdentifier = null;
let isAssetScanRunning = false;
let hydrationGuardUntilTimestamp = Date.now() + INITIAL_HYDRATION_GUARD_MILLISECONDS;
let lastObservedPathname = window.location.pathname;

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
 * Computes a deterministic short hash string for deduplication fingerprints.
 * @param {string} rawInput
 * @returns {string}
 */
function computeStableHash(rawInput) {
  const inputText = String(rawInput || "");
  let hashValue = 2166136261;
  for (let index = 0; index < inputText.length; index += 1) {
    hashValue ^= inputText.charCodeAt(index);
    hashValue = Math.imul(hashValue, 16777619);
  }
  return (hashValue >>> 0).toString(16);
}

/**
 * Clears active keepalive ping interval if running.
 */
function clearKeepalivePingTimer() {
  if (keepalivePingTimerIdentifier !== null) {
    clearInterval(keepalivePingTimerIdentifier);
    keepalivePingTimerIdentifier = null;
  }
}

/**
 * Schedules a reconnect attempt for the background keepalive port.
 */
function scheduleKeepaliveReconnect() {
  if (keepaliveReconnectTimerIdentifier !== null) {
    return;
  }
  keepaliveReconnectTimerIdentifier = setTimeout(function reconnectPort() {
    keepaliveReconnectTimerIdentifier = null;
    connectKeepalivePort();
  }, KEEPALIVE_RECONNECT_DELAY_MILLISECONDS);
}

/**
 * Connects a persistent keepalive port to keep the MV3 service worker awake.
 */
function connectKeepalivePort() {
  if (keepalivePort) {
    return;
  }
  try {
    const port = chrome.runtime.connect({ name: KEEPALIVE_PORT_NAME });
    keepalivePort = port;
    port.onDisconnect.addListener(function handlePortDisconnect() {
      keepalivePort = null;
      clearKeepalivePingTimer();
      scheduleKeepaliveReconnect();
    });
    port.onMessage.addListener(function handlePortMessage() {
      // Pong acknowledgement keeps channel healthy
    });
    port.postMessage({ type: "PING" });
    clearKeepalivePingTimer();
    keepalivePingTimerIdentifier = setInterval(function sendKeepalivePing() {
      if (!keepalivePort) {
        clearKeepalivePingTimer();
        scheduleKeepaliveReconnect();
        return;
      }
      try {
        keepalivePort.postMessage({ type: "PING" });
      }
      catch (postError) {
        keepalivePort = null;
        clearKeepalivePingTimer();
        scheduleKeepaliveReconnect();
      }
    }, KEEPALIVE_PING_INTERVAL_MILLISECONDS);
  }
  catch (connectError) {
    keepalivePort = null;
    clearKeepalivePingTimer();
    scheduleKeepaliveReconnect();
  }
}

/**
 * Returns true if the given element is visible on screen.
 * @param {Element|null} targetElement
 * @returns {boolean}
 */
function isElementVisible(targetElement) {
  if (!(targetElement instanceof HTMLElement)) {
    return false;
  }
  const boundingRectangle = targetElement.getBoundingClientRect();
  return boundingRectangle.width > 0 && boundingRectangle.height > 0;
}

/**
 * Finds the first visible AI chat composer element on the current page.
 * @returns {HTMLElement|null}
 */
function findComposerElement() {
  for (let selectorIndex = 0; selectorIndex < COMPOSER_SELECTORS.length; selectorIndex += 1) {
    const selector = COMPOSER_SELECTORS[selectorIndex];
    const candidates = document.querySelectorAll(selector);
    for (let candidateIndex = 0; candidateIndex < candidates.length; candidateIndex += 1) {
      const candidate = candidates[candidateIndex];
      if (candidate instanceof HTMLElement && isElementVisible(candidate)) {
        return candidate;
      }
    }
  }
  return null;
}

/**
 * Detects whether the web AI is currently generating a response.
 * @returns {boolean}
 */
function isAiCurrentlyGenerating() {
  for (let selectorIndex = 0; selectorIndex < STOP_BUTTON_SELECTORS.length; selectorIndex += 1) {
    const selector = STOP_BUTTON_SELECTORS[selectorIndex];
    const candidates = document.querySelectorAll(selector);
    for (let candidateIndex = 0; candidateIndex < candidates.length; candidateIndex += 1) {
      const candidate = candidates[candidateIndex];
      if (isElementVisible(candidate)) {
        return true;
      }
    }
  }
  const streamingNodes = document.querySelectorAll("[data-is-streaming='true']");
  for (let streamIndex = 0; streamIndex < streamingNodes.length; streamIndex += 1) {
    if (isElementVisible(streamingNodes[streamIndex])) {
      return true;
    }
  }
  return false;
}

/**
 * Finds a visible enabled submit button in the AI chat UI.
 * @returns {HTMLButtonElement|null}
 */
function findSendButton() {
  for (let selectorIndex = 0; selectorIndex < SEND_BUTTON_SELECTORS.length; selectorIndex += 1) {
    const selector = SEND_BUTTON_SELECTORS[selectorIndex];
    const candidates = document.querySelectorAll(selector);
    for (let candidateIndex = 0; candidateIndex < candidates.length; candidateIndex += 1) {
      const candidate = candidates[candidateIndex];
      if (!(candidate instanceof HTMLButtonElement)) {
        continue;
      }
      const isDisabled = candidate.disabled || candidate.getAttribute("aria-disabled") === "true";
      if (!isDisabled && isElementVisible(candidate)) {
        return candidate;
      }
    }
  }
  return null;
}

/**
 * Inserts prompt text into either a textarea or a contenteditable composer.
 * @param {HTMLElement} composerElement
 * @param {string} promptText
 * @returns {boolean}
 */
function fillComposerWithPrompt(composerElement, promptText) {
  if (!composerElement) {
    return false;
  }
  composerElement.focus();

  if (composerElement instanceof HTMLTextAreaElement) {
    const existingValue = composerElement.value.trim();
    const combinedValue = existingValue ? `${composerElement.value}\n${promptText}` : promptText;
    const nativeSetter = Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value");
    if (nativeSetter && typeof nativeSetter.set === "function") {
      nativeSetter.set.call(composerElement, combinedValue);
    }
    else {
      composerElement.value = combinedValue;
    }
    composerElement.dispatchEvent(new Event("input", { bubbles: true }));
    composerElement.dispatchEvent(new Event("change", { bubbles: true }));
    return true;
  }

  const selection = window.getSelection();
  if (selection) {
    const selectionRange = document.createRange();
    selectionRange.selectNodeContents(composerElement);
    selectionRange.collapse(false);
    selection.removeAllRanges();
    selection.addRange(selectionRange);
  }

  const existingText = (composerElement.textContent || "").trim();
  const insertedText = existingText ? `\n${promptText}` : promptText;
  let execWorked = false;
  try {
    execWorked = document.execCommand("insertText", false, insertedText);
  }
  catch (execError) {
    execWorked = false;
  }

  if (!execWorked) {
    const paragraphElement = document.createElement("p");
    paragraphElement.textContent = promptText;
    composerElement.appendChild(paragraphElement);
    composerElement.dispatchEvent(new InputEvent("input", {
      bubbles: true,
      inputType: "insertText",
      data: promptText
    }));
  }
  return true;
}

/**
 * Waits until the AI finishes generating and a visible composer is available.
 * @param {number} timeoutMilliseconds
 * @returns {Promise<HTMLElement|null>}
 */
function waitForReadyToSubmit(timeoutMilliseconds) {
  return new Promise(function resolveWhenReady(resolve) {
    const startTime = Date.now();
    let settled = false;
    let observer = null;
    let intervalIdentifier = null;

    function finish(composerElement) {
      if (settled) {
        return;
      }
      settled = true;
      if (observer) {
        observer.disconnect();
      }
      if (intervalIdentifier !== null) {
        clearInterval(intervalIdentifier);
      }
      resolve(composerElement);
    }

    function checkCondition() {
      const composerElement = findComposerElement();
      if (composerElement && !isAiCurrentlyGenerating()) {
        finish(composerElement);
        return;
      }
      if (Date.now() - startTime >= timeoutMilliseconds) {
        finish(composerElement);
      }
    }

    checkCondition();
    if (settled) {
      return;
    }

    if (document.body) {
      observer = new MutationObserver(checkCondition);
      observer.observe(document.body, {
        childList: true,
        subtree: true,
        attributes: true,
        attributeFilter: ["disabled", "aria-disabled", "aria-label", "data-is-streaming"]
      });
    }
    intervalIdentifier = setInterval(checkCondition, 150);
  });
}

/**
 * Waits for an enabled send button and clicks it, falling back to Enter keydown.
 * @param {HTMLElement} composerElement
 * @param {number} timeoutMilliseconds
 * @returns {Promise<boolean>}
 */
async function waitForSendButtonAndSubmit(composerElement, timeoutMilliseconds) {
  const startTime = Date.now();
  while (Date.now() - startTime < timeoutMilliseconds) {
    const sendButton = findSendButton();
    if (sendButton) {
      sendButton.click();
      return true;
    }
    await sleepMilliseconds(120);
  }
  if (composerElement) {
    composerElement.focus();
    composerElement.dispatchEvent(new KeyboardEvent("keydown", {
      key: "Enter",
      code: "Enter",
      keyCode: 13,
      which: 13,
      bubbles: true,
      cancelable: true
    }));
    return true;
  }
  return false;
}

/**
 * Locates a notebook/folder item in the AI sidebar by visible name or URL.
 * @param {string} targetNameOrUrl
 * @returns {Promise<HTMLElement|null>}
 */
async function findNotebookSidebarItem(targetNameOrUrl) {
  const normalizedTarget = String(targetNameOrUrl || "").trim().toLowerCase();
  if (!normalizedTarget) {
    return null;
  }

  function searchVisibleCandidates() {
    const sidebarContainers = document.querySelectorAll("nav, aside, bard-sidenav, side-navigation-content, [class*='sidenav' i]");
    const searchRoots = sidebarContainers.length > 0 ? Array.from(sidebarContainers) : [document];
    const clickableSelector = "a, button, [role='button'], [role='listitem'], [role='link'], [role='treeitem']";
    let partialMatch = null;
    for (let rootIndex = 0; rootIndex < searchRoots.length; rootIndex += 1) {
      const candidates = searchRoots[rootIndex].querySelectorAll(clickableSelector);
      for (let candidateIndex = 0; candidateIndex < candidates.length; candidateIndex += 1) {
        const candidate = candidates[candidateIndex];
        if (!(candidate instanceof HTMLElement) || !isElementVisible(candidate)) {
          continue;
        }
        if (candidate instanceof HTMLAnchorElement && candidate.href) {
          if (candidate.href.toLowerCase() === normalizedTarget || (normalizedTarget.startsWith("http") && candidate.href.toLowerCase().includes(normalizedTarget))) {
            return candidate;
          }
        }
        const labelText = (candidate.textContent || "").replace(/\s+/g, " ").trim().toLowerCase();
        if (!labelText || labelText.length > 120) {
          continue;
        }
        if (labelText === normalizedTarget) {
          return candidate;
        }
        if (!partialMatch && labelText.includes(normalizedTarget)) {
          partialMatch = candidate;
        }
      }
    }
    return partialMatch;
  }

  let matchedItem = searchVisibleCandidates();
  if (matchedItem) {
    return matchedItem;
  }

  const sidebarToggleSelectors = [
    "button[aria-label*='메뉴']",
    "button[aria-label*='Main menu' i]",
    "button[aria-label*='sidebar' i]",
    "button[data-test-id='side-nav-menu-button']"
  ];
  for (let index = 0; index < sidebarToggleSelectors.length; index += 1) {
    const toggleButton = document.querySelector(sidebarToggleSelectors[index]);
    if (toggleButton instanceof HTMLElement && isElementVisible(toggleButton)) {
      toggleButton.click();
      await sleepMilliseconds(350);
      matchedItem = searchVisibleCandidates();
      if (matchedItem) {
        return matchedItem;
      }
      break;
    }
  }
  return null;
}

/**
 * Locates the standard "New Chat" button when no notebook target is specified.
 * @returns {HTMLElement|null}
 */
function findStandardNewChatButton() {
  const newChatSelectors = [
    "a[href='/app']",
    "a[aria-label*='새 채팅']",
    "button[aria-label*='새 채팅']",
    "a[aria-label*='New chat' i]",
    "button[aria-label*='New chat' i]",
    "button[data-testid='create-new-chat-button']"
  ];
  for (let index = 0; index < newChatSelectors.length; index += 1) {
    const candidate = document.querySelector(newChatSelectors[index]);
    if (candidate instanceof HTMLElement && isElementVisible(candidate)) {
      return candidate;
    }
  }
  return null;
}

/**
 * Waits briefly until the current view transitions to an empty chat composer.
 * @param {number} timeoutMilliseconds
 * @returns {Promise<boolean>}
 */
async function waitForCleanComposer(timeoutMilliseconds) {
  const startTime = Date.now();
  while (Date.now() - startTime < timeoutMilliseconds) {
    if (findAssistantTurnElements().length === 0 && findComposerElement()) {
      return true;
    }
    await sleepMilliseconds(150);
  }
  return false;
}

/**
 * Navigates to a fresh chat (preferring the configured notebook/folder) when requested by mode.
 * @param {object} wakeTask
 * @returns {Promise<{ navigatedAway: boolean }>}
 */
async function prepareFreshChatIfNeeded(wakeTask) {
  const storedState = await chrome.storage.local.get({
    [FRESH_CHAT_STORAGE_KEYS.needsFreshChatNext]: false
  });
  const freshChatMode = typeof wakeTask.freshChatMode === "string" ? wakeTask.freshChatMode : "off";
  const needsFreshAfterAsset = Boolean(storedState[FRESH_CHAT_STORAGE_KEYS.needsFreshChatNext]);
  const shouldStartFresh = (freshChatMode === "always") || (freshChatMode === "after_asset" && needsFreshAfterAsset);
  if (!shouldStartFresh) {
    return { navigatedAway: false };
  }

  await chrome.storage.local.set({
    [FRESH_CHAT_STORAGE_KEYS.needsFreshChatNext]: false
  });

  if (findAssistantTurnElements().length === 0) {
    return { navigatedAway: false };
  }

  const freshChatTarget = typeof wakeTask.freshChatTarget === "string" ? wakeTask.freshChatTarget.trim() : "";
  if (freshChatTarget) {
    const notebookElement = await findNotebookSidebarItem(freshChatTarget);
    if (notebookElement) {
      notebookElement.click();
      await waitForCleanComposer(FRESH_CHAT_WAIT_TIMEOUT_MILLISECONDS);
      hydrationGuardUntilTimestamp = 0;
      return { navigatedAway: false };
    }
    if (freshChatTarget.startsWith("https://") || freshChatTarget.startsWith("http://")) {
      await chrome.storage.local.set({
        [FRESH_CHAT_STORAGE_KEYS.pendingWakeAfterNav]: {
          promptText: wakeTask.promptText,
          autoFill: Boolean(wakeTask.autoFill),
          autoSubmit: Boolean(wakeTask.autoSubmit),
          expiresAt: Date.now() + PENDING_WAKE_TTL_MILLISECONDS
        }
      });
      window.location.href = freshChatTarget;
      return { navigatedAway: true };
    }
  }

  const newChatButton = findStandardNewChatButton();
  if (newChatButton) {
    newChatButton.click();
    await waitForCleanComposer(FRESH_CHAT_WAIT_TIMEOUT_MILLISECONDS);
    hydrationGuardUntilTimestamp = 0;
  }
  return { navigatedAway: false };
}

/**
 * Processes queued wake prompts sequentially so concurrent wakes never collide.
 * @returns {Promise<void>}
 */
async function processPendingWakeQueue() {
  if (isProcessingWakeQueue) {
    return;
  }
  isProcessingWakeQueue = true;
  try {
    while (pendingWakeQueue.length > 0) {
      const wakeTask = pendingWakeQueue.shift();
      if (!wakeTask || !wakeTask.promptText || !wakeTask.autoFill) {
        continue;
      }
      const readyComposer = await waitForReadyToSubmit(READY_TO_SUBMIT_TIMEOUT_MILLISECONDS);
      if (!readyComposer) {
        continue;
      }
      const freshOutcome = await prepareFreshChatIfNeeded(wakeTask);
      if (freshOutcome.navigatedAway) {
        break;
      }
      const composerElement = await waitForReadyToSubmit(READY_TO_SUBMIT_TIMEOUT_MILLISECONDS);
      if (!composerElement) {
        continue;
      }
      const filledComposer = fillComposerWithPrompt(composerElement, wakeTask.promptText);
      if (filledComposer && wakeTask.autoSubmit) {
        await sleepMilliseconds(80);
        await waitForSendButtonAndSubmit(composerElement, SEND_BUTTON_TIMEOUT_MILLISECONDS);
        await sleepMilliseconds(350);
      }
    }
  }
  finally {
    isProcessingWakeQueue = false;
  }
}

/**
 * Parses attributes from a [LEGION_ASSET ...] directive body.
 * @param {string} rawAttributesText
 * @returns {object}
 */
function parseDirectiveAttributes(rawAttributesText) {
  const attributes = {};
  DIRECTIVE_ATTRIBUTE_PATTERN.lastIndex = 0;
  let match = DIRECTIVE_ATTRIBUTE_PATTERN.exec(rawAttributesText);
  while (match !== null) {
    const attributeKey = match[1].toLowerCase();
    const attributeValue = match[2] !== undefined
      ? match[2]
      : (match[3] !== undefined ? match[3] : (match[4] || ""));
    attributes[attributeKey] = attributeValue;
    match = DIRECTIVE_ATTRIBUTE_PATTERN.exec(rawAttributesText);
  }
  return attributes;
}

/**
 * Parses all [LEGION_SEND ...] directives inside a text block.
 * @param {string} rawText
 * @returns {Array<object>}
 */
function parseLegionSendDirectives(rawText) {
  const directives = [];
  LEGION_SEND_DIRECTIVE_PATTERN.lastIndex = 0;
  let match = LEGION_SEND_DIRECTIVE_PATTERN.exec(rawText);
  while (match !== null) {
    const attributes = parseDirectiveAttributes(match[1]);
    const rawCallTargets = attributes.call || "";
    const callTargets = rawCallTargets
      .split(",")
      .map(function trimTarget(entry) {
        return entry.trim();
      })
      .filter(function keepNonEmpty(entry) {
        return entry.length > 0;
      });
    const parsedReplyTo = attributes.reply_to ? Number.parseInt(attributes.reply_to, 10) : NaN;
    directives.push({
      rawDirective: match[0],
      target: attributes.to || attributes.target || "",
      messageText: attributes.msg || attributes.message || "",
      callTargets: callTargets,
      callAll: String(attributes.call_all || "").toLowerCase() === "true",
      noReply: String(attributes.no_reply || "").toLowerCase() === "true",
      replyTo: Number.isFinite(parsedReplyTo) ? parsedReplyTo : null
    });
    match = LEGION_SEND_DIRECTIVE_PATTERN.exec(rawText);
  }
  return directives;
}

/**
 * Parses all [LEGION_ASSET ...] directives inside a text block.
 * @param {string} rawText
 * @returns {Array<object>}
 */
function parseLegionAssetDirectives(rawText) {
  const directives = [];
  LEGION_ASSET_DIRECTIVE_PATTERN.lastIndex = 0;
  let match = LEGION_ASSET_DIRECTIVE_PATTERN.exec(rawText);
  while (match !== null) {
    const attributes = parseDirectiveAttributes(match[1]);
    const rawCallTargets = attributes.call || "";
    const callTargets = rawCallTargets
      .split(",")
      .map(function trimTarget(entry) {
        return entry.trim();
      })
      .filter(function keepNonEmpty(entry) {
        return entry.length > 0;
      });
    const parsedReplyTo = attributes.reply_to ? Number.parseInt(attributes.reply_to, 10) : NaN;
    directives.push({
      rawDirective: match[0],
      target: attributes.to || attributes.target || "",
      name: attributes.name || "",
      messageText: attributes.msg || attributes.message || "",
      callTargets: callTargets,
      callAll: String(attributes.call_all || "").toLowerCase() === "true",
      noReply: String(attributes.no_reply || "").toLowerCase() === "true",
      replyTo: Number.isFinite(parsedReplyTo) ? parsedReplyTo : null
    });
    match = LEGION_ASSET_DIRECTIVE_PATTERN.exec(rawText);
  }
  return directives;
}

/**
 * Resolves the enclosing turn root element so sibling media containers are included.
 * @param {Element} candidateNode
 * @returns {Element}
 */
function resolveTurnRootElement(candidateNode) {
  for (let selectorIndex = 0; selectorIndex < TURN_ROOT_SELECTORS.length; selectorIndex += 1) {
    const ancestor = candidateNode.closest(TURN_ROOT_SELECTORS[selectorIndex]);
    if (ancestor) {
      return ancestor;
    }
  }
  return candidateNode;
}

/**
 * Collects unique assistant turn root elements currently present in the DOM.
 * @returns {Array<Element>}
 */
function findAssistantTurnElements() {
  const collectedRoots = [];
  const seenSet = new Set();
  for (let selectorIndex = 0; selectorIndex < ASSISTANT_TURN_SELECTORS.length; selectorIndex += 1) {
    const matchedNodes = document.querySelectorAll(ASSISTANT_TURN_SELECTORS[selectorIndex]);
    for (let nodeIndex = 0; nodeIndex < matchedNodes.length; nodeIndex += 1) {
      const matchedNode = matchedNodes[nodeIndex];
      if (matchedNode.closest("rich-textarea, form, [contenteditable='true']")) {
        continue;
      }
      const rootElement = resolveTurnRootElement(matchedNode);
      if (!seenSet.has(rootElement)) {
        seenSet.add(rootElement);
        collectedRoots.push(rootElement);
      }
    }
  }
  return collectedRoots;
}

/**
 * Queries matching elements across the light DOM and any open shadow roots.
 * @param {Element|Document|ShadowRoot} rootElement
 * @param {string} selector
 * @returns {Array<Element>}
 */
function querySelectorAllDeep(rootElement, selector) {
  const results = [];
  const seenElements = new Set();

  function walkNode(currentRoot) {
    const matchedNodes = currentRoot.querySelectorAll(selector);
    for (let matchIndex = 0; matchIndex < matchedNodes.length; matchIndex += 1) {
      const matchedNode = matchedNodes[matchIndex];
      if (!seenElements.has(matchedNode)) {
        seenElements.add(matchedNode);
        results.push(matchedNode);
      }
    }
    const descendantElements = currentRoot.querySelectorAll("*");
    for (let elementIndex = 0; elementIndex < descendantElements.length; elementIndex += 1) {
      const descendantElement = descendantElements[elementIndex];
      if (descendantElement.shadowRoot) {
        walkNode(descendantElement.shadowRoot);
      }
    }
  }

  walkNode(rootElement);
  return results;
}

/**
 * Returns true if an image element looks like an icon or user avatar rather than generated media.
 * @param {HTMLImageElement} imageElement
 * @returns {boolean}
 */
function isIgnoredImageElement(imageElement) {
  const sourceUrl = imageElement.currentSrc || imageElement.src || "";
  if (!sourceUrl) {
    return true;
  }
  if (imageElement.closest("header, nav")) {
    return true;
  }
  if (sourceUrl.startsWith("data:image/svg+xml") || /\.svg(?:[?#]|$)/i.test(sourceUrl)) {
    return true;
  }
  if (!imageElement.complete || imageElement.naturalWidth < MIN_MEDIA_DIMENSION_PIXELS || imageElement.naturalHeight < MIN_MEDIA_DIMENSION_PIXELS) {
    return true;
  }
  const classNameText = String(imageElement.className || "").toLowerCase();
  const altText = String(imageElement.alt || "").toLowerCase();
  const looksLikeIconOrAvatar = classNameText.includes("avatar") || classNameText.includes("icon") || altText.includes("avatar");
  if (looksLikeIconOrAvatar && (imageElement.naturalWidth < 256 || imageElement.naturalHeight < 256)) {
    return true;
  }
  return false;
}

/**
 * Waits briefly for an image element to finish loading.
 * @param {HTMLImageElement} imageElement
 * @param {number} timeoutMilliseconds
 * @returns {Promise<void>}
 */
function waitForImageLoaded(imageElement, timeoutMilliseconds) {
  if (imageElement.complete) {
    return Promise.resolve();
  }
  return new Promise(function resolveImageLoad(resolve) {
    let settled = false;
    let timerIdentifier = null;

    function finish() {
      if (settled) {
        return;
      }
      settled = true;
      imageElement.removeEventListener("load", finish);
      imageElement.removeEventListener("error", finish);
      if (timerIdentifier !== null) {
        clearTimeout(timerIdentifier);
      }
      resolve();
    }

    imageElement.addEventListener("load", finish);
    imageElement.addEventListener("error", finish);
    timerIdentifier = setTimeout(finish, timeoutMilliseconds);
  });
}

/**
 * Builds an asset filename using directive base name and sequence index.
 * @param {string} baseName
 * @param {number} assetIndex
 * @param {number} totalCount
 * @param {string} fallbackPrefix
 * @returns {string}
 */
function buildAssetFilename(baseName, assetIndex, totalCount, fallbackPrefix) {
  const trimmedBase = String(baseName || "").trim();
  if (!trimmedBase) {
    return `${fallbackPrefix}_${assetIndex + 1}`;
  }
  if (totalCount <= 1) {
    return trimmedBase;
  }
  const extensionMatch = trimmedBase.match(/^(.*?)(\.[A-Za-z0-9]{2,5})$/);
  if (extensionMatch) {
    return `${extensionMatch[1]}_${assetIndex + 1}${extensionMatch[2]}`;
  }
  return `${trimmedBase}_${assetIndex + 1}`;
}

/**
 * Converts a Blob or ArrayBuffer slice into a base64 string.
 * @param {Blob} blobSlice
 * @returns {Promise<string>}
 */
async function blobToBase64(blobSlice) {
  const arrayBuffer = await blobSlice.arrayBuffer();
  const byteArray = new Uint8Array(arrayBuffer);
  const chunkSize = 0x8000;
  let binaryString = "";
  for (let offset = 0; offset < byteArray.length; offset += chunkSize) {
    const slice = byteArray.subarray(offset, offset + chunkSize);
    binaryString += String.fromCharCode.apply(null, slice);
  }
  return btoa(binaryString);
}

/**
 * Streams a large blob URL to the background service worker in chunks.
 * @param {string} targetChannel
 * @param {string} filename
 * @param {Blob} blobObject
 * @returns {Promise<string|null>}
 */
async function relayLargeBlobToBackground(targetChannel, filename, blobObject) {
  const mimeType = blobObject.type || "application/octet-stream";
  const beginResponse = await chrome.runtime.sendMessage({
    type: "LEGION_UPLOAD_BLOB_BEGIN",
    target: targetChannel,
    filename: filename,
    mimeType: mimeType,
    totalSize: blobObject.size
  });
  if (!beginResponse || !beginResponse.ok || !beginResponse.uploadId) {
    return null;
  }
  const uploadId = beginResponse.uploadId;
  let offset = 0;
  let chunkIndex = 0;
  while (offset < blobObject.size) {
    const nextOffset = Math.min(offset + BLOB_RELAY_CHUNK_BYTES, blobObject.size);
    const sliceBlob = blobObject.slice(offset, nextOffset);
    const base64Data = await blobToBase64(sliceBlob);
    const chunkResponse = await chrome.runtime.sendMessage({
      type: "LEGION_UPLOAD_BLOB_CHUNK",
      uploadId: uploadId,
      chunkIndex: chunkIndex,
      base64: base64Data
    });
    if (!chunkResponse || !chunkResponse.ok) {
      return null;
    }
    offset = nextOffset;
    chunkIndex += 1;
  }
  const completeResponse = await chrome.runtime.sendMessage({
    type: "LEGION_UPLOAD_BLOB_COMPLETE",
    uploadId: uploadId
  });
  if (!completeResponse || !completeResponse.ok || !completeResponse.fileId) {
    return null;
  }
  return completeResponse.fileId;
}

/**
 * Checks whether a canvas buffer contains non-blank pixels with more than one color bucket.
 * @param {HTMLCanvasElement} canvasElement
 * @returns {boolean}
 */
function canvasBufferHasVisiblePixels(canvasElement) {
  try {
    const sampleSize = 16;
    const sampleCanvas = document.createElement("canvas");
    sampleCanvas.width = sampleSize;
    sampleCanvas.height = sampleSize;
    const sampleContext = sampleCanvas.getContext("2d");
    if (!sampleContext) {
      return false;
    }
    sampleContext.drawImage(canvasElement, 0, 0, sampleSize, sampleSize);
    const imageData = sampleContext.getImageData(0, 0, sampleSize, sampleSize);
    const pixelData = imageData.data;
    let opaquePixelCount = 0;
    const distinctColorBuckets = new Set();
    for (let pixelOffset = 0; pixelOffset < pixelData.length; pixelOffset += 4) {
      const redValue = pixelData[pixelOffset];
      const greenValue = pixelData[pixelOffset + 1];
      const blueValue = pixelData[pixelOffset + 2];
      const alphaValue = pixelData[pixelOffset + 3];
      if (alphaValue > 10) {
        opaquePixelCount += 1;
        const colorBucket = ((redValue >> 4) << 8) | ((greenValue >> 4) << 4) | (blueValue >> 4);
        distinctColorBuckets.add(colorBucket);
      }
    }
    return opaquePixelCount > 0 && distinctColorBuckets.size > 1;
  }
  catch (inspectError) {
    return false;
  }
}

/**
 * Checks whether an on-screen canvas element is visible and contains meaningful non-solid image data.
 * @param {HTMLCanvasElement} canvasElement
 * @returns {boolean}
 */
function canvasHasVisibleContent(canvasElement) {
  if (!isElementVisible(canvasElement)) {
    return false;
  }
  const computedStyle = window.getComputedStyle(canvasElement);
  const opacityValue = Number.parseFloat(computedStyle.opacity || "1");
  if (!Number.isFinite(opacityValue) || opacityValue <= 0.05) {
    return false;
  }
  return canvasBufferHasVisiblePixels(canvasElement);
}

/**
 * Attempts to draw an <img> element onto a canvas to recover its pixels as a PNG data URI.
 * @param {HTMLImageElement} imageElement
 * @returns {string}
 */
function snapshotImageElementToDataUrl(imageElement) {
  try {
    if (!imageElement.complete || imageElement.naturalWidth <= 0 || imageElement.naturalHeight <= 0) {
      return "";
    }
    const width = imageElement.naturalWidth;
    const height = imageElement.naturalHeight;
    if (width < MIN_MEDIA_DIMENSION_PIXELS || height < MIN_MEDIA_DIMENSION_PIXELS) {
      return "";
    }
    const offscreenCanvas = document.createElement("canvas");
    offscreenCanvas.width = width;
    offscreenCanvas.height = height;
    const canvasRenderingContext = offscreenCanvas.getContext("2d");
    if (!canvasRenderingContext) {
      return "";
    }
    canvasRenderingContext.drawImage(imageElement, 0, 0, width, height);
    if (!canvasBufferHasVisiblePixels(offscreenCanvas)) {
      return "";
    }
    return offscreenCanvas.toDataURL("image/png");
  }
  catch (taintedCanvasError) {
    return "";
  }
}

/**
 * Collects all generated media elements (images, videos, audio, downloads, and fallback canvases) inside a turn root.
 * @param {Element} turnRootElement
 * @returns {Promise<Array<object>>}
 */
async function collectMediaFromTurn(turnRootElement) {
  const discoveredMedia = [];
  const seenSourceKeys = new Set();
  let hasImageOrVideo = false;

  function addDiscoveredItem(item) {
    if (!item || !item.sourceKey || seenSourceKeys.has(item.sourceKey)) {
      return;
    }
    seenSourceKeys.add(item.sourceKey);
    discoveredMedia.push(item);
  }

  const imageElements = querySelectorAllDeep(turnRootElement, "img");
  for (let imageIndex = 0; imageIndex < imageElements.length; imageIndex += 1) {
    const imageElement = imageElements[imageIndex];
    if (!(imageElement instanceof HTMLImageElement)) {
      continue;
    }
    if (!imageElement.complete) {
      await waitForImageLoaded(imageElement, IMAGE_LOAD_TIMEOUT_MILLISECONDS);
    }
    if (isIgnoredImageElement(imageElement)) {
      continue;
    }
    const imageSource = imageElement.currentSrc || imageElement.src || "";
    addDiscoveredItem({
      kind: "image",
      url: imageSource,
      sourceKey: `img:${imageSource}`,
      mimeType: "",
      prefix: "image",
      element: imageElement
    });
    hasImageOrVideo = true;
  }

  const videoElements = querySelectorAllDeep(turnRootElement, "video");
  for (let videoIndex = 0; videoIndex < videoElements.length; videoIndex += 1) {
    const videoElement = videoElements[videoIndex];
    if (!(videoElement instanceof HTMLVideoElement)) {
      continue;
    }
    const sourceNode = videoElement.querySelector("source[src]");
    const videoSource = videoElement.currentSrc || videoElement.src || (sourceNode ? sourceNode.src : "");
    if (videoSource) {
      addDiscoveredItem({
        kind: "video",
        url: videoSource,
        sourceKey: `video:${videoSource}`,
        mimeType: sourceNode ? (sourceNode.getAttribute("type") || "video/mp4") : "video/mp4",
        prefix: "video",
        element: videoElement
      });
      hasImageOrVideo = true;
    }
  }

  if (!hasImageOrVideo) {
    const canvasElements = querySelectorAllDeep(turnRootElement, "canvas");
    for (let canvasIndex = 0; canvasIndex < canvasElements.length; canvasIndex += 1) {
      const canvasElement = canvasElements[canvasIndex];
      if (!(canvasElement instanceof HTMLCanvasElement)) {
        continue;
      }
      if (canvasElement.width < MIN_MEDIA_DIMENSION_PIXELS || canvasElement.height < MIN_MEDIA_DIMENSION_PIXELS) {
        continue;
      }
      if (!canvasHasVisibleContent(canvasElement)) {
        continue;
      }
      try {
        const dataUrl = canvasElement.toDataURL("image/png");
        if (dataUrl && dataUrl.startsWith("data:")) {
          addDiscoveredItem({
            kind: "canvas",
            url: dataUrl,
            sourceKey: `canvas:${computeStableHash(dataUrl)}`,
            mimeType: "image/png",
            prefix: "canvas",
            element: canvasElement
          });
        }
      }
      catch (canvasReadError) {
        // Ignore tainted canvas
      }
    }
  }

  const audioElements = querySelectorAllDeep(turnRootElement, "audio");
  for (let audioIndex = 0; audioIndex < audioElements.length; audioIndex += 1) {
    const audioElement = audioElements[audioIndex];
    if (!(audioElement instanceof HTMLAudioElement)) {
      continue;
    }
    const sourceNode = audioElement.querySelector("source[src]");
    const audioSource = audioElement.currentSrc || audioElement.src || (sourceNode ? sourceNode.src : "");
    if (audioSource) {
      addDiscoveredItem({
        kind: "audio",
        url: audioSource,
        sourceKey: `audio:${audioSource}`,
        mimeType: sourceNode ? (sourceNode.getAttribute("type") || "audio/mpeg") : "audio/mpeg",
        prefix: "audio",
        element: audioElement
      });
    }
  }

  const linkElements = querySelectorAllDeep(turnRootElement, "a[download], a[href^='blob:'], a[href^='data:']");
  for (let linkIndex = 0; linkIndex < linkElements.length; linkIndex += 1) {
    const linkElement = linkElements[linkIndex];
    if (!(linkElement instanceof HTMLAnchorElement)) {
      continue;
    }
    const linkHref = linkElement.href || "";
    if (!linkHref) {
      continue;
    }
    addDiscoveredItem({
      kind: "file",
      url: linkHref,
      sourceKey: `link:${linkHref}`,
      mimeType: "",
      prefix: "file",
      suggestedName: linkElement.getAttribute("download") || "",
      element: linkElement
    });
  }

  return discoveredMedia;
}

/**
 * Computes a stable, URL-independent fingerprint for a conversation turn directive.
 * @param {object} directive
 * @param {number} turnIndex
 * @param {string} turnText
 * @returns {string}
 */
function buildTurnFingerprint(directive, turnIndex, turnText) {
  const conversationPath = `${window.location.origin}${window.location.pathname}`;
  const normalizedTurnText = String(turnText || "").replace(/\s+/g, " ").trim().slice(0, 320);
  return computeStableHash(`${conversationPath}::turn:${turnIndex}::${directive.rawDirective}::${normalizedTurnText}`);
}

/**
 * Returns true if the pathname represents a root or new-chat screen.
 * @param {string} pathname
 * @returns {boolean}
 */
function isRootNewChatPath(pathname) {
  const normalizedPath = String(pathname || "").replace(/\/+$/, "");
  switch (normalizedPath) {
    case "":
    case "/":
    case "/app":
    case "/new":
    case "/chat": {
      return true;
    }
    default: {
      return false;
    }
  }
}

/**
 * Arms a temporary hydration guard when switching between existing SPA conversations.
 */
function syncRouteHydrationGuard() {
  const currentPathname = window.location.pathname;
  if (currentPathname === lastObservedPathname) {
    return;
  }
  const switchedBetweenExistingChats = !isRootNewChatPath(lastObservedPathname) && !isAiCurrentlyGenerating();
  lastObservedPathname = currentPathname;
  if (switchedBetweenExistingChats) {
    hydrationGuardUntilTimestamp = Date.now() + ROUTE_SWITCH_HYDRATION_GUARD_MILLISECONDS;
  }
}

/**
 * Marks all currently rendered [LEGION_ASSET ...] and [LEGION_SEND ...] directives as seen without uploading.
 */
function seedVisibleTurnsIntoSeenSet() {
  const assistantTurns = findAssistantTurnElements();
  for (let turnIndex = 0; turnIndex < assistantTurns.length; turnIndex += 1) {
    const turnRootElement = assistantTurns[turnIndex];
    const turnText = turnRootElement.textContent || "";
    if (turnText.includes("[LEGION_ASSET")) {
      const assetDirectives = parseLegionAssetDirectives(turnText);
      for (let directiveIndex = 0; directiveIndex < assetDirectives.length; directiveIndex += 1) {
        const fingerprint = buildTurnFingerprint(assetDirectives[directiveIndex], turnIndex, turnText);
        seenDirectiveFingerprints.add(fingerprint);
      }
    }
    if (turnText.includes("[LEGION_SEND")) {
      const sendDirectives = parseLegionSendDirectives(turnText);
      for (let directiveIndex = 0; directiveIndex < sendDirectives.length; directiveIndex += 1) {
        const fingerprint = buildTurnFingerprint(sendDirectives[directiveIndex], turnIndex, turnText);
        seenDirectiveFingerprints.add(fingerprint);
      }
    }
  }
}

/**
 * Prepares media items for upload and sends them to the background service worker.
 * @param {object} directive
 * @param {Array<object>} discoveredMedia
 * @param {string} fingerprint
 * @returns {Promise<void>}
 */
async function uploadTurnAssetsForDirective(directive, discoveredMedia, fingerprint) {
  if (seenDirectiveFingerprints.has(fingerprint) || inFlightFingerprints.has(fingerprint)) {
    return;
  }
  inFlightFingerprints.add(fingerprint);
  try {
    const assetItems = [];
    const preUploadedFileIds = [];
    const urlToImageElementMap = new Map();

    for (let index = 0; index < discoveredMedia.length; index += 1) {
      const mediaItem = discoveredMedia[index];
      const preferredBaseName = mediaItem.suggestedName || directive.name;
      const filename = buildAssetFilename(preferredBaseName, index, discoveredMedia.length, mediaItem.prefix);

      if (mediaItem.url.startsWith("https://") || mediaItem.url.startsWith("http://")) {
        assetItems.push({
          kind: "url",
          url: mediaItem.url,
          filename: filename,
          mimeType: mediaItem.mimeType
        });
        if (mediaItem.kind === "image" && mediaItem.element instanceof HTMLImageElement) {
          urlToImageElementMap.set(mediaItem.url, mediaItem.element);
        }
      }
      else if (mediaItem.url.startsWith("data:")) {
        assetItems.push({
          kind: "inline",
          base64: mediaItem.url,
          filename: filename,
          mimeType: mediaItem.mimeType
        });
      }
      else if (mediaItem.url.startsWith("blob:")) {
        try {
          const blobResponse = await fetch(mediaItem.url);
          const blobObject = await blobResponse.blob();
          if (blobObject.size <= INLINE_BLOB_LIMIT_BYTES) {
            const base64Data = await blobToBase64(blobObject);
            assetItems.push({
              kind: "inline",
              base64: base64Data,
              filename: filename,
              mimeType: blobObject.type || mediaItem.mimeType || "application/octet-stream"
            });
          }
          else {
            const uploadedFileId = await relayLargeBlobToBackground(directive.target, filename, blobObject);
            if (uploadedFileId) {
              preUploadedFileIds.push(uploadedFileId);
            }
          }
        }
        catch (blobReadError) {
          // Skip unreadable blob URL
        }
      }
    }

    if (assetItems.length === 0 && preUploadedFileIds.length === 0) {
      return;
    }

    const uploadResponse = await chrome.runtime.sendMessage({
      type: "LEGION_UPLOAD_REMOTE_ASSETS",
      target: directive.target,
      msg: directive.messageText,
      callTargets: directive.callTargets,
      callAll: directive.callAll,
      noReply: directive.noReply,
      replyTo: directive.replyTo,
      fingerprint: fingerprint,
      preUploadedFileIds: preUploadedFileIds,
      assets: assetItems
    });

    if (uploadResponse && Array.isArray(uploadResponse.failedUrls) && uploadResponse.failedUrls.length > 0) {
      const fallbackAssets = [];
      for (let failedIndex = 0; failedIndex < uploadResponse.failedUrls.length; failedIndex += 1) {
        const failedUrl = uploadResponse.failedUrls[failedIndex];
        const imageElement = urlToImageElementMap.get(failedUrl);
        if (!imageElement) {
          continue;
        }
        const snapshotDataUrl = snapshotImageElementToDataUrl(imageElement);
        if (snapshotDataUrl) {
          fallbackAssets.push({
            kind: "inline",
            base64: snapshotDataUrl,
            filename: buildAssetFilename(directive.name, failedIndex, uploadResponse.failedUrls.length, "image_fallback"),
            mimeType: "image/png"
          });
        }
      }
      if (fallbackAssets.length > 0) {
        const fallbackResponse = await chrome.runtime.sendMessage({
          type: "LEGION_UPLOAD_REMOTE_ASSETS",
          target: directive.target,
          msg: directive.messageText,
          callTargets: directive.callTargets,
          callAll: directive.callAll,
          noReply: directive.noReply,
          replyTo: directive.replyTo,
          fingerprint: `${fingerprint}:canvas`,
          preUploadedFileIds: [],
          assets: fallbackAssets
        });
        if (fallbackResponse && fallbackResponse.ok) {
          seenDirectiveFingerprints.add(fingerprint);
          return;
        }
      }
    }

    if (uploadResponse && uploadResponse.ok) {
      seenDirectiveFingerprints.add(fingerprint);
    }
  }
  finally {
    inFlightFingerprints.delete(fingerprint);
  }
}

/**
 * Records existing [LEGION_ASSET ...] directives on initial page load so old history is never re-uploaded.
 * @returns {Promise<void>}
 */
async function seedInitialDirectiveFingerprints() {
  seedVisibleTurnsIntoSeenSet();
}

/**
 * Scans assistant turns for newly completed [LEGION_ASSET ...] directives and uploads their media.
 * @returns {Promise<void>}
 */
async function scanForNewAssetDirectives() {
  if (isAssetScanRunning) {
    return;
  }
  syncRouteHydrationGuard();
  if (isAiCurrentlyGenerating()) {
    hydrationGuardUntilTimestamp = 0;
    scheduleAssetScan(ASSET_GENERATION_RETRY_MILLISECONDS);
    return;
  }
  if (Date.now() < hydrationGuardUntilTimestamp) {
    seedVisibleTurnsIntoSeenSet();
    return;
  }
  isAssetScanRunning = true;
  try {
    const assistantTurns = findAssistantTurnElements();
    for (let turnIndex = 0; turnIndex < assistantTurns.length; turnIndex += 1) {
      const turnRootElement = assistantTurns[turnIndex];
      const turnText = turnRootElement.textContent || "";
      const hasAssetDirective = turnText.includes("[LEGION_ASSET");
      const hasSendDirective = turnText.includes("[LEGION_SEND");
      if (!hasAssetDirective && !hasSendDirective) {
        continue;
      }
      if (hasAssetDirective) {
        const directives = parseLegionAssetDirectives(turnText);
        if (directives.length > 0) {
          const directive = directives[directives.length - 1];
          const fingerprint = buildTurnFingerprint(directive, turnIndex, turnText);
          if (!seenDirectiveFingerprints.has(fingerprint) && !inFlightFingerprints.has(fingerprint)) {
            const discoveredMedia = await collectMediaFromTurn(turnRootElement);
            if (discoveredMedia.length > 0) {
              await uploadTurnAssetsForDirective(directive, discoveredMedia, fingerprint);
            }
          }
          continue;
        }
      }
      if (hasSendDirective) {
        const sendDirectives = parseLegionSendDirectives(turnText);
        if (sendDirectives.length > 0) {
          const sendDirective = sendDirectives[sendDirectives.length - 1];
          const sendFingerprint = buildTurnFingerprint(sendDirective, turnIndex, turnText);
          if (!seenDirectiveFingerprints.has(sendFingerprint) && !inFlightFingerprints.has(sendFingerprint) && sendDirective.messageText) {
            inFlightFingerprints.add(sendFingerprint);
            try {
              const sendResponse = await chrome.runtime.sendMessage({
                type: "LEGION_PUBLISH_TEXT_MESSAGE",
                target: sendDirective.target,
                msg: sendDirective.messageText,
                callTargets: sendDirective.callTargets,
                callAll: sendDirective.callAll,
                noReply: sendDirective.noReply,
                replyTo: sendDirective.replyTo,
                fingerprint: sendFingerprint
              });
              if (sendResponse && sendResponse.ok) {
                seenDirectiveFingerprints.add(sendFingerprint);
              }
            }
            finally {
              inFlightFingerprints.delete(sendFingerprint);
            }
          }
        }
      }
    }
  }
  finally {
    isAssetScanRunning = false;
  }
}

/**
 * Schedules a debounced DOM scan for newly generated assets.
 * @param {number} delayMilliseconds
 */
function scheduleAssetScan(delayMilliseconds) {
  if (assetScanDebounceTimerIdentifier !== null) {
    clearTimeout(assetScanDebounceTimerIdentifier);
  }
  assetScanDebounceTimerIdentifier = setTimeout(function runScheduledAssetScan() {
    assetScanDebounceTimerIdentifier = null;
    scanForNewAssetDirectives();
  }, delayMilliseconds);
}

/**
 * Starts the MutationObserver watching for completed AI responses with [LEGION_ASSET ...].
 */
function startAssetDirectiveObserver() {
  if (!document.body) {
    return;
  }
  const observer = new MutationObserver(function handleDomMutations() {
    scheduleAssetScan(ASSET_SCAN_DEBOUNCE_MILLISECONDS);
  });
  observer.observe(document.body, {
    childList: true,
    subtree: true,
    characterData: true
  });
}

chrome.runtime.onMessage.addListener(function handleContentMessage(message, sender, sendResponse) {
  if (!message || typeof message.type !== "string") {
    return false;
  }

  switch (message.type) {
    case "LEGION_PING_TAB": {
      sendResponse({ ok: true });
      return false;
    }
    case "LEGION_WAKE": {
      hydrationGuardUntilTimestamp = 0;
      const promptText = typeof message.promptText === "string" ? message.promptText : "";
      pendingWakeQueue.push({
        promptText: promptText,
        autoFill: Boolean(message.autoFill),
        autoSubmit: Boolean(message.autoSubmit),
        freshChatMode: typeof message.freshChatMode === "string" ? message.freshChatMode : "off",
        freshChatTarget: typeof message.freshChatTarget === "string" ? message.freshChatTarget : ""
      });
      processPendingWakeQueue();
      sendResponse({
        ok: true,
        queued: true
      });
      return false;
    }
    default: {
      return false;
    }
  }
});

connectKeepalivePort();
(async function initializeAssetObserver() {
  await seedInitialDirectiveFingerprints();
  startAssetDirectiveObserver();
  const storedPending = await chrome.storage.local.get({
    [FRESH_CHAT_STORAGE_KEYS.pendingWakeAfterNav]: null
  });
  const pendingWake = storedPending[FRESH_CHAT_STORAGE_KEYS.pendingWakeAfterNav];
  if (pendingWake && typeof pendingWake === "object" && Number(pendingWake.expiresAt || 0) > Date.now() && pendingWake.promptText) {
    await chrome.storage.local.set({
      [FRESH_CHAT_STORAGE_KEYS.pendingWakeAfterNav]: null
    });
    hydrationGuardUntilTimestamp = 0;
    pendingWakeQueue.push({
      promptText: pendingWake.promptText,
      autoFill: Boolean(pendingWake.autoFill),
      autoSubmit: Boolean(pendingWake.autoSubmit),
      freshChatMode: "off",
      freshChatTarget: ""
    });
    processPendingWakeQueue();
  }
  else if (pendingWake) {
    await chrome.storage.local.set({
      [FRESH_CHAT_STORAGE_KEYS.pendingWakeAfterNav]: null
    });
  }
})();
