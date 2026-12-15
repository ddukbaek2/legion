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

const BANNER_ELEMENT_ID = "legion-vexillum-wake-banner";

/**
 * Detects UI language (Korean or English) for content script messages.
 * @returns {string}
 */
function detectLanguageCode() {
  const browserLanguage = typeof navigator.language === "string" ? navigator.language.toLowerCase() : "en";
  if (browserLanguage.startsWith("ko")) {
    return "ko";
  }
  return "en";
}

/**
 * Finds the first visible AI chat composer element on the current page.
 * @returns {HTMLElement|null}
 */
function findComposerElement() {
  for (let index = 0; index < COMPOSER_SELECTORS.length; index += 1) {
    const selector = COMPOSER_SELECTORS[index];
    const candidates = document.querySelectorAll(selector);
    for (let candidateIndex = 0; candidateIndex < candidates.length; candidateIndex += 1) {
      const candidate = candidates[candidateIndex];
      if (!(candidate instanceof HTMLElement)) {
        continue;
      }
      const boundingRect = candidate.getBoundingClientRect();
      if (boundingRect.width > 0 && boundingRect.height > 0) {
        return candidate;
      }
    }
  }
  return null;
}

/**
 * Finds a visible enabled submit button in the AI chat UI.
 * @returns {HTMLButtonElement|null}
 */
function findSendButton() {
  for (let index = 0; index < SEND_BUTTON_SELECTORS.length; index += 1) {
    const selector = SEND_BUTTON_SELECTORS[index];
    const candidates = document.querySelectorAll(selector);
    for (let candidateIndex = 0; candidateIndex < candidates.length; candidateIndex += 1) {
      const candidate = candidates[candidateIndex];
      if (!(candidate instanceof HTMLButtonElement)) {
        continue;
      }
      const isDisabled = candidate.disabled || candidate.getAttribute("aria-disabled") === "true";
      const boundingRect = candidate.getBoundingClientRect();
      if (!isDisabled && boundingRect.width > 0 && boundingRect.height > 0) {
        return candidate;
      }
    }
  }
  return null;
}

/**
 * Inserts prompt text into either a textarea or a contenteditable composer.
 * @param {string} promptText
 * @returns {boolean}
 */
function fillComposerWithPrompt(promptText) {
  const composerElement = findComposerElement();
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
    const range = document.createRange();
    range.selectNodeContents(composerElement);
    range.collapse(false);
    selection.removeAllRanges();
    selection.addRange(range);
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
 * Removes any existing wake banner from the DOM inside requestAnimationFrame.
 */
function removeWakeBanner() {
  window.requestAnimationFrame(function removeElementFrame() {
    const existingBanner = document.getElementById(BANNER_ELEMENT_ID);
    if (existingBanner && existingBanner.parentNode) {
      existingBanner.parentNode.removeChild(existingBanner);
    }
  });
}

/**
 * Renders or updates the floating wake notification banner inside requestAnimationFrame.
 * @param {object} wakeEvent
 * @param {string} promptText
 * @param {boolean} filledComposer
 */
function renderWakeBanner(wakeEvent, promptText, filledComposer) {
  const languageCode = detectLanguageCode();
  const labels = languageCode === "ko"
    ? {
        title: "Legion 깨우기 수신",
        filled: "입력창에 자동으로 채웠습니다.",
        notFound: "입력창을 찾지 못해 복사/채우기 버튼을 사용하세요.",
        fillButton: "입력창 채우기",
        copyButton: "복사",
        copiedButton: "복사됨",
        closeButton: "닫기"
      }
    : {
        title: "Legion Wake Received",
        filled: "Inserted into composer.",
        notFound: "Composer not detected; use Fill or Copy.",
        fillButton: "Fill Composer",
        copyButton: "Copy",
        copiedButton: "Copied",
        closeButton: "Dismiss"
      };

  window.requestAnimationFrame(function renderBannerFrame() {
    const previousBanner = document.getElementById(BANNER_ELEMENT_ID);
    if (previousBanner && previousBanner.parentNode) {
      previousBanner.parentNode.removeChild(previousBanner);
    }

    const bannerContainer = document.createElement("div");
    bannerContainer.id = BANNER_ELEMENT_ID;
    bannerContainer.setAttribute("role", "status");
    bannerContainer.style.position = "fixed";
    bannerContainer.style.right = "18px";
    bannerContainer.style.bottom = "18px";
    bannerContainer.style.zIndex = "2147483647";
    bannerContainer.style.maxWidth = "380px";
    bannerContainer.style.background = "#170a0e";
    bannerContainer.style.color = "#f8f4ec";
    bannerContainer.style.border = "1px solid #d4af37";
    bannerContainer.style.borderRadius = "8px";
    bannerContainer.style.padding = "12px 14px";
    bannerContainer.style.boxShadow = "0 10px 28px rgba(0, 0, 0, 0.42)";
    bannerContainer.style.fontFamily = "system-ui, -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif";
    bannerContainer.style.fontSize = "13px";
    bannerContainer.style.lineHeight = "1.45";

    const headerRow = document.createElement("div");
    headerRow.style.display = "flex";
    headerRow.style.alignItems = "center";
    headerRow.style.justifyContent = "space-between";
    headerRow.style.gap = "8px";
    headerRow.style.marginBottom = "6px";

    const titleSpan = document.createElement("strong");
    titleSpan.textContent = labels.title;
    titleSpan.style.color = "#f2cf66";
    titleSpan.style.fontSize = "13px";

    const metaSpan = document.createElement("span");
    const targetText = wakeEvent && wakeEvent.target ? wakeEvent.target : "";
    const senderText = wakeEvent && wakeEvent.sender ? wakeEvent.sender : "";
    metaSpan.textContent = targetText && senderText ? `${targetText} / ${senderText}` : targetText || senderText;
    metaSpan.style.color = "#d6c8bc";
    metaSpan.style.fontSize = "11px";

    headerRow.appendChild(titleSpan);
    headerRow.appendChild(metaSpan);

    const statusParagraph = document.createElement("div");
    statusParagraph.textContent = filledComposer ? labels.filled : labels.notFound;
    statusParagraph.style.color = "#d6c8bc";
    statusParagraph.style.fontSize = "11px";
    statusParagraph.style.marginBottom = "6px";

    const promptPreview = document.createElement("div");
    promptPreview.textContent = promptText;
    promptPreview.style.background = "rgba(255, 255, 255, 0.06)";
    promptPreview.style.border = "1px solid rgba(212, 175, 55, 0.28)";
    promptPreview.style.borderRadius = "4px";
    promptPreview.style.padding = "7px 9px";
    promptPreview.style.marginBottom = "10px";
    promptPreview.style.wordBreak = "break-word";
    promptPreview.style.fontSize = "12px";

    const actionRow = document.createElement("div");
    actionRow.style.display = "flex";
    actionRow.style.gap = "6px";
    actionRow.style.justifyContent = "flex-end";

    const fillButton = document.createElement("button");
    fillButton.type = "button";
    fillButton.textContent = labels.fillButton;
    fillButton.style.background = "#9b1c26";
    fillButton.style.color = "#ffffff";
    fillButton.style.border = "1px solid #d4af37";
    fillButton.style.borderRadius = "4px";
    fillButton.style.padding = "5px 10px";
    fillButton.style.cursor = "pointer";
    fillButton.style.fontSize = "12px";
    fillButton.addEventListener("click", function handleFillClick() {
      fillComposerWithPrompt(promptText);
    });

    const copyButton = document.createElement("button");
    copyButton.type = "button";
    copyButton.textContent = labels.copyButton;
    copyButton.style.background = "#2c171d";
    copyButton.style.color = "#f8f4ec";
    copyButton.style.border = "1px solid rgba(255, 255, 255, 0.2)";
    copyButton.style.borderRadius = "4px";
    copyButton.style.padding = "5px 10px";
    copyButton.style.cursor = "pointer";
    copyButton.style.fontSize = "12px";
    copyButton.addEventListener("click", async function handleCopyClick() {
      try {
        await navigator.clipboard.writeText(promptText);
        copyButton.textContent = labels.copiedButton;
      }
      catch (clipboardError) {
        // Ignore clipboard errors when page lacks focus
      }
    });

    const closeButton = document.createElement("button");
    closeButton.type = "button";
    closeButton.textContent = labels.closeButton;
    closeButton.style.background = "transparent";
    closeButton.style.color = "#d6c8bc";
    closeButton.style.border = "1px solid rgba(255, 255, 255, 0.16)";
    closeButton.style.borderRadius = "4px";
    closeButton.style.padding = "5px 10px";
    closeButton.style.cursor = "pointer";
    closeButton.style.fontSize = "12px";
    closeButton.addEventListener("click", function handleCloseClick() {
      removeWakeBanner();
    });

    actionRow.appendChild(fillButton);
    actionRow.appendChild(copyButton);
    actionRow.appendChild(closeButton);

    bannerContainer.appendChild(headerRow);
    bannerContainer.appendChild(statusParagraph);
    bannerContainer.appendChild(promptPreview);
    bannerContainer.appendChild(actionRow);

    if (document.body) {
      document.body.appendChild(bannerContainer);
    }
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
      const promptText = typeof message.promptText === "string" ? message.promptText : "";
      let filledComposer = false;
      if (message.autoFill && promptText) {
        filledComposer = fillComposerWithPrompt(promptText);
        if (filledComposer && message.autoSubmit) {
          setTimeout(function triggerAutoSubmit() {
            const sendButton = findSendButton();
            if (sendButton) {
              sendButton.click();
            }
          }, 160);
        }
      }
      renderWakeBanner(message.wakeEvent || {}, promptText, filledComposer);
      sendResponse({
        ok: true,
        filledComposer: filledComposer
      });
      return false;
    }
    default: {
      return false;
    }
  }
});
