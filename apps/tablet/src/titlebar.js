(function initTabletIntegratedShell() {
  if (window.location.hostname === "tauri.localhost" || window.location.protocol === "tauri:") {
    return;
  }
  if (window.__TABLET_SHELL_INITIALIZED__) {
    return;
  }
  window.__TABLET_SHELL_INITIALIZED__ = true;

  function invokeShellCommand(commandName, payload) {
    if (window.__TAURI__ && window.__TAURI__.core && typeof window.__TAURI__.core.invoke === "function") {
      return window.__TAURI__.core.invoke(commandName, payload || {});
    }
    if (window.__TAURI_INTERNALS__ && typeof window.__TAURI_INTERNALS__.invoke === "function") {
      return window.__TAURI_INTERNALS__.invoke(commandName, payload || {});
    }
    return Promise.resolve(null);
  }

  function createSvgMarkup(pathData, viewBox) {
    return "<svg width=\"14\" height=\"14\" viewBox=\"" + (viewBox || "0 0 16 16") + "\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.4\" stroke-linecap=\"round\" stroke-linejoin=\"round\" aria-hidden=\"true\">" + pathData + "</svg>";
  }

  const ICON_RELOAD = createSvgMarkup("<path d=\"M13 8a5 5 0 1 1-1.46-3.54\"/><path d=\"M13 3v3.5H9.5\"/>");
  const ICON_SWITCH_SERVER = createSvgMarkup("<path d=\"M2.5 5.5h11\"/><path d=\"M10.5 2.5l3 3-3 3\"/><path d=\"M13.5 10.5h-11\"/><path d=\"M5.5 7.5l-3 3 3 3\"/>");
  const ICON_MINIMIZE = createSvgMarkup("<path d=\"M3 8.5h10\"/>");
  const ICON_MAXIMIZE = createSvgMarkup("<rect x=\"3\" y=\"3\" width=\"10\" height=\"10\" rx=\"1\"/>");
  const ICON_RESTORE = createSvgMarkup("<rect x=\"3\" y=\"5\" width=\"8\" height=\"8\" rx=\"1\"/><path d=\"M5 5V3.5a.5.5 0 0 1 .5-.5h7a.5.5 0 0 1 .5.5v7a.5.5 0 0 1-.5.5H11\"/>");
  const ICON_CLOSE = createSvgMarkup("<path d=\"M3.5 3.5l9 9\"/><path d=\"M12.5 3.5l-9 9\"/>");

  let maximizedState = false;

  async function applyBootstrapPassword() {
    try {
      const bootstrapPassword = await invokeShellCommand("tablet_take_bootstrap_password");
      if (typeof bootstrapPassword === "string" && bootstrapPassword.length > 0) {
        window.localStorage.setItem("legion_user_password", bootstrapPassword);
        window.sessionStorage.removeItem("legion_user_password");
        if (document.readyState !== "loading") {
          const loginScreenElement = document.getElementById("loginScreen");
          if (loginScreenElement && !loginScreenElement.classList.contains("hidden")) {
            window.location.reload();
          }
        }
      }
    }
    catch (bootstrapError) {
      // Ignore bootstrap errors when IPC is unavailable
    }
  }

  function injectTitlebarStyles() {
    if (document.getElementById("tablet-integrated-titlebar-style")) {
      return;
    }
    const styleElement = document.createElement("style");
    styleElement.id = "tablet-integrated-titlebar-style";
    styleElement.textContent = [
      "header.topbar { padding-right: 0 !important; user-select: none; -webkit-user-select: none; cursor: default; }",
      "header.topbar .header-right { gap: 8px; }",
      ".tablet-win-controls { display: inline-flex; align-items: stretch; align-self: stretch; flex-shrink: 0; margin-left: 4px; border-left: 1px solid var(--border, rgba(255,255,255,0.12)); }",
      ".tablet-win-btn { appearance: none; border: none; background: transparent; color: var(--muted, #b4adb9); width: 42px; min-width: 42px; min-height: 36px; padding: 0; margin: 0; display: inline-flex; align-items: center; justify-content: center; cursor: pointer; border-radius: 0; transition: background-color 0.12s ease, color 0.12s ease; }",
      ".tablet-win-btn:hover { background: var(--hover-bg, rgba(255,255,255,0.1)); color: var(--text-strong, #ffffff); filter: none; }",
      ".tablet-win-btn.is-close:hover { background: #c42b1c; color: #ffffff; }",
      ".tablet-win-btn svg { pointer-events: none; }",
      ".tablet-login-bar { position: fixed; top: 0; left: 0; right: 0; height: 38px; display: flex; align-items: center; justify-content: space-between; z-index: 2147483000; background: transparent; user-select: none; -webkit-user-select: none; }",
      ".tablet-login-bar.hidden { display: none !important; }",
      ".tablet-login-bar-title { padding-left: 14px; font-size: 12px; font-weight: 600; color: var(--muted, #b4adb9); pointer-events: none; }",
      ".tablet-login-bar .tablet-win-controls { border-left: none; height: 100%; }",
      ".tablet-fallback-bar { position: fixed; top: 0; left: 0; right: 0; height: 38px; display: flex; align-items: center; justify-content: space-between; z-index: 2147483000; background: rgba(23, 10, 14, 0.94); border-bottom: 1px solid rgba(255, 255, 255, 0.12); user-select: none; -webkit-user-select: none; }",
      ".tablet-fallback-bar.hidden { display: none !important; }",
      ".tablet-fallback-bar .tablet-win-controls { border-left: none; height: 100%; }"
    ].join("\n");
    const targetParent = document.head || document.documentElement;
    if (targetParent) {
      targetParent.appendChild(styleElement);
    }
  }

  function isInteractiveTarget(targetElement) {
    if (!(targetElement instanceof Element)) {
      return false;
    }
    return Boolean(targetElement.closest("button, input, textarea, select, a, [role='button'], .tablet-win-controls, .user-pill, .filter-box"));
  }

  function attachWindowDragBehavior(barElement) {
    if (!barElement || barElement.dataset.tabletDragBound === "1") {
      return;
    }
    barElement.dataset.tabletDragBound = "1";
    barElement.addEventListener("mousedown", function handleTitlebarMouseDown(mouseEvent) {
      if (mouseEvent.button !== 0) {
        return;
      }
      if (isInteractiveTarget(mouseEvent.target)) {
        return;
      }
      if (mouseEvent.detail === 2) {
        invokeShellCommand("tablet_window_toggle_maximize").then(function updateIcon(isMax) {
          if (typeof isMax === "boolean") {
            maximizedState = isMax;
            syncAllMaximizeIcons();
          }
        });
        return;
      }
      if (mouseEvent.detail === 1) {
        invokeShellCommand("tablet_window_drag");
      }
    });
  }

  function syncAllMaximizeIcons() {
    const maximizeButtons = document.querySelectorAll(".tablet-win-btn[data-tablet-action='maximize']");
    for (let index = 0; index < maximizeButtons.length; index += 1) {
      maximizeButtons[index].innerHTML = maximizedState ? ICON_RESTORE : ICON_MAXIMIZE;
      maximizeButtons[index].title = maximizedState ? "이전 크기로 복원" : "최대화";
    }
  }

  async function refreshMaximizeState() {
    const currentMaximized = await invokeShellCommand("tablet_window_is_maximized");
    if (typeof currentMaximized === "boolean") {
      maximizedState = currentMaximized;
      syncAllMaximizeIcons();
    }
  }

  function buildWindowControlsElement(includeReloadButton) {
    const controlsContainer = document.createElement("div");
    controlsContainer.className = "tablet-win-controls";

    if (includeReloadButton === true) {
      const reloadButton = document.createElement("button");
      reloadButton.type = "button";
      reloadButton.className = "tablet-win-btn";
      reloadButton.title = "새로고침";
      reloadButton.innerHTML = ICON_RELOAD;
      reloadButton.addEventListener("click", function handleReloadClick(clickEvent) {
        clickEvent.stopPropagation();
        const hasTauriCore = Boolean(window.__TAURI__ && window.__TAURI__.core && typeof window.__TAURI__.core.invoke === "function");
        const hasTauriInternals = Boolean(window.__TAURI_INTERNALS__ && typeof window.__TAURI_INTERNALS__.invoke === "function");
        if (!hasTauriCore && !hasTauriInternals) {
          window.location.reload();
          return;
        }
        invokeShellCommand("tablet_window_reload").catch(function fallbackReload() {
          window.location.reload();
        });
      });
      controlsContainer.appendChild(reloadButton);
    }

    const switchServerButton = document.createElement("button");
    switchServerButton.type = "button";
    switchServerButton.className = "tablet-win-btn";
    switchServerButton.title = "서버 전환";
    switchServerButton.innerHTML = ICON_SWITCH_SERVER;
    switchServerButton.addEventListener("click", function handleSwitchServerClick(clickEvent) {
      clickEvent.stopPropagation();
      invokeShellCommand("tablet_open_server_switcher");
    });

    const minimizeButton = document.createElement("button");
    minimizeButton.type = "button";
    minimizeButton.className = "tablet-win-btn";
    minimizeButton.title = "최소화";
    minimizeButton.innerHTML = ICON_MINIMIZE;
    minimizeButton.addEventListener("click", function handleMinimizeClick(clickEvent) {
      clickEvent.stopPropagation();
      invokeShellCommand("tablet_window_minimize");
    });

    const maximizeButton = document.createElement("button");
    maximizeButton.type = "button";
    maximizeButton.className = "tablet-win-btn";
    maximizeButton.setAttribute("data-tablet-action", "maximize");
    maximizeButton.title = maximizedState ? "이전 크기로 복원" : "최대화";
    maximizeButton.innerHTML = maximizedState ? ICON_RESTORE : ICON_MAXIMIZE;
    maximizeButton.addEventListener("click", async function handleMaximizeClick(clickEvent) {
      clickEvent.stopPropagation();
      const nextMaximized = await invokeShellCommand("tablet_window_toggle_maximize");
      if (typeof nextMaximized === "boolean") {
        maximizedState = nextMaximized;
        syncAllMaximizeIcons();
      }
    });

    const closeButton = document.createElement("button");
    closeButton.type = "button";
    closeButton.className = "tablet-win-btn is-close";
    closeButton.title = "트레이로 숨기기";
    closeButton.innerHTML = ICON_CLOSE;
    closeButton.addEventListener("click", function handleCloseClick(clickEvent) {
      clickEvent.stopPropagation();
      invokeShellCommand("tablet_window_close");
    });

    controlsContainer.appendChild(switchServerButton);
    controlsContainer.appendChild(minimizeButton);
    controlsContainer.appendChild(maximizeButton);
    controlsContainer.appendChild(closeButton);
    return controlsContainer;
  }

  function ensureDashboardChromeMounted() {
    injectTitlebarStyles();

    const topbarElement = document.querySelector("header.topbar");
    if (topbarElement) {
      attachWindowDragBehavior(topbarElement);
      if (!topbarElement.querySelector(".tablet-win-controls")) {
        topbarElement.appendChild(buildWindowControlsElement(false));
      }
    }

    const loginScreenElement = document.getElementById("loginScreen");
    let loginBarElement = document.getElementById("tabletLoginTitlebar");
    if (loginScreenElement) {
      if (!loginBarElement && document.body) {
        loginBarElement = document.createElement("div");
        loginBarElement.id = "tabletLoginTitlebar";
        loginBarElement.className = "tablet-login-bar hidden";
        const loginTitleSpan = document.createElement("span");
        loginTitleSpan.className = "tablet-login-bar-title";
        loginTitleSpan.textContent = "Tablet";
        loginBarElement.appendChild(loginTitleSpan);
        loginBarElement.appendChild(buildWindowControlsElement(false));
        attachWindowDragBehavior(loginBarElement);
        document.body.appendChild(loginBarElement);
      }
      if (loginBarElement) {
        const shouldShowLoginBar = !loginScreenElement.classList.contains("hidden");
        loginBarElement.classList.toggle("hidden", !shouldShowLoginBar);
      }
    }

    let fallbackBarElement = document.getElementById("tabletFallbackTitlebar");
    if (!topbarElement && !loginScreenElement && document.body) {
      if (!fallbackBarElement) {
        fallbackBarElement = document.createElement("div");
        fallbackBarElement.id = "tabletFallbackTitlebar";
        fallbackBarElement.className = "tablet-fallback-bar";
        const fallbackTitleSpan = document.createElement("span");
        fallbackTitleSpan.className = "tablet-login-bar-title";
        fallbackTitleSpan.textContent = "Tablet";
        fallbackBarElement.appendChild(fallbackTitleSpan);
        fallbackBarElement.appendChild(buildWindowControlsElement(true));
        attachWindowDragBehavior(fallbackBarElement);
        document.body.appendChild(fallbackBarElement);
      }
      fallbackBarElement.classList.remove("hidden");
    }
    else if (fallbackBarElement) {
      fallbackBarElement.classList.add("hidden");
    }
  }

  function resolveExternalHttpUrl(rawUrl) {
    if (typeof rawUrl !== "string") {
      return null;
    }
    const trimmedUrl = rawUrl.trim();
    if (!trimmedUrl) {
      return null;
    }
    if (trimmedUrl.startsWith("#")) {
      return null;
    }
    const lowerUrl = trimmedUrl.toLowerCase();
    if (lowerUrl.startsWith("javascript:")) {
      return null;
    }
    try {
      const parsedUrl = new URL(trimmedUrl, window.location.href);
      const protocol = parsedUrl.protocol;
      if (protocol === "http:" || protocol === "https:" || protocol === "mailto:") {
        return parsedUrl;
      }
    }
    catch (urlParseError) {
      return null;
    }
    return null;
  }

  function attachExternalLinkInterceptors() {
    document.addEventListener("click", function handleExternalLinkClick(clickEvent) {
      if (clickEvent.button !== 0) {
        return;
      }
      const targetNode = clickEvent.target;
      const anchorElement = (targetNode instanceof Element) ? targetNode.closest("a[href]") : null;
      if (!anchorElement) {
        return;
      }
      if (anchorElement.classList.contains("msg-ref-link")) {
        return;
      }
      if (anchorElement.hasAttribute("download")) {
        return;
      }
      const rawHref = anchorElement.getAttribute("href") || "";
      const parsedUrl = resolveExternalHttpUrl(rawHref);
      if (!parsedUrl) {
        return;
      }
      const isExternalOrigin = parsedUrl.protocol === "mailto:" || parsedUrl.origin !== window.location.origin;
      const opensNewTab = anchorElement.target === "_blank";
      if (isExternalOrigin || opensNewTab) {
        clickEvent.preventDefault();
        clickEvent.stopPropagation();
        invokeShellCommand("tablet_open_external_url", { url: parsedUrl.href });
      }
    }, true);

    if (typeof window.open === "function") {
      const originalWindowOpen = window.open.bind(window);
      window.open = function tabletWindowOpen(urlArgument, targetArgument, featuresArgument) {
        if (typeof urlArgument === "string") {
          const parsedUrl = resolveExternalHttpUrl(urlArgument);
          if (parsedUrl) {
            const isExternalOrigin = parsedUrl.protocol === "mailto:" || parsedUrl.origin !== window.location.origin;
            if (isExternalOrigin) {
              invokeShellCommand("tablet_open_external_url", { url: parsedUrl.href });
              return null;
            }
          }
        }
        return originalWindowOpen(urlArgument, targetArgument, featuresArgument);
      };
    }
  }

  applyBootstrapPassword();
  attachExternalLinkInterceptors();

  function startChromeObserver() {
    ensureDashboardChromeMounted();
    refreshMaximizeState();
    window.addEventListener("resize", function handleWindowResize() {
      refreshMaximizeState();
    });
    if (document.body) {
      const mutationObserver = new MutationObserver(function handleDomChange() {
        ensureDashboardChromeMounted();
      });
      mutationObserver.observe(document.body, {
        childList: true,
        subtree: true,
        attributes: true,
        attributeFilter: ["class"]
      });
    }
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", startChromeObserver);
  }
  else {
    startChromeObserver();
  }
})();
