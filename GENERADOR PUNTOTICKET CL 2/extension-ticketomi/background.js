(() => {
  function buildCookieUrl(cookie) {
    return (cookie.secure ? 'https://' : 'http://') +
      (cookie.domain || '').replace(/^\./, '') +
      (cookie.path || '/');
  }

  function mapSameSite(val) {
    if (!val) return 'lax';
    switch (val.toLowerCase()) {
      case 'none': return 'no_restriction';
      case 'strict': return 'strict';
      case 'lax':
      default: return 'lax';
    }
  }

  async function injectCookie(cookie) {
    const url = buildCookieUrl(cookie);
    try { await chrome.cookies.remove({ url, name: cookie.name }); } catch {}

    const params = {
      url,
      name: cookie.name,
      value: cookie.value,
      path: cookie.path || '/'
    };
    if (cookie.domain) params.domain = cookie.domain;
    if (cookie.expirationDate) params.expirationDate = cookie.expirationDate;
    if (typeof cookie.httpOnly === 'boolean') params.httpOnly = cookie.httpOnly;
    if (typeof cookie.secure === 'boolean') params.secure = cookie.secure;
    if (cookie.sameSite) params.sameSite = mapSameSite(cookie.sameSite);

    await chrome.cookies.set(params);
  }

  function errorMessage(code) {
    switch (code) {
      case 'NOT_FOUND': return 'El link no existe o ya expiró';
      case 'EXPIRED': return 'El link ha expirado (30 min)';
      case 'ALREADY_USED': return 'Este link ya fue usado';
      default: return null;
    }
  }

  chrome.runtime.onMessage.addListener((msg, sender, sendResponse) => {
    if (msg.type !== 'PROCESS_TOKEN') return;

    (async () => {
      try {
        const apiBase = msg.apiBase || 'http://localhost:3847';
        const resp = await fetch(`${apiBase}/api/sessions/${msg.token}`);

        if (!resp.ok) {
          const data = await resp.json();
          throw new Error(errorMessage(data.code) || data.error || `HTTP ${resp.status}`);
        }

        const { cookies, targetUrl } = await resp.json();
        let injected = 0;

        for (const c of cookies) {
          try {
            await injectCookie(c);
            injected++;
          } catch {}
        }

        sendResponse({ success: true, targetUrl, cookiesInjected: injected });
      } catch (err) {
        sendResponse({ success: false, error: err.message });
      }
    })();

    return true;
  });
})();
