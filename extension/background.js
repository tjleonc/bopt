chrome.runtime.onMessage.addListener((msg, sender, sendResponse) => {
  if (msg.action === "getCookies") {
    chrome.cookies.getAll({ domain: msg.domain }, (cookies) => {
      sendResponse({ cookies: cookies || [] });
    });
    return true;
  }

  if (msg.action === "setCookies") {
    const promises = msg.cookies.map((c) => {
      const url = (c.secure ? "https://" : "http://") + c.domain.replace(/^\./, "") + c.path;
      return chrome.cookies.set({
        url: url,
        name: c.name,
        value: c.value,
        domain: c.domain,
        path: c.path || "/",
        secure: c.secure || false,
        httpOnly: c.httpOnly || false,
        sameSite: c.sameSite || "unspecified",
        expirationDate: c.expirationDate || Math.floor(Date.now() / 1000) + 86400,
      });
    });
    Promise.all(promises)
      .then((results) => sendResponse({ ok: true, count: results.length }))
      .catch((err) => sendResponse({ error: err.message }));
    return true;
  }

  if (msg.action === "clearCookies") {
    chrome.cookies.getAll({ domain: msg.domain }, (cookies) => {
      const promises = (cookies || []).map((c) => {
        const url = (c.secure ? "https://" : "http://") + c.domain.replace(/^\./, "") + c.path;
        return chrome.cookies.remove({ url, name: c.name });
      });
      Promise.all(promises)
        .then(() => sendResponse({ ok: true }))
        .catch((err) => sendResponse({ error: err.message }));
    });
    return true;
  }
});
