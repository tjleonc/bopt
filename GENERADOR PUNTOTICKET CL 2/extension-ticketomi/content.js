(() => {
  window.addEventListener('message', (e) => {
    if (e.source !== window) return;

    if (e.data && e.data.type === 'TICKETOMI_PAGE_READY') {
      window.postMessage({ type: 'TICKETOMI_EXTENSION_READY' }, '*');
    }

    if (e.data && e.data.type === 'TICKETOMI_INJECT_COOKIES') {
      chrome.runtime.sendMessage(
        { type: 'PROCESS_TOKEN', token: e.data.token, apiBase: e.data.apiBase },
        (resp) => {
          if (chrome.runtime.lastError) {
            window.postMessage({
              type: 'TICKETOMI_INJECTION_ERROR',
              error: 'Error de comunicación con la extensión'
            }, '*');
            return;
          }
          if (resp && resp.success) {
            window.postMessage({
              type: 'TICKETOMI_INJECTION_SUCCESS',
              targetUrl: resp.targetUrl
            }, '*');
          } else {
            window.postMessage({
              type: 'TICKETOMI_INJECTION_ERROR',
              error: resp?.error || 'Error desconocido'
            }, '*');
          }
        }
      );
    }
  });

  setTimeout(() => {
    window.postMessage({ type: 'TICKETOMI_EXTENSION_READY' }, '*');
  }, 100);
})();
