import { startViewer } from './app.js';
import { escapeHtml } from './render.js';

void startViewer(window).catch((error) => {
  const container = document.getElementById('app');
  if (!container) return;
  const message = error instanceof Error ? error.message : String(error);
  container.innerHTML = `<p class="page-error" role="alert">${escapeHtml(message)}</p>`;
});
