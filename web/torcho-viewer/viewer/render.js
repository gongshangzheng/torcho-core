import { roleCeiling } from './model.js';

/**
 * @typedef {ReturnType<import('./model.js').buildNav>} NavModel
 * @typedef {ReturnType<import('./model.js').buildSurface>} SurfaceModel
 * @typedef {ReturnType<import('./model.js').buildRoleEditor>} RoleEditorModel
 */

/** @type {Record<string, string>} */
const ESCAPES = {
  '&': '&amp;',
  '<': '&lt;',
  '>': '&gt;',
  '"': '&quot;',
  "'": '&#39;',
};

/**
 * @param {unknown} value
 * @returns {string}
 */
export function escapeHtml(value) {
  return String(value).replace(/[&<>"']/g, (character) => ESCAPES[character] ?? character);
}

/**
 * @param {Array<{id: string, label: string, description: string}>} views
 * @param {string} activeViewId
 * @returns {string}
 */
function renderViewButtons(views, activeViewId) {
  return views.map((view) => `
    <button type="button" class="view-button" data-view="${escapeHtml(view.id)}" aria-pressed="${view.id === activeViewId}">
      <span class="view-label">${escapeHtml(view.label)}</span>
      <span class="view-description">${escapeHtml(view.description)}</span>
    </button>`).join('');
}

/**
 * @param {NavModel} nav
 * @returns {string}
 */
export function renderNav(nav) {
  const options = nav.changes.map((change) => `
      <option value="${escapeHtml(change.id)}" ${change.id === nav.activeChangeId ? 'selected' : ''}>${escapeHtml(change.title)} (${escapeHtml(change.id)})</option>`).join('');
  return `
  <aside class="sidebar" data-sidebar>
    <div class="sidebar-brand">
      <h1>torcho-viewer</h1>
      <p>Read-only graph and runtime surfaces. Only Roles saves files.</p>
    </div>
    <section class="sidebar-section" data-section="global">
      <h2>Global</h2>
      <p class="section-note">Baseline planning facts and user Roles.</p>
      ${renderViewButtons(nav.globalViews, nav.activeView.id)}
    </section>
    <section class="sidebar-section" data-section="change">
      <h2>Change</h2>
      <label class="change-picker">
        <span>Current change</span>
        <select data-action="select-change">
          <option value="" ${nav.activeChangeId === null ? 'selected' : ''}>Select a change</option>
          ${options}
        </select>
      </label>
      ${nav.activeChangeId === null
    ? '<p class="section-note" data-change-hint>Select a change to open its delta views.</p>'
    : renderViewButtons(nav.changeViews, nav.activeView.id)}
    </section>
  </aside>`;
}

/**
 * @param {Array<{label: string, value: string, tone: string}>} badges
 * @returns {string}
 */
function renderBadges(badges) {
  return (badges ?? []).map((badge) => `
        <span class="badge" data-tone="${escapeHtml(badge.tone)}">
          <span class="badge-label">${escapeHtml(badge.label)}</span>
          <span class="badge-value">${escapeHtml(badge.value)}</span>
        </span>`).join('');
}

/**
 * @param {Array<{label: string, value: string}>} rowDetails
 * @returns {string}
 */
function renderDetails(rowDetails) {
  return (rowDetails ?? []).map((entry) => `
          <dt>${escapeHtml(entry.label)}</dt>
          <dd>${escapeHtml(entry.value)}</dd>`).join('');
}

/**
 * @param {Array<{kind: string, from: string, to: string, label?: string}>} relations
 * @returns {string}
 */
function renderRelations(relations) {
  return (relations ?? []).map((entry) => `
          <li data-relation="${escapeHtml(entry.kind)}">
            <span class="relation-kind">${escapeHtml(entry.kind)}</span>
            <span class="relation-edge">${escapeHtml(entry.from)} &rarr; ${escapeHtml(entry.to)}</span>
            ${entry.label === undefined ? '' : `<span class="relation-label">${escapeHtml(entry.label)}</span>`}
          </li>`).join('');
}

/**
 * @param {SurfaceModel} surface
 * @returns {string}
 */
function renderRows(surface) {
  return surface.rows.map((row) => `
      <article class="row" data-row-id="${escapeHtml(row.id)}"${row.referenceOnly ? ' data-reference-only="true"' : ''}>
        <header class="row-header">
          <div>
            <h3>${escapeHtml(row.title)}</h3>
            ${row.subtitle === undefined ? '' : `<p class="row-subtitle">${escapeHtml(row.subtitle)}</p>`}
          </div>
          ${row.status === undefined ? '' : `<span class="row-status">${escapeHtml(row.status)}</span>`}
        </header>
        ${(row.badges ?? []).length > 0 ? `<div class="row-badges">${renderBadges(row.badges ?? [])}</div>` : ''}
        ${(row.details ?? []).length > 0 ? `<dl class="row-details">${renderDetails(row.details ?? [])}</dl>` : ''}
        ${(row.relations ?? []).length > 0 ? `<ul class="row-relations">${renderRelations(row.relations ?? [])}</ul>` : ''}
        ${row.referenceOnly ? '<p class="reference-only">Reference only; the viewer does not answer, advance, edit or lay out this tree.</p>' : ''}
      </article>`).join('');
}

/**
 * @param {SurfaceModel} surface
 * @returns {string}
 */
export function renderSurface(surface) {
  const scopeLabel = surface.scope === 'global' ? 'Global baseline' : `Change ${surface.changeId ?? 'unknown'}`;
  const body = surface.missing !== null
    ? `<p class="missing" data-missing>${escapeHtml(surface.missing)}</p>`
    : renderRows(surface);
  return `
  <section class="surface" data-surface-id="${escapeHtml(surface.id)}" data-surface-kind="${escapeHtml(surface.kind)}" data-scope="${escapeHtml(surface.scope)}">
    <header class="surface-header">
      <div>
        <span class="surface-scope">${escapeHtml(scopeLabel)}</span>
        <h2>${escapeHtml(surface.title)}</h2>
      </div>
      <span class="surface-count">${surface.rows.length} ${surface.rows.length === 1 ? 'row' : 'rows'}</span>
    </header>
    ${surface.notes.length === 0 ? '' : `<ul class="surface-notes">${surface.notes.map((note) => `<li>${escapeHtml(note)}</li>`).join('')}</ul>`}
    <div class="surface-rows">${body}</div>
  </section>`;
}

/**
 * @param {RoleEditorModel} editor
 * @returns {string}
 */
function renderRoleList(editor) {
  return editor.payload.legalRoles.map((role) => {
    const summary = editor.payload.roles.find((entry) => entry.role === role);
    return `
      <button type="button" class="role-button" data-action="select-role" data-role="${escapeHtml(role)}" aria-pressed="${role === editor.selectedRole}">
        <span class="role-name">${escapeHtml(role)}</span>
        <span class="role-meta">${summary?.exists === true ? 'saved' : 'absent'} · ${escapeHtml(summary?.permission ?? 'not observed')}</span>
        ${summary?.error === undefined ? '' : `<span class="role-summary-error" data-role-summary-error>${escapeHtml(summary.error)}</span>`}
      </button>`;
  }).join('');
}

/**
 * @param {RoleEditorModel} editor
 * @returns {string}
 */
export function renderRoles(editor) {
  const summary = editor.payload.roles.find((entry) => entry.role === editor.selectedRole);
  const draft = editor.draft;
  return `
  <section class="surface roles" data-surface-id="roles" data-surface-kind="roles" data-role-editor>
    <header class="surface-header">
      <div>
        <span class="surface-scope">User configuration</span>
        <h2>Roles</h2>
      </div>
      <span class="surface-count">${editor.payload.legalRoles.length} legal roles</span>
    </header>
    <ul class="surface-notes">
      <li>Only the eight canonical user roles are editable.</li>
      <li>Profiles are read from and written to the fixed torcho-core user role directory; the host validates and atomically replaces the target file.</li>
      <li>Graph views stay read-only.</li>
    </ul>
    <div class="role-list">${renderRoleList(editor)}</div>
    ${editor.error === undefined ? '' : `<p class="role-error" data-role-error role="alert">${escapeHtml(editor.error)}</p>`}
    ${editor.status === undefined ? '' : `<p class="role-status" data-role-status>${escapeHtml(editor.status)}</p>`}
    ${draft === undefined
    ? `<p class="role-hint" data-role-hint>${summary?.error === undefined ? 'Select a role to load its profile.' : 'The selected profile could not be read; a valid save replaces it.'}</p>`
    : `
    <form class="role-form" data-role-form data-role="${escapeHtml(editor.selectedRole)}">
      <label>
        <span>Role</span>
        <input name="role" value="${escapeHtml(editor.selectedRole)}" readonly>
      </label>
      <label>
        <span>Permission tier</span>
        <select name="permission">
          ${(['planner', 'reviewer', 'worker']).map((tier) => `<option value="${tier}" ${tier === draft.permission ? 'selected' : ''}>${tier}</option>`).join('')}
        </select>
      </label>
      <p class="role-ceiling">Role ceiling: ${escapeHtml(roleCeiling(editor.selectedRole) ?? 'not observed')}; a higher tier is refused by the host.</p>
      <label>
        <span>Skills (comma or newline separated)</span>
        <textarea name="skills" rows="3">${escapeHtml(draft.skills)}</textarea>
      </label>
      <label>
        <span>Supplemental body</span>
        <textarea name="body" rows="10">${escapeHtml(draft.body)}</textarea>
      </label>
      <div class="role-form-actions">
        <button type="submit" data-action="save-role">Save role</button>
        <span class="role-path" data-role-path>${escapeHtml(editor.path ?? 'path not observed')}</span>
      </div>
    </form>`}
  </section>`;
}

/**
 * @param {{nav: NavModel, body: string, error?: string}} page
 * @returns {string}
 */
export function renderPage(page) {
  const title = page.nav.activeView.label;
  const activeChange = page.nav.activeChangeTitle === null ? 'global' : page.nav.activeChangeTitle;
  return `
  <div class="app" data-active-view="${escapeHtml(page.nav.activeView.id)}" data-active-scope="${escapeHtml(page.nav.activeView.scope)}" data-active-change="${escapeHtml(activeChange)}">
    ${renderNav(page.nav)}
    <main class="workspace">
      <header class="workspace-header">
        <h2>${escapeHtml(title)}</h2>
        <button type="button" class="refresh-button" data-action="refresh">Refresh</button>
      </header>
      ${page.error === undefined ? '' : `<p class="page-error" data-page-error role="alert">${escapeHtml(page.error)}</p>`}
      <div class="workspace-body">${page.body}</div>
    </main>
  </div>`;
}
