/**
 * @typedef {import('./model.js').ChangeSummary} ChangeSummary
 * @typedef {import('./model.js').RoleDraft} RoleDraft
 * @typedef {import('./model.js').RoleProfile} RoleProfile
 * @typedef {import('./model.js').ViewDescriptor} ViewDescriptor
 * @typedef {ReturnType<import('./model.js').buildNav>} NavModel
 * @typedef {ReturnType<import('./model.js').buildSurface>} SurfaceModel
 * @typedef {ReturnType<import('./model.js').buildRoleEditor>} RoleEditorModel
 */

import { ViewerApi } from './api.js';
import { buildNav, buildRoleEditor, buildQuery, buildSurface, roleDraft, roleSaveInput } from './model.js';
import { escapeHtml, renderPage, renderRoles, renderSurface } from './render.js';

/**
 * @typedef {Object} AppState
 * @property {ChangeSummary[]} changes
 * @property {NavModel} nav
 * @property {SurfaceModel|undefined} surface
 * @property {RoleEditorModel|undefined} roleEditor
 * @property {string|undefined} pageError
 * @property {string} selectedRole
 * @property {RoleProfile|undefined} profile
 * @property {RoleDraft|undefined} draft
 * @property {string|undefined} roleError
 * @property {string|undefined} roleStatus
 */

const api = new ViewerApi();

/**
 * @param {unknown} error
 * @returns {string}
 */
function messageOf(error) {
  return error instanceof Error ? error.message : String(error);
}

/**
 * @param {unknown} value
 * @returns {value is 'planner'|'reviewer'|'worker'}
 */
function isPermission(value) {
  return value === 'planner' || value === 'reviewer' || value === 'worker';
}

/**
 * @returns {{changeId: string|undefined, viewId: string|undefined}}
 */
function readSelection() {
  const params = new URLSearchParams(window.location.search);
  return { changeId: params.get('change') ?? undefined, viewId: params.get('view') ?? undefined };
}

/**
 * @param {AppState} state
 */
function writeSelection(state) {
  const url = buildQuery(state.nav.activeChangeId, state.nav.activeView.id);
  window.history.replaceState(null, '', url);
}

/**
 * @param {AppState} state
 */
function render(state) {
  const container = document.getElementById('app');
  if (!container) throw new Error('viewer container #app is missing');
  const body = state.surface === undefined
    ? state.roleEditor === undefined ? '' : renderRoles(state.roleEditor)
    : renderSurface(state.surface);
  container.innerHTML = renderPage({ nav: state.nav, body, error: state.pageError });
}

/**
 * @param {AppState} state
 * @param {ViewDescriptor} view
 */
async function loadSurface(state, view) {
  if (view.scope === 'global') {
    if (view.kind === 'specs') {
      state.surface = buildSurface(view, { specs: await api.globalSpecs(), changeId: null });
    } else if (view.kind === 'fsms') {
      state.surface = buildSurface(view, { fsms: await api.globalFsms(), changeId: null });
    }
    return;
  }
  const changeId = state.nav.activeChangeId;
  if (changeId === null) throw new Error('no change is selected');
  const [snapshot, overlay, specs, fsms] = await Promise.all([
    api.changeSnapshot(changeId),
    api.changeOverlay(changeId),
    api.changeSpecs(changeId),
    api.changeFsms(changeId),
  ]);
  state.surface = buildSurface(view, { snapshot, overlay, specs, fsms, changeId });
}

/**
 * @param {AppState} state
 */
async function loadRoles(state) {
  const payload = await api.roles();
  if (!payload.legalRoles.includes(state.selectedRole)) state.selectedRole = payload.legalRoles[0] ?? '';
  let profile;
  let loadError;
  if (state.selectedRole) {
    try {
      profile = await api.role(state.selectedRole);
    } catch (error) {
      loadError = messageOf(error);
    }
  }
  state.profile = profile;
  if (profile !== undefined) state.draft = roleDraft(profile);
  state.roleEditor = buildRoleEditor(
    payload,
    state.selectedRole,
    state.draft,
    state.roleError ?? loadError,
    state.roleStatus,
    profile,
  );
}

/**
 * @param {AppState} state
 */
async function load(state) {
  state.pageError = undefined;
  const view = state.nav.activeView;
  try {
    if (view.kind === 'roles') {
      state.surface = undefined;
      await loadRoles(state);
    } else {
      state.roleEditor = undefined;
      await loadSurface(state, view);
    }
  } catch (error) {
    state.surface = undefined;
    state.roleEditor = undefined;
    state.pageError = messageOf(error);
  }
  render(state);
}

/**
 * @param {AppState} state
 * @param {string} changeId
 * @param {string} viewId
 */
function select(state, changeId, viewId) {
  const selectedChange = changeId && state.changes.some((change) => change.id === changeId) ? changeId : null;
  state.nav = buildNav(state.changes, selectedChange, viewId);
  writeSelection(state);
  void load(state);
}

/**
 * @param {AppState} state
 * @param {string} role
 */
function selectRole(state, role) {
  state.selectedRole = role;
  state.draft = undefined;
  state.roleError = undefined;
  state.roleStatus = undefined;
  state.profile = undefined;
  void load(state);
}

/**
 * @param {AppState} state
 * @param {HTMLFormElement} form
 */
async function saveRole(state, form) {
  const data = new FormData(form);
  const permission = data.get('permission');
  if (!isPermission(permission)) {
    state.roleError = `permission ${String(permission)} is not one of planner, reviewer, worker`;
    render(state);
    return;
  }
  const draft = { permission, skills: String(data.get('skills') ?? ''), body: String(data.get('body') ?? '') };
  state.draft = draft;
  const result = await api.saveRole(state.selectedRole, roleSaveInput(draft));
  if (!result.ok) {
    state.roleError = result.error;
    state.roleStatus = undefined;
    state.roleEditor = state.roleEditor === undefined ? undefined : { ...state.roleEditor, draft, error: result.error, status: undefined };
    render(state);
    return;
  }
  state.profile = result.profile;
  state.draft = roleDraft(result.profile);
  state.roleError = undefined;
  state.roleStatus = `Saved ${state.selectedRole}.`;
  await loadRoles(state);
  render(state);
}

/**
 * @param {AppState} state
 * @param {MouseEvent} event
 */
function handleClick(state, event) {
  const target = event.target;
  if (!(target instanceof Element)) return;
  const viewButton = target.closest('[data-view]');
  if (viewButton instanceof HTMLElement && viewButton.dataset.view) {
    select(state, state.nav.activeChangeId ?? '', viewButton.dataset.view);
    return;
  }
  const roleButton = target.closest('[data-action="select-role"]');
  if (roleButton instanceof HTMLElement && roleButton.dataset.role) {
    selectRole(state, roleButton.dataset.role);
    return;
  }
  if (target.closest('[data-action="refresh"]')) void load(state);
}

/**
 * @param {AppState} state
 * @param {Event} event
 */
function handleChange(state, event) {
  const target = event.target;
  if (!(target instanceof HTMLSelectElement) || target.dataset.action !== 'select-change') return;
  const changeId = target.value;
  const viewId = changeId ? 'change-tasks' : 'global-specs';
  select(state, changeId, viewId);
}

/**
 * @param {AppState} state
 * @param {Event} event
 */
function handleSubmit(state, event) {
  const target = event.target;
  if (!(target instanceof HTMLFormElement) || !target.matches('[data-role-form]')) return;
  event.preventDefault();
  void saveRole(state, target);
}

async function start() {
  const listed = await api.changes();
  const selection = readSelection();
  const activeChangeId = selection.changeId && listed.entries.some((change) => change.id === selection.changeId)
    ? selection.changeId
    : null;
  /** @type {AppState} */
  const state = {
    changes: listed.entries,
    nav: buildNav(listed.entries, activeChangeId, selection.viewId),
    surface: undefined,
    roleEditor: undefined,
    pageError: undefined,
    selectedRole: '',
    profile: undefined,
    draft: undefined,
    roleError: undefined,
    roleStatus: undefined,
  };
  document.addEventListener('click', (event) => handleClick(state, event));
  document.addEventListener('change', (event) => handleChange(state, event));
  document.addEventListener('submit', (event) => handleSubmit(state, event));
  await load(state);
}

void start().catch((error) => {
  const container = document.getElementById('app');
  if (container) container.innerHTML = `<p class="page-error" role="alert">${escapeHtml(messageOf(error))}</p>`;
});
