/**
 * @typedef {import('./model.js').ChangeSummary} ChangeSummary
 * @typedef {import('./model.js').PermissionTier} PermissionTier
 * @typedef {import('./model.js').RoleDraft} RoleDraft
 * @typedef {import('./model.js').RoleProfile} RoleProfile
 * @typedef {import('./model.js').RolesPayload} RolesPayload
 * @typedef {import('./model.js').ViewDescriptor} ViewDescriptor
 * @typedef {ReturnType<import('./model.js').buildNav>} NavModel
 * @typedef {ReturnType<import('./model.js').buildSurface>} SurfaceModel
 * @typedef {ReturnType<import('./model.js').buildRoleEditor>} RoleEditorModel
 */

import { ViewerApi } from './api.js';
import { buildNav, buildRoleEditor, buildQuery, buildSurface, roleDraft, roleSaveInput } from './model.js';
import { renderPage, renderRoles, renderSurface } from './render.js';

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
 *
 * @typedef {Object} ViewerApp
 * @property {AppState} state
 * @property {() => Promise<void>} start
 *
 * @typedef {Object} ViewerOptions
 * @property {string} [baseUrl]
 * @property {typeof fetch} [fetchImpl]
 */

/**
 * @param {unknown} error
 * @returns {string}
 */
function messageOf(error) {
  return error instanceof Error ? error.message : String(error);
}

/**
 * @param {unknown} value
 * @returns {value is PermissionTier}
 */
function isPermission(value) {
  return value === 'planner' || value === 'reviewer' || value === 'worker';
}

/**
 * @param {RolesPayload} payload
 * @param {string} role
 * @returns {RoleDraft|undefined}
 */
function replacementDraft(payload, role) {
  const summary = payload.roles.find((entry) => entry.role === role);
  if (summary === undefined || summary.error === undefined) return undefined;
  return { permission: summary.permission, skills: '', body: '' };
}

/**
 * @param {Window & typeof globalThis} windowRef
 * @param {ViewerOptions} [options]
 * @returns {ViewerApp}
 */
export function createViewerApp(windowRef, options = {}) {
  const api = new ViewerApi(options.baseUrl ?? '', options.fetchImpl ?? globalThis.fetch);
  const document = windowRef.document;

  /** @type {AppState} */
  const state = {
    changes: [],
    nav: buildNav([], null, 'global-specs'),
    surface: undefined,
    roleEditor: undefined,
    pageError: undefined,
    selectedRole: '',
    profile: undefined,
    draft: undefined,
    roleError: undefined,
    roleStatus: undefined,
  };

  /** @returns {{changeId: string|undefined, viewId: string|undefined}} */
  function readSelection() {
    const params = new windowRef.URLSearchParams(windowRef.location.search);
    return { changeId: params.get('change') ?? undefined, viewId: params.get('view') ?? undefined };
  }

  function writeSelection() {
    windowRef.history.replaceState(null, '', buildQuery(state.nav.activeChangeId, state.nav.activeView.id));
  }

  function render() {
    const container = document.getElementById('app');
    if (!container) throw new Error('viewer container #app is missing');
    const body = state.surface === undefined
      ? state.roleEditor === undefined ? '' : renderRoles(state.roleEditor)
      : renderSurface(state.surface);
    container.innerHTML = renderPage({ nav: state.nav, body, error: state.pageError });
  }

  /**
   * @param {ViewDescriptor} view
   * @returns {Promise<void>}
   */
  async function loadSurface(view) {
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

  async function loadRoles() {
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
    if (profile !== undefined) {
      state.draft = roleDraft(profile);
    } else {
      state.draft = state.draft ?? replacementDraft(payload, state.selectedRole);
    }
    state.roleEditor = buildRoleEditor(
      payload,
      state.selectedRole,
      state.draft,
      state.roleError ?? loadError,
      state.roleStatus,
      profile,
    );
  }

  async function load() {
    state.pageError = undefined;
    const view = state.nav.activeView;
    try {
      if (view.kind === 'roles') {
        state.surface = undefined;
        await loadRoles();
      } else {
        state.roleEditor = undefined;
        await loadSurface(view);
      }
    } catch (error) {
      state.surface = undefined;
      state.roleEditor = undefined;
      state.pageError = messageOf(error);
    }
    render();
  }

  /**
   * @param {string} changeId
   * @param {string} viewId
   */
  function select(changeId, viewId) {
    const selectedChange = changeId && state.changes.some((change) => change.id === changeId) ? changeId : null;
    state.nav = buildNav(state.changes, selectedChange, viewId);
    writeSelection();
    void load();
  }

  /** @param {string} role */
  function selectRole(role) {
    state.selectedRole = role;
    state.draft = undefined;
    state.roleError = undefined;
    state.roleStatus = undefined;
    state.profile = undefined;
    void load();
  }

  /**
   * @param {HTMLFormElement} form
   * @returns {Promise<void>}
   */
  async function saveRole(form) {
    const data = new windowRef.FormData(form);
    const permission = data.get('permission');
    if (!isPermission(permission)) {
      state.roleError = `permission ${String(permission)} is not one of planner, reviewer, worker`;
      if (state.roleEditor !== undefined) state.roleEditor = { ...state.roleEditor, error: state.roleError };
      render();
      return;
    }
    const draft = { permission, skills: String(data.get('skills') ?? ''), body: String(data.get('body') ?? '') };
    state.draft = draft;
    const result = await api.saveRole(state.selectedRole, roleSaveInput(draft));
    if (!result.ok) {
      state.roleError = result.error;
      state.roleStatus = undefined;
      if (state.roleEditor !== undefined) state.roleEditor = { ...state.roleEditor, draft, error: result.error, status: undefined };
      render();
      return;
    }
    state.profile = result.profile;
    state.draft = roleDraft(result.profile);
    state.roleError = undefined;
    state.roleStatus = `Saved ${state.selectedRole}.`;
    await loadRoles();
    render();
  }

  /** @param {MouseEvent} event */
  function handleClick(event) {
    const target = event.target;
    if (!(target instanceof windowRef.Element)) return;
    const viewButton = target.closest('[data-view]');
    if (viewButton instanceof windowRef.HTMLElement && viewButton.dataset.view) {
      select(state.nav.activeChangeId ?? '', viewButton.dataset.view);
      return;
    }
    const roleButton = target.closest('[data-action="select-role"]');
    if (roleButton instanceof windowRef.HTMLElement && roleButton.dataset.role) {
      selectRole(roleButton.dataset.role);
      return;
    }
    if (target.closest('[data-action="refresh"]')) void load();
  }

  /** @param {Event} event */
  function handleChange(event) {
    const target = event.target;
    if (!(target instanceof windowRef.HTMLSelectElement) || target.dataset.action !== 'select-change') return;
    const changeId = target.value;
    select(changeId, changeId ? 'change-tasks' : 'global-specs');
  }

  /** @param {Event} event */
  function handleSubmit(event) {
    const target = event.target;
    if (!(target instanceof windowRef.HTMLFormElement) || !target.matches('[data-role-form]')) return;
    event.preventDefault();
    void saveRole(target);
  }

  async function start() {
    const listed = await api.changes();
    state.changes = listed.entries;
    const selection = readSelection();
    const activeChangeId = selection.changeId && listed.entries.some((change) => change.id === selection.changeId)
      ? selection.changeId
      : null;
    state.nav = buildNav(listed.entries, activeChangeId, selection.viewId);
    document.addEventListener('click', handleClick);
    document.addEventListener('change', handleChange);
    document.addEventListener('submit', handleSubmit);
    await load();
  }

  return { state, start };
}

/**
 * @param {Window & typeof globalThis} windowRef
 * @param {ViewerOptions} [options]
 * @returns {Promise<void>}
 */
export async function startViewer(windowRef, options = {}) {
  const app = createViewerApp(windowRef, options);
  await app.start();
}
