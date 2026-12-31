/**
 * @typedef {import('./model.js').ChangeSummary} ChangeSummary
 * @typedef {import('./model.js').Snapshot} Snapshot
 * @typedef {import('./model.js').Overlay} Overlay
 * @typedef {import('./model.js').GlobalSpecs} GlobalSpecs
 * @typedef {import('./model.js').ChangeSpecs} ChangeSpecs
 * @typedef {import('./model.js').GlobalFsms} GlobalFsms
 * @typedef {import('./model.js').ChangeFsms} ChangeFsms
 * @typedef {import('./model.js').RolesPayload} RolesPayload
 * @typedef {import('./model.js').RoleProfile} RoleProfile
 * @typedef {import('./model.js').RoleDraft} RoleDraft
 */

export const API_PREFIX = '/api/viewer/v1';

/**
 * @param {unknown} body
 * @param {number} status
 * @returns {string}
 */
function errorMessage(body, status) {
  if (typeof body === 'object' && body !== null) {
    const error = /** @type {Record<string, unknown>} */ (body).error;
    if (typeof error === 'object' && error !== null && typeof /** @type {Record<string, unknown>} */ (error).message === 'string') {
      return /** @type {Record<string, unknown>} */ (error).message;
    }
  }
  return `request failed with HTTP ${status}`;
}

/**
 * @param {Response} response
 * @returns {Promise<unknown>}
 */
async function responseBody(response) {
  try {
    return await response.json();
  } catch {
    return undefined;
  }
}

export class ViewerApiError extends Error {
  /**
   * @param {number} status
   * @param {string} message
   */
  constructor(status, message) {
    super(message);
    this.name = 'ViewerApiError';
    this.status = status;
  }
}

export class ViewerApi {
  /**
   * @param {string} [baseUrl]
   * @param {typeof fetch} [fetchImpl]
   */
  constructor(baseUrl = '', fetchImpl = globalThis.fetch) {
    this.baseUrl = baseUrl.replace(/\/$/, '');
    this.fetchImpl = fetchImpl;
  }

  /**
   * @param {string} path
   * @returns {string}
   */
  url(path) {
    return `${this.baseUrl}${path}`;
  }

  /**
   * @param {string} path
   * @returns {Promise<unknown>}
   */
  async getJson(path) {
    const response = await this.fetchImpl(this.url(path));
    const body = await responseBody(response);
    if (!response.ok) throw new ViewerApiError(response.status, errorMessage(body, response.status));
    return body;
  }

  /** @returns {Promise<{changes: string[], entries: ChangeSummary[]}>} */
  async changes() {
    return /** @type {{changes: string[], entries: ChangeSummary[]}} */ (await this.getJson(`${API_PREFIX}/changes`));
  }

  /** @returns {Promise<GlobalSpecs>} */
  async globalSpecs() {
    return /** @type {GlobalSpecs} */ (await this.getJson(`${API_PREFIX}/global/specs`));
  }

  /** @returns {Promise<GlobalFsms>} */
  async globalFsms() {
    return /** @type {GlobalFsms} */ (await this.getJson(`${API_PREFIX}/global/fsms`));
  }

  /**
   * @param {string} changeId
   * @returns {Promise<ChangeSpecs>}
   */
  async changeSpecs(changeId) {
    return /** @type {ChangeSpecs} */ (await this.getJson(`${API_PREFIX}/changes/${encodeURIComponent(changeId)}/specs`));
  }

  /**
   * @param {string} changeId
   * @returns {Promise<ChangeFsms>}
   */
  async changeFsms(changeId) {
    return /** @type {ChangeFsms} */ (await this.getJson(`${API_PREFIX}/changes/${encodeURIComponent(changeId)}/fsms`));
  }

  /**
   * @param {string} changeId
   * @returns {Promise<Snapshot>}
   */
  async changeSnapshot(changeId) {
    return /** @type {Snapshot} */ (await this.getJson(`${API_PREFIX}/changes/${encodeURIComponent(changeId)}/snapshot`));
  }

  /**
   * @param {string} changeId
   * @returns {Promise<Overlay|undefined>}
   */
  async changeOverlay(changeId) {
    const response = await this.fetchImpl(this.url(`${API_PREFIX}/changes/${encodeURIComponent(changeId)}/overlay`));
    if (response.status === 404) return undefined;
    const body = await responseBody(response);
    if (!response.ok) throw new ViewerApiError(response.status, errorMessage(body, response.status));
    return /** @type {Overlay} */ (body);
  }

  /** @returns {Promise<RolesPayload>} */
  async roles() {
    return /** @type {RolesPayload} */ (await this.getJson(`${API_PREFIX}/roles`));
  }

  /**
   * @param {string} role
   * @returns {Promise<RoleProfile>}
   */
  async role(role) {
    return /** @type {RoleProfile} */ (await this.getJson(`${API_PREFIX}/roles/${encodeURIComponent(role)}`));
  }

  /**
   * @param {string} role
   * @param {RoleDraft} draft
   * @returns {Promise<{ok: true, status: number, profile: RoleProfile}|{ok: false, status: number, error: string}>}
   */
  async saveRole(role, draft) {
    const response = await this.fetchImpl(this.url(`${API_PREFIX}/roles/${encodeURIComponent(role)}`), {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ permission: draft.permission, skills: draft.skills, body: draft.body }),
    });
    const body = await responseBody(response);
    if (!response.ok) return { ok: false, status: response.status, error: errorMessage(body, response.status) };
    return { ok: true, status: response.status, profile: /** @type {RoleProfile} */ (body) };
  }
}
