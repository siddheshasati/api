// Calls to the console API (console_api/app.py). Relative addresses, so the app works wherever it is served.
// Every change sends X-DataSense-Console: 1 (a page on another site cannot), and the session travels in an
// HttpOnly cookie the page never sees.
const BASE = "api/v1";

export class ApiError extends Error {
  constructor(status, code, message) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

let onSignedOut = () => {};
let onMustChange = () => {};
export function onSession(signedOut, mustChange) {
  onSignedOut = signedOut;
  onMustChange = mustChange;
}

export async function api(path, { method = "GET", body, signal } = {}) {
  const headers = { Accept: "application/json" };
  if (method !== "GET") headers["X-DataSense-Console"] = "1";
  if (body !== undefined) headers["Content-Type"] = "application/json";
  let res;
  try {
    res = await fetch(`${BASE}${path}`, {
      method, headers, body: body === undefined ? undefined : JSON.stringify(body), credentials: "same-origin", signal,
    });
  } catch (e) {
    if (e.name === "AbortError") throw e;
    throw new ApiError(0, "offline", "The console cannot be reached. Is it still running?");
  }
  let data = null;
  try {
    data = await res.json();
  } catch {
    data = null;
  }
  if (!res.ok) {
    const err = (data && data.error) || {};
    const e = new ApiError(res.status, err.code || "error", err.message || `Something went wrong (${res.status}).`);
    if (res.status === 401 && path !== "/login") onSignedOut();
    if (res.status === 403 && e.code === "must_change") onMustChange();
    throw e;
  }
  return data;
}

export const get = (path, opts) => api(path, opts);
export const post = (path, body = {}) => api(path, { method: "POST", body });
export const fileUrl = (path) => `${BASE}${path}`;

export function qs(params) {
  const p = new URLSearchParams();
  Object.entries(params).forEach(([k, v]) => {
    if (v === undefined || v === null || v === "" || v === false) return;
    if (Array.isArray(v)) v.forEach((x) => p.append(k, x));
    else p.append(k, v);
  });
  const s = p.toString();
  return s ? `?${s}` : "";
}
