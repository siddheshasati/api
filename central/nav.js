// Moving between pages: #/<dataset>/<page>[/<item>].
export function go(ds, page, arg) {
  window.location.hash = `#/${encodeURIComponent(ds)}/${page}${arg ? `/${encodeURIComponent(arg)}` : ""}`;
}
