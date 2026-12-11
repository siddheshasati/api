// Open a page of the app: #/<page>[/<arg>].
export function go(page, arg) {
  window.location.hash = `#/${page}${arg ? `/${encodeURIComponent(arg)}` : ""}`;
}
