// Data model (DS-LINKS): how the dataset's tables link, why a link is not made, a check of any proposed link, and
// relationships.yaml: the main fact, links and reporting line a person decides, which the setup assistant then uses
// as given. Everyone can look and check; an owner saves the file and drafts a configuration with it. Nothing here
// changes the configuration in use: a draft goes to <workspace>_draft.
import { useEffect, useMemo, useState } from "react";
import { get, post } from "../api.js";
import YamlEditor from "../YamlEditor.jsx";
import { Empty, ErrorNote, Hero, Loading, useLoad } from "../ui.jsx";

const pct = (x) => (x == null ? "" : `${(x * 100).toFixed(1)}%`);
const q = (s) => (/^[A-Za-z0-9_.\-]+$/.test(String(s)) ? String(s) : JSON.stringify(String(s)));
const HEADER = "# What the setup assistant must use instead of guessing (python -m dsc onboard reads this file).\n"
  + "# Every link: child_table.column: master_table.column. The master column becomes the master's key, so it must\n"
  + "# be filled on every row and unique. Column names may differ; the codes must be the same.\n";

function toYaml(f) {
  const map = (name, m) => {
    const ks = Object.keys(m || {});
    return ks.length ? [`${name}:`, ...ks.map((k) => `  ${q(k)}: ${q(m[k])}`)] : [`${name}: {}`];
  };
  const out = [HEADER, `main: ${f.main ? q(f.main) : ""}`, ...map("links", f.links), ...map("reporting_line", f.reporting_line)];
  out.push(...(f.not_links?.length ? ["not_links:", ...f.not_links.map((x) => `  - ${q(x)}`)] : ["not_links: []"]));
  out.push(`guess_others: ${f.guess_others === false ? "false" : "true"}`);
  if (f.min_match) out.push(`min_match: ${f.min_match}`);
  return out.join("\n") + "\n";
}

function formOf(doc) {
  return { main: doc?.main || "", links: { ...(doc?.links || {}) }, reporting_line: { ...(doc?.reporting_line || {}) },
           not_links: [...(doc?.not_links || [])], guess_others: doc?.guess_others !== false, min_match: doc?.min_match || "" };
}

export default function DataModel({ me, ds, dsTitle }) {
  const enc = encodeURIComponent(ds);
  const page = useLoad(`/ds/${enc}/datamodel`);
  const [tried, setTried] = useState(null);
  const [form, setForm] = useState(null);
  const [err, setErr] = useState(null);
  const [note, setNote] = useState("");
  const [busy, setBusy] = useState("");
  const m = tried || page.data;
  useEffect(() => { if (page.data && !form) setForm(formOf(page.data.relationships.doc)); }, [page.data, form]);
  const text = useMemo(() => (form ? toYaml(form) : ""), [form]);
  const columns = useMemo(() => (m ? m.tables.flatMap((t) => t.columns.map((c) => `${t.name}.${c.name}`)) : []), [m]);

  const act = async (what, fn) => {
    setErr(null); setNote(""); setBusy(what);
    try { await fn(); } catch (e) { setErr(e); } finally { setBusy(""); }
  };
  const tryIt = () => act("try", async () => { setTried(await post(`/ds/${enc}/datamodel/try`, { text })); setNote("Tried: nothing was saved."); });
  const save = () => act("save", async () => {
    const r = await post(`/ds/${enc}/datamodel/save`, { text });
    setTried(null); page.reload(true);
    setNote(`Saved ${r.saved}.${r.previous ? ` The old file is kept as ${r.previous}.` : ""}`);
  });
  const refresh = () => act("refresh", async () => { setTried(null); await get(`/ds/${enc}/datamodel?refresh=true`); page.reload(true); });
  const addLink = (child, master) => setForm((f) => {
    const nl = (f.not_links || []).filter((x) => x !== child);
    return { ...f, links: { ...f.links, [child]: master }, not_links: nl };
  });
  const dropLink = (child) => setForm((f) => { const l = { ...f.links }; delete l[child]; return { ...f, links: l }; });
  const neverLink = (child) => setForm((f) => { const l = { ...f.links }; delete l[child]; return { ...f, links: l, not_links: [...new Set([...(f.not_links || []), child])] }; });

  if (page.loading && !m) return <Loading what="Reading the tables (the first time can take a minute)" />;
  return (
    <>
      <Hero title="Data model" sub={`How ${dsTitle}'s tables link, and why a link is not made. Nothing here changes the configuration in use.`}
            chips={[m && `main fact: ${m.main || "none"}`, m && `read ${m.read_at?.replace("T", " ")}`]}>
        <button className="btn" onClick={refresh} disabled={!!busy} title="Read the gold folder again">{busy === "refresh" ? "Reading" : "Read the data again"}</button>
      </Hero>
      <ErrorNote error={page.error || err} />
      {note && <div className="ok" style={{ marginBottom: 12 }}>{note}</div>}
      {m && (
        <div className="stack">
          {m.relationships.trying && <div className="panel"><b>Showing a file you are trying, not the saved one.</b> <button className="btn" onClick={() => setTried(null)}>Back to the saved file</button></div>}
          {m.relationships.from_config && <div className="note" style={{ marginTop: 0 }}>No relationships.yaml is saved yet: the links below start from the configuration in use.</div>}
          {m.problems.length > 0 && <div className="error"><b>These declarations can't be used</b><ul className="plain-list">{m.problems.map((x) => <li key={x}>{x}</li>)}</ul></div>}
          {!m.main && m.main_problem && <div className="error"><b>No main fact:</b> {m.main_problem} Choose it below.</div>}
          <Tables m={m} />
          <Made m={m} onDrop={dropLink} canEdit={!!form} />
          <Refused m={m} onUse={addLink} onNever={neverLink} />
          <Keys m={m} />
          {m.notes.length > 0 && <div className="panel"><b>Notes on the links</b><ul className="plain-list">{m.notes.map((x) => <li key={x}>{x}</li>)}</ul></div>}
          <CheckLink ds={ds} columns={columns} onAdd={addLink} />
          {form && (
            <div className="panel">
              <div className="tbl-title">relationships.yaml</div>
              <Editor form={form} setForm={setForm} m={m} columns={columns} />
              <YamlEditor value={text} onChange={() => {}} readOnly label="relationships.yaml (written from the choices above)" rows={14} />
              <div className="row" style={{ marginTop: 8 }}>
                <button className="btn" onClick={tryIt} disabled={!!busy}>{busy === "try" ? "Trying" : "Try it (saves nothing)"}</button>
                {me.can_edit
                  ? <button className="btn primary" onClick={save} disabled={!!busy}>{busy === "save" ? "Saving" : "Save"}</button>
                  : <span className="muted small">Saving needs an owner.</span>}
                <span className="muted small">File: {m.relationships.file}{m.relationships.saved ? "" : " (not saved yet)"}</span>
              </div>
            </div>
          )}
          <Draft ds={ds} me={me} initial={page.data?.draft} saved={page.data?.relationships.saved} />
        </div>
      )}
    </>
  );
}

function Tables({ m }) {
  return (
    <div>
      <div className="tbl-title">Tables</div>
      <div className="kpis">
        {m.tables.map((t) => (
          <div className="kpi" key={t.name}>
            <div className="l">{t.role === "fact" ? (t.name === m.main ? "main fact" : "fact") : "master"}{t.sampled ? " · first 1,000,000 rows read" : ""}</div>
            <div className="v" style={{ fontSize: "1.1rem" }}>{t.name}</div>
            <div className="d">{t.rows.toLocaleString()} rows · {t.columns.length} columns</div>
            <div className={t.key || t.role === "fact" ? "r" : "r down"}>{t.role === "fact" ? (t.date ? `date: ${t.date}` : "no date") : t.key ? `key: ${t.key}` : "no key: nothing can link to it"}</div>
          </div>
        ))}
      </div>
    </div>
  );
}

function Made({ m, onDrop, canEdit }) {
  if (!m.made.length) return <Empty>No links are made.</Empty>;
  return (
    <div>
      <div className="tbl-title">Links made</div>
      <div className="tbl-wrap"><table className="tbl">
        <thead><tr><th>From</th><th>To</th><th>Codes found</th><th>How</th><th /></tr></thead>
        <tbody>{m.made.map((x) => (
          <tr key={x.from}>
            <td>{x.from}</td><td>{x.to}</td>
            <td className={x.found && x.found < 1 ? "down" : ""}>{x.reporting_line ? "reporting line" : pct(x.found)}</td>
            <td>{x.source}</td>
            <td>{canEdit && x.source !== "guessed" && !x.reporting_line && <button className="btn" onClick={() => onDrop(x.from)}>Remove</button>}</td>
          </tr>))}
        </tbody>
      </table></div>
      <div className="muted small">A code not found in its master still counts in every total; its breakdown shows blank. Add it to the master, or map it to an Unknown row.</div>
    </div>
  );
}

function Refused({ m, onUse, onNever }) {
  if (!m.refused.length) return <div className="ok">Every likely link is made.</div>;
  return (
    <div>
      <div className="tbl-title">Links not made, and why</div>
      <div className="tbl-wrap" style={{ maxHeight: 420 }}><table className="tbl">
        <thead><tr><th>From</th><th>To</th><th>Codes found</th><th>Why not</th><th /></tr></thead>
        <tbody>{m.refused.map((x) => {
          const blocked = x.reasons.some((r) => r.includes("rows are blank") || r.includes("codes repeat"));
          return (
            <tr key={x.from + x.to}>
              <td>{x.from}</td><td>{x.to}</td><td>{pct(x.found)}</td>
              <td>{x.reasons.join("; ")}</td>
              <td style={{ whiteSpace: "nowrap" }}>
                <button className="btn" disabled={blocked} title={blocked ? "Fix the master's key first" : "Add it under links"} onClick={() => onUse(x.from, x.to)}>Use</button>{" "}
                <button className="btn" onClick={() => onNever(x.from)} title="Never link this column">Never</button>
              </td>
            </tr>);
        })}</tbody>
      </table></div>
    </div>
  );
}

function Keys({ m }) {
  const none = m.keys.filter((k) => !k.key && !k.fact);
  if (!none.length) return null;
  return (
    <div className="panel">
      <b>Tables with no key: nothing can link to them</b>
      <ul className="plain-list">
        {none.map((k) => (k.near?.length
          ? k.near.map((n) => <li key={k.table + n.column}><b>{k.table}.{n.column}</b>: {n.problems.join("; ") || "unique and filled"}</li>)
          : <li key={k.table}><b>{k.table}</b>: {k.problems.join("; ")}</li>))}
      </ul>
      <div className="muted small">Blank or repeated codes are fixed in the Pipeline: make the column the table's key in schema.yaml, so those rows are rejected with the reason, or fill the codes at the source.</div>
    </div>
  );
}

function Pick({ label, value, onChange, options, placeholder }) {
  return (
    <label className="field" style={{ minWidth: 260 }}><span>{label}</span>
      <select value={value} onChange={(e) => onChange(e.target.value)}>
        <option value="">{placeholder}</option>
        {options.map((o) => <option key={o} value={o}>{o}</option>)}
      </select>
    </label>
  );
}

function CheckLink({ ds, columns, onAdd }) {
  const [child, setChild] = useState("");
  const [master, setMaster] = useState("");
  const [res, setRes] = useState(null);
  const [err, setErr] = useState(null);
  const [busy, setBusy] = useState(false);
  const check = async () => {
    setErr(null); setBusy(true);
    try { setRes(await post(`/ds/${encodeURIComponent(ds)}/datamodel/check`, { child, master })); } catch (e) { setErr(e); } finally { setBusy(false); }
  };
  return (
    <div className="panel">
      <div className="tbl-title">Check a link</div>
      <div className="row">
        <Pick label="From (table.column)" value={child} onChange={setChild} options={columns} placeholder="choose a column" />
        <Pick label="To the master (table.column)" value={master} onChange={setMaster} options={columns} placeholder="choose a column" />
        <button className="btn" disabled={!child || !master || busy} onClick={check} style={{ alignSelf: "flex-end" }}>{busy ? "Checking" : "Check"}</button>
      </div>
      <ErrorNote error={err} />
      {res && (
        <div className="stack" style={{ gap: 6, marginTop: 8 }}>
          <div className={res.ok ? "ok" : "error"}><b>{res.ok ? "This link can be used." : "This link can't be used."}</b>
            {res.codes != null && <> {res.codes.toLocaleString()} different codes; {pct(res.found)} found in the master ({pct(res.found_after_cleanup)} after clean-up); {pct(res.rows_found)} of filled rows found; {pct(res.blank)} blank; types {res.types.join(" / ")}.</>}
          </div>
          {res.problems.length > 0 && <ul className="plain-list">{res.problems.map((x) => <li key={x}>{x}</li>)}</ul>}
          {res.warnings?.length > 0 && <ul className="plain-list muted">{res.warnings.map((x) => <li key={x}>{x}</li>)}</ul>}
          {res.missing_shapes && Object.keys(res.missing_shapes).length > 0 && (
            <div className="muted small">Shapes of the codes not found (9 = digits, A = letters): {Object.entries(res.missing_shapes).map(([k, v]) => `${k} (${v})`).join(", ")}</div>)}
          {res.ok && <div><button className="btn primary" onClick={() => onAdd(res.from, res.to)}>Add this link</button></div>}
        </div>
      )}
    </div>
  );
}

function Editor({ form, setForm, m, columns }) {
  const facts = m.tables.filter((t) => t.columns.some((c) => c.kind === "date")).map((t) => t.name);
  const [rt, setRt] = useState("");
  const [rc, setRc] = useState("");
  return (
    <div className="stack" style={{ gap: 8, marginBottom: 8 }}>
      <div className="row">
        <Pick label="Main fact (its date decides 'today')" value={form.main} onChange={(v) => setForm({ ...form, main: v })} options={facts} placeholder="let the assistant choose" />
        <label className="field"><span>Guess links not listed</span>
          <select value={form.guess_others ? "yes" : "no"} onChange={(e) => setForm({ ...form, guess_others: e.target.value === "yes" })}>
            <option value="yes">yes</option><option value="no">no: only the links listed</option>
          </select>
        </label>
      </div>
      <div className="muted small">Links listed: {Object.keys(form.links).length ? Object.entries(form.links).map(([k, v]) => `${k} → ${v}`).join(" · ") : "none (use “Use” above, or Check a link, then Add)"}.
        {form.not_links.length > 0 && <> Never linked: {form.not_links.join(", ")}. <button className="btn" onClick={() => setForm({ ...form, not_links: [] })}>Clear</button></>}</div>
      <div className="row">
        <Pick label="Reporting line: the table" value={rt} onChange={setRt} options={m.tables.map((t) => t.name)} placeholder="choose a table" />
        <Pick label="its parent column (who each row reports to)" value={rc} onChange={setRc} options={columns.filter((c) => c.startsWith(`${rt}.`)).map((c) => c.slice(rt.length + 1))} placeholder="choose a column" />
        <button className="btn" disabled={!rt || !rc} style={{ alignSelf: "flex-end" }} onClick={() => setForm({ ...form, reporting_line: { ...form.reporting_line, [rt]: rc } })}>Set</button>
        {Object.keys(form.reporting_line).length > 0 && <span className="muted small" style={{ alignSelf: "flex-end" }}>{Object.entries(form.reporting_line).map(([t, c]) => `${t}.${c}`).join(", ")} <button className="btn" onClick={() => setForm({ ...form, reporting_line: {} })}>Clear</button></span>}
      </div>
    </div>
  );
}

function Draft({ ds, me, initial, saved }) {
  const enc = encodeURIComponent(ds);
  const [s, setS] = useState(initial || null);
  const [err, setErr] = useState(null);
  useEffect(() => { setS(initial || null); }, [initial]);
  useEffect(() => {
    if (s?.status !== "running") return undefined;
    const t = setInterval(() => get(`/ds/${enc}/datamodel/draft`).then(setS).catch(setErr), 2000);
    return () => clearInterval(t);
  }, [s?.status, enc]);
  const start = async () => { setErr(null); try { setS(await post(`/ds/${enc}/datamodel/draft`)); } catch (e) { setErr(e); } };
  return (
    <div className="panel">
      <div className="tbl-title">Draft a configuration with the saved links</div>
      <div className="muted small">The setup assistant runs with the saved relationships.yaml, in {s?.folder || "a separate folder"}, with a preview of the insights. The configuration in use is not changed.</div>
      <div className="row" style={{ marginTop: 8 }}>
        {me.can_edit
          ? <button className="btn primary" disabled={!saved || s?.status === "running"} onClick={start}>{s?.status === "running" ? "Drafting" : "Draft it"}</button>
          : <span className="muted small">Drafting needs an owner.</span>}
        {!saved && <span className="muted small">Save relationships.yaml first.</span>}
        {s?.status && s.status !== "none" && <span className="chip">{s.status}{s.by ? ` · ${s.by}` : ""}</span>}
      </div>
      <ErrorNote error={err} />
      {s?.log && <pre className="small" style={{ whiteSpace: "pre-wrap", maxHeight: 240, overflow: "auto" }}>{s.log}</pre>}
      {s?.review && <details><summary>The draft's REVIEW.md</summary><pre className="small" style={{ whiteSpace: "pre-wrap", maxHeight: 420, overflow: "auto" }}>{s.review}</pre></details>}
      {s?.exists && <div className="muted small" style={{ marginTop: 8 }}>When the draft is right, make it the configuration in use on the command line: <code>{s.apply}</code>. That replaces the config files (copy any tuned insights.yaml first).</div>}
    </div>
  );
}
