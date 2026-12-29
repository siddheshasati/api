// The DataSense Central console: sign in with a named account, pick a dataset, then the pages.
// Addresses are #/<dataset>/<page>[/<item>], so a link opens the same dataset, page and insight.
import { StrictMode, useCallback, useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import { ApiError, get, onSession, post } from "./api.js";
import { ErrorNote, Loading } from "./ui.jsx";
import { go } from "./nav.js";
import BinaryField from "./BinaryField.jsx";
import Runs from "./pages/Runs.jsx";
import Insights from "./pages/Insights.jsx";
import Entities from "./pages/Entities.jsx";
import Scorecards from "./pages/Scorecards.jsx";
import Query from "./pages/Query.jsx";
import Config from "./pages/Config.jsx";
import RuleLab from "./pages/RuleLab.jsx";
import DataModel from "./pages/DataModel.jsx";
import Account, { PasswordForm } from "./pages/Account.jsx";

const PAGES = [
  { id: "runs", title: "Runs", page: Runs },
  { id: "insights", title: "Insights", page: Insights },
  { id: "entities", title: "Entities", page: Entities },
  { id: "scorecards", title: "Scorecards", page: Scorecards },
  { id: "query", title: "Query", page: Query },
  { id: "config", title: "Configuration", page: Config },
  { id: "datamodel", title: "Data model", page: DataModel },
  { id: "rules", title: "Rule lab", page: RuleLab },
  { id: "account", title: "My account", page: Account },
];

function route() {
  const [ds, page, ...rest] = window.location.hash.replace(/^#\/?/, "").split("/");
  return { ds: decodeURIComponent(ds || ""), page: page || "", arg: decodeURIComponent(rest.join("/")) };
}

function SignIn({ onDone }) {
  const [u, setU] = useState("");
  const [p, setP] = useState("");
  const [err, setErr] = useState(null);
  const [busy, setBusy] = useState(false);
  const side = useRef(null);
  const submit = async (e) => {
    e.preventDefault();
    setBusy(true);
    setErr(null);
    try {
      await post("/login", { username: u.trim(), password: p });
      setP("");
      onDone();
    } catch (x) {
      setErr(x);
    } finally {
      setBusy(false);
    }
  };
  return (
    <main className="login split">
      <section className="brandside" ref={side}>
        <BinaryField hostRef={side} />
        <div className="brandtext">
          <div className="name">DataSense Central</div>
          <p className="tag">Run, check and tune the insight engine.</p>
        </div>
      </section>
      <section className="formside">
        <div className="box">
          <h1>Sign in</h1>
          <div className="muted">Use your console account. An owner makes one with python -m console_api add-user.</div>
          <form onSubmit={submit}>
            <label className="field"><span>Username</span>
              <input type="text" autoComplete="username" value={u} onChange={(e) => setU(e.target.value)} required autoFocus />
            </label>
            <label className="field"><span>Password</span>
              <input type="password" autoComplete="current-password" value={p} onChange={(e) => setP(e.target.value)} required />
            </label>
            <ErrorNote error={err} />
            <button className="btn primary" disabled={busy}>{busy ? "Signing in" : "Sign in"}</button>
          </form>
        </div>
      </section>
    </main>
  );
}

function MustChange({ onDone, onSignOut }) {
  return (
    <main className="login">
      <div className="box panel">
        <div className="brand">DataSense Central</div>
        <p className="muted">Choose a new password before you continue. The one you used was set for you.</p>
        <PasswordForm onDone={onDone} />
        <button className="btn quiet" onClick={onSignOut} style={{ marginTop: 10 }}>Sign out</button>
      </div>
    </main>
  );
}

function App() {
  const [me, setMe] = useState(undefined);       // undefined: checking; null: signed out
  const [err, setErr] = useState(null);
  const [r, setRoute] = useState(route());
  const [menu, setMenu] = useState(false);

  const loadMe = useCallback(async () => {
    try {
      setMe(await get("/me"));
      setErr(null);
    } catch (e) {
      if (e instanceof ApiError && e.status === 401) setMe(null);
      else setErr(e);
    }
  }, []);

  useEffect(() => {
    onSession(() => setMe(null), () => setMe((m) => (m ? { ...m, must_change: true } : m)));
    loadMe();
    const f = () => {
      setRoute(route());
      setMenu(false);
    };
    window.addEventListener("hashchange", f);
    return () => window.removeEventListener("hashchange", f);
  }, [loadMe]);

  const signOut = async () => {
    try {
      await post("/logout");
    } catch { /* already signed out */ }
    setMe(null);
  };

  if (me === undefined) return <main className="login">{err ? <ErrorNote error={err} /> : <Loading />}</main>;
  if (me === null) return <SignIn onDone={loadMe} />;
  if (me.must_change) return <MustChange onDone={loadMe} onSignOut={signOut} />;
  if (!me.datasets.length) {
    return <main className="login"><div className="box panel">No dataset is set up: DataSense_Central/workspaces/&lt;name&gt;/config is missing.</div></main>;
  }

  const ids = me.datasets.map((d) => d.id);
  const ds = ids.includes(r.ds) ? r.ds : (me.default || ids[0]);
  const entry = PAGES.find((p) => p.id === r.page) || PAGES[0];
  const Page = entry.page;
  const title = me.datasets.find((d) => d.id === ds)?.title || ds;
  document.title = `${entry.title} · ${title} · DataSense Central`;
  return (
    <div className="shell">
      <aside className={`side ${menu ? "open" : ""}`} aria-label="Navigation">
        <div className="brand">DataSense Central</div>
        <label className="ds-switch">
          <span>Dataset</span>
          <select value={ds} onChange={(e) => go(e.target.value, entry.id)}>
            {me.datasets.map((d) => <option key={d.id} value={d.id}>{d.title}</option>)}
          </select>
        </label>
        <nav className="nav">
          {PAGES.map((p) => (
            <a key={p.id} href={`#/${encodeURIComponent(ds)}/${p.id}`} aria-current={p.id === entry.id ? "page" : undefined}>{p.title}</a>
          ))}
        </nav>
        <div className="foot small">
          <div><b>{me.name}</b> <span className="role">{me.role}</span></div>
          {!me.can_edit && <span className="muted">You can look, query and preview rules. Runs and changing rules need an owner.</span>}
          <button className="btn" onClick={signOut}>Sign out</button>
        </div>
      </aside>
      <div className="main">
        <div className="topbar">
          <button className="btn" onClick={() => setMenu(!menu)} aria-expanded={menu}>Menu</button>
          <b>DataSense Central</b>
        </div>
        <main className="page" key={`${ds}/${entry.id}`}>
          <Page me={me} ds={ds} dsTitle={title} arg={r.arg} reloadMe={loadMe} />
        </main>
      </div>
    </div>
  );
}

createRoot(document.getElementById("root")).render(<StrictMode><App /></StrictMode>);
