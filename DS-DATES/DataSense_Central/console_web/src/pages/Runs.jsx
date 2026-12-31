// Runs: the latest day's numbers, starting a run or a backfill (owners), the job's live log, the history.
import { useEffect, useState } from "react";
import { get, post, qs } from "../api.js";
import { Empty, ErrorNote, Hero, Kpi, Loading, Table, useLoad } from "../ui.jsx";

const STATE = { none: "No job yet", running: "Running", finished: "Finished", failed: "Failed", stopped: "Stopped" };

function Start({ title, children, label, disabled, onStart, why }) {
  const [sure, setSure] = useState(false);
  return (
    <div className="panel">
      <h3>{title}</h3>
      {children}
      {!sure ? (
        <div><button className="btn primary" disabled={disabled} onClick={() => setSure(true)} title={why}>{label}</button></div>
      ) : (
        <div className="confirm" role="group" aria-label="Confirm">
          <span className="small">Start it now?</span>
          <button className="btn primary" onClick={() => { setSure(false); onStart(); }}>Yes, start</button>
          <button className="btn quiet" onClick={() => setSure(false)}>Cancel</button>
        </div>
      )}
    </div>
  );
}

function Job({ job }) {
  if (!job || job.state === "none") return <Empty>No run started from the console yet.</Empty>;
  return (
    <div>
      <div className="row" style={{ alignItems: "center" }}>
        <b>{job.label}</b>
        <span className={`state ${job.state}`}>{STATE[job.state] || job.state}</span>
        <span className="muted small">
          started {String(job.started || "").replace("T", " ").slice(0, 19)}{job.by ? ` by ${job.by}` : ""}
          {job.finished ? `, ended ${String(job.finished).replace("T", " ").slice(0, 19)}` : ""}
        </span>
      </div>
      <pre className="log" aria-live="polite">{job.log || "(no output yet)"}</pre>
    </div>
  );
}

export default function Runs({ me, ds, dsTitle }) {
  const [asOf, setAsOf] = useState("");
  const page = useLoad(`/ds/${encodeURIComponent(ds)}/runs${qs({ as_of: asOf })}`);
  const info = useLoad(`/ds/${encodeURIComponent(ds)}/info`);
  const acts = useLoad("/activity?limit=50");
  const [job, setJob] = useState(null);
  const [err, setErr] = useState(null);
  const latest = info.data?.latest || "";
  const [one, setOne] = useState("");
  const [from, setFrom] = useState("");
  const [to, setTo] = useState("");
  // DS-DATES: no run date after the last date in the data (it would compare days with no data and show false drops)
  const dataLast = page.data?.data_last_date || "";
  const after = (d) => !!(d && dataLast && d > dataLast);
  useEffect(() => {
    if (latest) {
      setOne((v) => v || latest);
      setFrom((v) => v || latest);
      setTo((v) => v || latest);
    }
  }, [latest]);
  useEffect(() => { if (page.data) setJob(page.data.job); }, [page.data]);

  // while a job runs, follow it every 2 seconds; when it ends, show the new numbers
  const running = job?.state === "running";
  useEffect(() => {
    if (!running) return undefined;
    const t = setInterval(async () => {
      try {
        const j = await get(`/ds/${encodeURIComponent(ds)}/job`);
        setJob(j);
        if (j.state !== "running") {
          page.reload(true);
          info.reload(true);
          acts.reload(true);
        }
      } catch { /* shown on the next try */ }
    }, 2000);
    return () => clearInterval(t);
  }, [running, ds]); // eslint-disable-line react-hooks/exhaustive-deps

  const start = async (path, body) => {
    setErr(null);
    try {
      setJob(await post(`/ds/${encodeURIComponent(ds)}/${path}`, body));
      acts.reload(true);
    } catch (e) {
      setErr(e);
    }
  };

  const s = page.data?.summary;
  const blocked = !me.can_edit ? "Only an owner can start runs." : running ? "A job is running." : undefined;
  return (
    <>
      <Hero title="Runs" sub={`The insight engine's daily runs for ${dsTitle}.`}
            chips={[info.data && `config ${info.data.config_hash}`, info.data && `${info.data.engine} store`]} />
      <ErrorNote error={page.error || info.error} />
      {info.data && !info.data.store_ready && <div className="note">{info.data.store_message}</div>}

      {s?.as_of && (
        <>
          <div className="row" style={{ marginBottom: 12 }}>
            <label className="field" style={{ maxWidth: 220 }}><span>Numbers for</span>
              <select value={asOf || s.as_of} onChange={(e) => setAsOf(e.target.value === latest ? "" : e.target.value)}>
                {(info.data?.dates || [s.as_of]).map((d) => <option key={d} value={d}>{d}</option>)}
              </select>
            </label>
          </div>
          <div className="kpis">
            <Kpi label={`Insights on ${s.as_of}`} value={s.total} />
            <Kpi label="Needing attention" value={s.bad} tone="down" />
            <Kpi label="Going well" value={s.good} tone="up" />
            <Kpi label="New that day" value={s.new} />
          </div>
        </>
      )}

      <section className="stack" style={{ marginBottom: 24 }}>
        <h2>Start a run</h2>
        {!me.can_edit && <div className="note">Your account can look, not start runs. Ask an owner.</div>}
        <div className="starts">
          <Start title="Run now" label="Run now" disabled={!!blocked} why={blocked}
                 onStart={() => start("runs", {})}>
            <span className="muted small">The latest date in the data{dataLast ? `: ${dataLast}` : ""}{latest ? ` (stored: ${latest})` : ""}.</span>
          </Start>
          <Start title="One date" label="Run for this date" disabled={!!blocked || !one || after(one)}
                 why={blocked || (after(one) ? `The data ends on ${dataLast}: choose a date up to it.` : "")}
                 onStart={() => start("runs", { as_of: one })}>
            <label className="field"><span>Date</span>
              <input type="date" value={one} max={dataLast || undefined} onChange={(e) => setOne(e.target.value)} /></label>
            {dataLast && <span className="muted small">Up to {dataLast}, the last date in the data.</span>}
          </Start>
          <Start title="Backfill" label="Backfill" disabled={!!blocked || !from || !to || after(to)}
                 why={blocked || (after(to) ? `The data ends on ${dataLast}: end the backfill on or before it.` : "")}
                 onStart={() => start("backfill", { date_from: from, date_to: to })}>
            <div className="row">
              <label className="field grow"><span>From</span>
                <input type="date" value={from} max={dataLast || undefined} onChange={(e) => setFrom(e.target.value)} /></label>
              <label className="field grow"><span>To</span>
                <input type="date" value={to} max={dataLast || undefined} onChange={(e) => setTo(e.target.value)} /></label>
            </div>
          </Start>
        </div>
        <ErrorNote error={err} />
        <section className="panel">
          <h2>Console job</h2>
          <Job job={job} />
        </section>
      </section>

      {page.loading && !page.data ? <Loading /> : page.data && (
        <section className="stack">
          <h2>History</h2>
          <Table t={page.data.history} max={360} empty="No runs stored yet." />
          {s?.as_of && (
            <div className="grid2">
              <Table t={s.by_insight} title={`By rule (${s.as_of})`} max={360} />
              <Table t={s.by_entity_type} title={`By entity type (${s.as_of})`} max={360} />
            </div>
          )}
        </section>
      )}

      <section className="stack" style={{ marginTop: 24 }}>
        <h2>Console activity</h2>
        {acts.data && (
          <Table t={{ columns: ["at", "user", "action", "dataset", "detail"],
                      rows: acts.data.rows.map((a) => [String(a.at).replace("T", " "), a.user, a.action, a.dataset, a.detail]) }}
                 max={300} empty="Nothing yet." />
        )}
      </section>
    </>
  );
}
