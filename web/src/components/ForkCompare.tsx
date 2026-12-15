import { elapsedSeconds } from "../format";
import type { ForkView, SimRun } from "../types";

function PolicyColumn({ title, run }: { title: string; run: SimRun }) {
  return (
    <div className="policy">
      <h3>{title}</h3>
      <p>
        Elapsed <span className="mono">{elapsedSeconds(run.elapsed_ms)}</span>
      </p>
      <p>
        Attempts <span className="mono">{run.attempts}</span>
      </p>
      <div className="schedule-wrap">
        <table className="schedule">
          <thead>
            <tr>
              <th>attempt</th>
              <th>start_ms</th>
              <th>outcome</th>
              <th>backoff_ms</th>
            </tr>
          </thead>
          <tbody>
            {run.schedule.map((row) => (
              <tr key={row.number}>
                <td>{row.number}</td>
                <td>{row.start_ms}</td>
                <td>{row.outcome}</td>
                <td>{row.backoff_ms}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

export default function ForkCompare({ fork, note }: { fork: ForkView | null; note: string }) {
  const prefix = fork ? [...fork.prefix].sort((a, b) => a.seq - b.seq) : [];
  return (
    <section className="panel fork">
      <header className="fork-head">
        <h2>Retry comparison</h2>
        <span className="pill">Simulated</span>
      </header>
      <p className="disclaimer">This comparison does not schedule work or write files.</p>
      {note && <p className="note">{note}</p>}
      {fork && (
        <div className="comparison">
          <div className="prefix">
            <h3>Shared prefix through {fork.after_seq}</h3>
            <p className="muted mono">
              {fork.step} · seed {fork.seed}
            </p>
            <ol>
              {prefix.map((event) => (
                <li key={event.seq}>
                  <span className="mono">{event.seq}</span> {event.type}
                  {event.step ? ` · ${event.step}` : ""}
                </li>
              ))}
            </ol>
          </div>
          <div className="policies">
            <PolicyColumn title="Fixed" run={fork.fixed} />
            <PolicyColumn title="Exponential" run={fork.exponential} />
          </div>
        </div>
      )}
    </section>
  );
}
