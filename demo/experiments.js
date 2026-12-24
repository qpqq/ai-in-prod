// Срез записи управляется кнопками в тех же местах, в которых оператор меняет живой опыт.
function recovery() {
    const live = activeLive(),
        run = runs.upload,
        job = run.job;
    const [old, newer] = DATA.crash.filter((e) => e.kind === 'ready');
    const phase = live
        ? run.error
            ? 5
            : !run.pid
              ? 0
              : job?.draft
                ? 4
                : run.killed
                  ? run.pid === run.killed
                      ? 2
                      : 3
                  : 1
        : state.kill;
    const ready = live ? run.checkpoint : phase === 1;
    const pid = live ? run.pid : phase < 3 ? old.pid : newer.pid;
    const first = live ? run.killed || pid : old.pid;
    const read = live ? job?.steps.find((s) => s.name === 'read' && s.status === 'SUCCEEDED') : ready || phase >= 2;
    const available = !!read;
    const stages = ['Start worker', 'Kill worker', 'Restart worker', 'Resuming…', 'Run again', 'Reset'];
    const copy = [
        'The worker will pause after saving the upload logs.',
        ready ? 'The log search is saved. You can stop the worker.' : 'Reading the upload logs…',
        'The next worker can resume without searching the logs again.',
        'Loading the saved evidence…',
        'The new worker reused the logs and finished the draft.',
        'Worker unavailable. Switch to Replay.',
    ][phase];
    const steps = ['Prepare', 'Decide', 'Read logs', 'Decide', 'Read metrics', 'Draft'];
    const saved = phase === 4 ? 6 : available ? 3 : 0;
    const count = live
        ? job?.steps.filter((s) => s.name === 'read' && s.result?.action === 'search_logs').length
        : DATA.crash.filter((e) => e.kind === 'tool' && e.action === 'search_logs').length;
    return (
        heading('What if the worker dies?') +
        `
      <div class="process">
       <div><small>Worker</small>
         <h2 class="${phase === 2 ? 'orange' : 'mint'}">${phase ? (phase === 2 ? 'Killed' : phase === 4 ? 'Finished' : phase === 5 ? 'Failed' : 'Running') : 'Offline'}</h2>
         <code>${phase ? `${phase >= 3 ? 'Old PID ' + first + ' / ' : ''}PID ${pid}` : 'No process yet'}</code>
       </div>
       <div class="connection ${[1, 3].includes(phase) ? 'flow' : ''}"><span>${['', 'Commit', 'SIGKILL', 'Restore', 'Saved', ''][phase]}</span></div>
       <div><small>SQLite</small><h2>${phase ? (phase === 4 ? 'Waiting for review' : available ? 'Next step queued' : 'In progress') : 'Empty queue'}</h2>
       <code>${available ? `S1 saved &nbsp; / &nbsp; ${count} log search` : 'No saved observations'}</code></div>
      </div>
      <div class="steps">${steps
          .map(
              (s, i) => `<div class="${i < saved ? 'saved' : i === saved && phase ? 'pending' : ''}">
        <i>${i < saved ? '✓' : pad(i + 1)}</i><b>${s}</b></div>`,
          )
          .join('')}</div>
      <p class="caption">${copy}</p>` +
        controls(
            (phase === 1 && !ready) || phase === 3
                ? ''
                : button('operate', stages[phase], phase === 1 ? 'danger' : 'primary'),
        )
    );
}

function delivery() {
    const live = activeLive(),
        run = runs.upload;
    const ready = live ? run.job?.status === 'WAITING_EVENT' && !run.active : true;
    const posts = live ? run.posts || [] : DATA.delivery.posts.slice(0, state.post);
    const n = posts.length;
    const done = live ? run.job?.status === 'SUCCEEDED' : n === 2;
    const incidents = live ? run.incidents || [] : n ? DATA.delivery.incidents : [];
    // Номер из GET у получателя нельзя выдавать за квитанцию воркера.
    const receipt = live ? run.job?.incident_id : done ? posts.at(-1).incident_id : null;
    const job = live ? run.job?.status : done ? 'SUCCEEDED' : n ? 'QUEUED' : 'WAITING_EVENT';
    const local = receipt != null ? `Incident #${receipt}` : 'No receipt';
    const remote =
        incidents.length === 1
            ? `Incident #${incidents[0].incident_id}`
            : incidents.length
              ? `${incidents.length} incidents`
              : 'No incident';
    const trace = posts
        .map(
            (post, index) => `
        <tr>
            <td>POST ${index + 1}</td>
            <td><code>${esc(post.key.slice(0, 12))}…</code></td>
            <td>${post.status === 201 ? 'Created' : 'Reused'} #${esc(post.incident_id)}</td>
            <td class="${post.dropped ? 'orange' : 'mint'}">${post.dropped ? 'Connection closed' : 'HTTP ' + esc(post.status)}</td>
        </tr>`,
        )
        .join('');
    const busy = live && (run.active || run.retryIn > 0);
    // При открытии журнала воркер может ещё ждать сигнала или замены.
    const needsResume =
        live && !run.error && !ready && !n && !done && (run.checkpoint || (run.killed && !run.active));
    const action =
        run.error && live
            ? 'Reset'
            : busy
              ? ''
              : done
                ? 'Run again'
                : n
                  ? 'Retry delivery'
                  : ready
                    ? 'Approve and send'
                    : 'Prepare draft';
    return (
        heading('What if the connection drops after commit?') +
        `
        <div class="receipts">
          <section><small>Worker · ${esc(job || 'Preparing')}</small>
            <h2 class="${receipt != null ? 'mint' : n ? 'orange' : ''}">${esc(local)}</h2></section>
          <section><small>Status service · ${incidents.length} stored</small>
            <h2 class="${incidents.length === 1 ? 'mint' : ''}">${esc(remote)}</h2></section>
        </div>
        ${
            n
                ? `<table class="deliveries">
            <thead><tr><th>Attempt</th><th>Idempotency key</th><th>Status service</th><th>Worker saw</th></tr></thead>
            <tbody>${trace}</tbody>
        </table>`
                : `<section class="injection"><small class="orange">Fault injection</small>
            <p>Close the first connection after saving the incident, before sending HTTP 201.</p>
        </section>`
        }` +
        controls(
            needsResume
                ? button('resume-worker', 'Resume worker demo', 'primary')
                : action
                  ? button('deliver', action, 'primary')
                  : '<i class="spinner"></i>',
            needsResume
                ? 'Finish the recovery first.'
                : live && run.error
                  ? 'Delivery unavailable. Switch to Replay.'
                  : busy
                    ? 'Working…'
                    : '',
        )
    );
}

const colors = ['#ff8059', '#87d9ff', '#cded78'];
const policies = ['fifo', 'round-robin'];
const lineX = (t) => 44 + (565 * t) / 48;
function plot(policy, t) {
    const { series } = DATA.load[policy];
    const x = lineX(t);
    const lines = Object.values(series).map((vals, i) => {
        const points = vals.map((v, k) => `${lineX(((k + 0.5) * 48) / vals.length)},${162 - v * 13}`).join(' ');
        return `<polyline fill="none" stroke="${colors[i]}" stroke-width="3.7" points="${points}"/>`;
    });
    return `<svg class="plot" viewBox="0 0 640 203">
      <defs><clipPath id="clip${policy}"><rect width="${x}" height="170"/></clipPath></defs>
      ${[0, 5, 10].map((v) => `<path d="M44 ${162 - v * 13}H609" stroke="#374144"/><text x="0" y="${168 - v * 13}">${v}s</text>`).join('')}
      ${[0, 12, 24, 36, 48].map((v) => `<text x="${lineX(v)}" y="192" text-anchor="middle">${v}s</text>`).join('')}
      ${[13 + 1 / 3, 21 + 1 / 3].map((v) => `<path d="M${lineX(v)} 24V162" stroke="#b3baba" stroke-dasharray="4 5"/>`).join('')}
      <text x="${lineX(17.33)}" y="18" text-anchor="middle">Burst</text>
      <g clip-path="url(#clip${policy})">${lines.join('')}</g>
      <path d="M${x} 23V162" stroke="#f8f6e5" opacity=".6"/></svg>`;
}

function loadRow(policy, t) {
    const title = policy === 'fifo' ? 'FIFO' : 'Round-robin';
    if (state.curves) return `<section><h2>${title}</h2>${plot(policy, t)}</section>`;
    const f = DATA.load[policy].frames[Math.round(t * 10)];
    const blocks = (counts, labels) =>
        counts
            .map(
                (n, k) =>
                    `<i style="--team:${colors[k]}">${(labels ? `<b>${'ABC'[k]}</b>` : '<b></b>').repeat(n)}</i>`,
            )
            .join('');
    return `<div class="loadrow"><section><h2>${title}</h2>
        <div class="tracks"><div class="queue">${blocks(f.slice(0, 3), false)}</div>
        <div class="slots">${blocks(f.slice(3, 6), true)}</div></div>
        <div class="qfoot">${f
            .slice(0, 3)
            .map((v, i) => `<b style="color:${colors[i]}">${'ABC'[i]} &nbsp;${v}</b>`)
            .join('')}
        </div></section></div>`;
}

function traffic() {
    const t = state.time;
    return (
        heading('Who waits when the queue fills?') +
        `
      <div class="legend">${state.curves ? 'Mean time to publication · Four runs per policy' : 'Queued steps by team · 2× speed'}<span>${state.curves ? colors.map((c, i) => `<b style="color:${c}">Team ${'ABC'[i]}</b>`).join('') : 'Worker slots'}</span></div>
      <div id="rows" class="${state.curves ? 'curves' : ''}">${policies.map((p) => loadRow(p, t)).join('')}</div>
      <div class="scrub"><button data-cmd="play" class="primary">${state.play ? 'Pause' : t >= 48 ? 'Replay' : 'Play'}</button>
      ${button('peak', 'Peak')}${button('curves', state.curves ? 'Queues' : 'Latency')}${button('summary', 'Compare means')}
      <input type="range" min="0" max="48" step="0.1" value="${t}" aria-label="Time in seconds" id="range"><code id="clock">${t.toFixed(1)} s</code></div>
      ${
          state.summary
              ? `<div class="comparison"><small>Burst arrivals / Mean time to publication</small>
      <table><tr><th>Team</th><th>FIFO</th><th>Round-robin</th></tr>
      <tr><td>B and C</td><td>4.54 s</td><td class="mint">0.47 s</td></tr>
      <tr><td>A</td><td>4.88 s</td><td class="orange">7.49 s</td></tr></table>
      <p>Round-robin admitted 19 fewer jobs across four runs.</p>${button('summary', 'Back to replay')}</div>`
              : ''
      }`
    );
}
