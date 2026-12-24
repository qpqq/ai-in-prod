// Слайды используют единый масштаб. Данные и журнал показанного опыта остаются в памяти.
const $ = (selector) => document.querySelector(selector);
const esc = (value) =>
    String(value ?? '')
        .replaceAll('&', '&amp;')
        .replaceAll('<', '&lt;')
        .replaceAll('>', '&gt;');
const pad = (n) => String(n).padStart(2, '0');
const names = {
    search_logs: 'Search logs',
    list_metrics: 'List metrics',
    query_metrics: 'Read metrics',
    list_deployments: 'List releases',
    diff_config: 'Compare revisions',
    storage_usage: 'Inspect storage',
    draft: 'Write draft',
};
const button = (cmd, label, style = '') => `<button data-cmd="${cmd}" class="${style}">${label}</button>`;
const controls = (buttons, text = '') => `<aside>${buttons}<span>${text}</span></aside>`;
const heading = (title) => `<h1>${title}</h1>`;

// Объёмная сетка служит иллюстрацией аварии. Числа рядом взяты из платёжного алерта.
function cover() {
    return `<canvas id="signal" width="1720" height="1260" aria-hidden="true"></canvas>
      <div class="intro"><small class="orange">AI in Production &amp; Modern MLOps</small>
      <h1>Incident<br>Investigator</h1>
      <p>How does an agent handle<br>worker crashes and traffic spikes?</p></div>
      <div class="alert"><small>03:14 UTC &nbsp; / &nbsp; PAYMENTS</small>
      <strong>34<span>%</span></strong><div>of payment requests fail</div></div>`;
}

function drawSignal(t) {
    const canvas = $('#signal');
    if (!canvas) return;
    const c = canvas.getContext('2d');
    c.setTransform(2, 0, 0, 2, 0, 0);
    c.clearRect(0, 0, 860, 630);
    c.lineWidth = 1.35;
    for (let i = 0; i < 66; i++) {
        c.beginPath();
        const depth = i / 65;
        for (let x = 0; x <= 900; x += 4) {
            const u = x - 476 + (depth - 0.45) * 133;
            const y =
                347 +
                235 * depth -
                x * 0.143 -
                (197 + 19 * Math.sin(depth * 8 + t)) *
                    Math.exp(-((u / 65) ** 2)) *
                    (0.58 + 0.42 * Math.cos(depth * 3.1 - 1.6)) -
                85 * Math.exp(-(((u - 139) / 52) ** 2)) * (0.89 + 0.19 * Math.sin(depth * 6 + t)) +
                Math.sin(x * 0.027 + t - depth * 5) * 13 +
                Math.sin(x * 0.08 - depth * 10 + t * 0.73) * 4;
            c.lineTo(x, y);
        }
        const ink = c.createLinearGradient(0, 0, 860, 0);
        const a = 0.27 + 0.57 * Math.sin(depth * Math.PI);
        for (const [x, col] of [
            [0, 'transparent'],
            [0.25, `rgba(255,98,57,${a * 0.65})`],
            [0.53, `rgba(255,140,83,${a})`],
            [0.75, `rgba(247,82,52,${a})`],
            [1, 'transparent'],
        ])
            ink.addColorStop(x, col);
        c.strokeStyle = ink;
        c.stroke();
    }
}

function architecture() {
    const labels = ['Accept the alert', 'Claim a step', 'Run the step', 'Save the result', 'Wait for review'];
    const copy = [
        'The CLI saves the alert and queues the first step together.',
        'The worker claims a slot and a 120-second lease.',
        'Model and tool calls run outside the transaction.',
        'One commit saves the result and queues the next step.',
        'The draft waits in SQLite. The worker slot is free.',
    ];
    const i = state.arch;
    const node = (
        x,
        y,
        w,
        title,
        sub,
        lit,
    ) => `<g class="${lit ? 'lit' : ''}"><rect x="${x}" y="${y}" width="${w}" height="95" rx="8"/>
      <text x="${x + w / 2}" y="${y + 40}">${title}</text><text class="detail" x="${x + w / 2}" y="${y + 70}">${sub}</text></g>`;
    const link = (d, lit) => `<path d="${d}" class="${lit ? 'pulse' : ''}"/>`;
    return (
        heading('Where does the investigation live?') +
        `
      <svg class="arch" viewBox="0 0 1280 344" role="img" aria-label="The CLI and workers share a SQLite queue. Workers call tools, the model and the status service.">
        ${link('M216 169H317', i === 0)}${link('M317 199H216', i === 4)}
        ${link('M576 169H692', i === 1)}${link('M692 199H576', i === 3)}
        ${link('M910 181H962V55H1016', i === 2)}${link('M910 181H1016', i === 2)}
        ${link('M910 181H962V296H1016', false)}
        ${node(0, 134, 216, 'Engineer', 'CLI', i === 0 || i === 4)}
        ${node(317, 134, 259, 'SQLite', 'Jobs and steps', i !== 2)}
        ${node(692, 134, 218, 'Worker', 'One step at a time', i > 0 && i < 4)}
        ${node(1016, 7, 262, 'DeepSeek', 'Decide', i === 2)}
        ${node(1016, 134, 262, 'Tools', 'Read snapshots', i === 2)}
        ${node(1016, 247, 262, 'Status service', 'After approval', false)}
      </svg>
      <div class="walk"><strong>${pad(i + 1)} / 05</strong><h2>${labels[i]}</h2><p>${copy[i]}</p></div>` +
        controls(button('advance', i < 4 ? 'Next step' : 'Start over', 'primary') + button('backstep', 'Back'))
    );
}

function conclusion() {
    return (
        heading('What did the experiments show?') +
        `
      <div class="results">
        <div><small>Recovery</small><strong>10.9 ms</strong><p>Median recovery between steps.<br>Mid-call recovery took 121 s.</p></div>
        <div><small>Delivery</small><strong>0 duplicates</strong><p>Five lost replies.<br>Each retry kept its incident ID.</p></div>
        <div><small>Scheduling</small><strong>0.47 s</strong><p>Mean time to publish for B and C.<br>FIFO took 4.54 s in the burst.</p></div>
      </div>
      <div class="closing"><b>Questions?</b></div>`
    );
}

// Публичная поверхность читает только запись получателя. Внутренний черновик остаётся в Agent.
function statusPage(component, incident) {
    return `<section class="public-page">
        <div class="public-heading"><strong>Service status</strong>
        <span class="${incident ? 'affected' : ''}">${esc(component)}</span></div>
        ${
            incident
                ? `<article class="published">
            <small>Investigating · Incident #${esc(incident.incident_id)}</small>
            <h2>${esc(incident.title)}</h2>
            <p>${esc(incident.message)}</p>
        </article>`
                : '<p class="no-incidents">No incidents posted.</p>'
        }
    </section>`;
}
