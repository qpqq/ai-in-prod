// Публичная и техническая части одного решения остаются разделены и в интерфейсе.
function evidence(item) {
    const { action, data } = item;
    if (action === 'draft') {
        // Текст, который инженер разрешает отправить, всегда находится над длинной гипотезой.
        const sources = item.draft.sources?.join(', ');
        return `<p class="notice-preview"><b>${esc(item.notice.title)}</b> · ${esc(item.notice.message)}</p>
          <small>Engineering draft${sources ? ' · ' + esc(sources) : ''}</small>
          <div class="copy">${esc(item.draft.hypothesis)}</div>`;
    }
    if (!data || !Object.keys(data).length) return '<p>No observations matched this request.</p>';
    if (action === 'search_logs') {
        const trace = data.samples?.[0]?.entry || '';
        return `<h2>${data.matches} matches</h2><p>First match at ${esc(data.first_seen?.slice(11, 19))} UTC</p>
        <pre>${esc(trace.split('\n').slice(-2).join('\n'))}</pre>`;
    }
    if (action === 'list_metrics') return `<pre>${esc(data.names.join('\n'))}</pre>`;
    if (action === 'list_deployments')
        return data.releases
            .map(
                (r) => `<h2>${esc(r.revision)}</h2>
      <p>${esc(r.environment)} / ${esc(r.status)} / ${esc(r.replicas)} replicas</p>
      <pre>Previous revision   ${esc(r.previous_revision)}\nFinished            ${esc(r.finished_at.slice(11, 19))} UTC</pre>`,
            )
            .join('');
    if (action === 'diff_config')
        return `<pre>${data.diff
            .split('\n')
            .filter((l) => l.match(/^[+-][^+-]/))
            .map((l) => `<span class="${l[0] === '+' ? 'mint' : 'orange'}">${esc(l)}</span>`)
            .join('\n')}</pre>`;
    if (action === 'query_metrics')
        return Object.entries(data.series)
            .map(([name, s]) => {
                const vals = s.values.map((v) => +v[1]),
                    min = Math.min(...vals),
                    max = Math.max(...vals);
                const points = vals
                    .map(
                        (v, i) =>
                            `${(i * 320) / Math.max(1, vals.length - 1)},${49 - (44 * (v - min)) / (max - min || 1)}`,
                    )
                    .join(' ');
                return `<div class="spark"><code>${esc(name)}</code><div>${vals[0]}</div>
          <svg viewBox="0 0 320 54" preserveAspectRatio="none"><polyline points="${points}"/></svg><b>${vals.at(-1)}</b></div>`;
            })
            .join('');
    return `<pre>${esc(JSON.stringify(data, null, 2))}</pre>`;
}

function decisions(job) {
    const items = [];
    for (const step of job?.steps || []) {
        if (step.status !== 'SUCCEEDED') continue;
        if (step.name === 'investigate') items.push({ ...step.result, step: step.step_id });
        if (step.name === 'read' && items.length) Object.assign(items.at(-1), step.result);
    }
    return items;
}

// При выборе записи используем только её данные, даже если на фоне меняется живая заявка.
function paymentView() {
    const live = activeLive();
    const display = paymentDisplay();
    const run = live ? runs.payment : null;
    const job = live ? run.job : DATA.payment;
    const items = decisions(job);
    const count = Math.min(display.visible, items.length);
    const index = display.inspect ?? count - 1;
    const item = items[index];
    const draftReady = !!job?.draft && count === items.length;
    const started = live ? !!(run.pid || run.error) : display.started;
    const incident = live ? run.incidents?.[0] : display.review === 'published' ? DATA.paymentIncident : null;
    const rejected = live ? job?.status === 'REJECTED' : display.review === 'rejected';
    const sending =
        !incident &&
        !run?.error &&
        (display.review === 'sending' || (job?.steps.at(-1)?.name === 'publish' && live));
    const running = live ? run.active : started && count < items.length;

    // Время до черновика не включает размышления инженера и последующий HTTP-запрос.
    const end = job?.steps.findLast((s) => s.name !== 'publish' && s.finished_at)?.finished_at;
    const duration = end ? (end - job.created_at).toFixed(1) + ' s' : '…';
    return {
        live,
        display,
        run,
        job,
        items,
        count,
        index,
        item,
        started,
        incident,
        rejected,
        sending,
        running,
        draftReady,
        duration,
    };
}

function paymentInfo(v) {
    if (v.incident) return 'Notice published';
    if (v.rejected) return 'Draft rejected · No publication';
    if (v.job?.status === 'TIMED_OUT') return 'Review deadline passed';
    if (v.run?.error) return 'Live run unavailable';
    if (v.sending) return 'Sending notice…';
    if (v.display.pause && !v.draftReady) return 'Display paused';
    if (v.draftReady) return 'Draft ready for review';
    if (v.running && v.job?.steps.at(-1)?.name === 'investigate' && v.live)
        return `DeepSeek request ${v.items.length + 1}`;
    return v.running ? 'Reading evidence' : '';
}

function agentPanel(v) {
    const { items, count, index, item } = v;
    const list = items
        .slice(0, count)
        .map((it, k) =>
            button(
                'item-' + k,
                `<i>${pad(k + 1)}</i>${names[it.action] || esc(it.action)}<code>${esc(it.id || '')}</code>`,
                k === index ? 'selected' : '',
            ),
        )
        .join('');
    const initial = `<div class="inputs"><h2>Payment service</h2>
      <p>34% of requests return HTTP 500.</p>
      <small>Available evidence</small>
      <p>Replica logs, Prometheus metrics<br>and deployment history</p></div>`;
    const detail = item
        ? `<small class="mint">${item.action === 'draft' ? 'Customer notice' : esc(item.action)}</small>
        ${item.action === 'draft' || item.data ? evidence(item) : '<p>Waiting for the tool result…</p>'}
        <details><summary>Inspect request and response</summary><pre>${esc(JSON.stringify(item, null, 2))}</pre></details>`
        : `<small class="orange">Critical alert · 03:14 UTC</small>${initial}`;
    return `<div class="split investigation">
        <section><small>Worker activity</small>
        <div class="choices">${list || '<div class="empty">No decisions yet</div>'}</div>
        <div class="runline ${v.rejected || v.run?.error ? 'orange' : ''}">${v.running && !v.display.pause ? '<i class="spinner"></i>' : ''}${paymentInfo(v)}</div></section>
        <article class="evidence" data-index="${index}">${detail}</article>
      </div>`;
}

// Одна и та же формулировка видна до клика и сохраняется в квитанции инженера.
const rejectionReason = 'Customer impact needs verification.';

function paymentControls(v) {
    const { display, live, started, incident, rejected, sending, draftReady, running } = v;
    const reset = button('again', 'Reset');
    const time = `${live ? 'Worker time' : 'Recorded time to draft'}  ${v.duration}`;
    if (!started)
        return controls(
            button('start', live ? 'Start live investigation' : 'Play investigation', 'primary'),
            live ? 'Live API · Generated telemetry' : 'Recorded API run · Generated telemetry',
        );
    if (v.run?.error) return controls(button('fallback', 'Switch to replay', 'primary') + reset, paymentInfo(v));
    if (sending) return controls('<i class="spinner"></i>Sending to the status service…');
    if (rejected || incident) {
        const reason = v.job?.events?.find((e) => e.type === 'reject')?.payload.reason || rejectionReason;
        if (rejected && display.tab === 'status') return controls(reset, 'No publication');
        return controls(reset, rejected ? 'Rejected · ' + esc(reason) : 'Published · 1 incident');
    }
    if (draftReady && !running) {
        if (display.tab === 'status' || v.item?.action !== 'draft')
            return controls(button('draft', 'Review draft', 'primary') + reset, time);
        const reject = button('reject', `Reject <span>${rejectionReason}</span>`, 'reject-choice');
        return controls(button('approve', 'Approve & publish', 'primary') + reject + reset, time);
    }
    const playback =
        running || v.count < v.items.length
            ? button('pace', display.pause ? 'Resume display' : 'Pause display') +
              button('jump', 'Show available steps')
            : '';
    return controls(playback + reset, time);
}

function investigation() {
    const v = paymentView();
    const status = v.display.tab === 'status';
    return (
        `<div class="payment-title">${heading('Why are payments failing?')}
      <nav class="tabs">${button('agent', 'Agent', status ? '' : 'chosen')}${button('status', 'Status page', status ? 'chosen' : '')}</nav>
      </div>` +
        (status ? statusPage('Payments', v.incident) : agentPanel(v)) +
        paymentControls(v)
    );
}

// Запись показывает подтверждённый текст из опыта. Выбор отказа в Replay остаётся локальной веткой.
async function reviewPayment(approve) {
    const display = paymentDisplay();
    const live = activeLive();
    if (live && busy.has('payment')) return;
    if (approve) {
        display.tab = 'status';
        display.review = 'sending';
        display.animate = true;
    }
    render();
    if (live) {
        const payload = { approval_id: runs.payment.job.approval_id };
        if (!approve) payload.reason = rejectionReason;
        await request('payment', approve ? 'approve' : 'reject', payload);
        return;
    }
    if (approve) await new Promise((resolve) => setTimeout(resolve, 750));
    display.review = approve ? 'published' : 'rejected';
    if (currentView() === investigation && paymentDisplay() === display) render();
}
