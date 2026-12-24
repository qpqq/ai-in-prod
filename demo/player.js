const pages = [
    { title: 'Incident Investigator', view: cover },
    { title: 'Investigation', view: investigation, scene: 'payment' },
    { title: 'Architecture', view: architecture },
    { title: 'Recovery', view: recovery, scene: 'upload' },
    { title: 'Scheduling', view: traffic },
    { title: 'Results', view: conclusion },
];
const runs = { payment: {}, upload: {} };
// Журнал доставки доступен по D на слайде восстановления. Оба режима используют одну очередь.
const liveMode = new Map([
    [investigation, DATA.deepseek],
    [recovery, DATA.online],
]);
const currentView = () => (state.delivery ? delivery : pages[state.page].view);
const activeLive = () => liveMode.get(currentView()) === true;
const state = {
    page: 0,
    arch: 0,
    time: 0,
    play: false,
    summary: false,
    curves: false,
    kill: 0,
    delivery: false,
    post: 0,
};

function newDisplay() {
    return {
        visible: 0,
        inspect: null,
        pause: false,
        expanded: false,
        scroll: 0,
        listScroll: 0,
        tab: 'agent',
        started: false,
        review: null,
        animate: false,
    };
}

// Позиция чтения и выбранный ответ принадлежат конкретному расследованию.
const displays = { live: newDisplay(), replay: newDisplay() };
const paymentDisplay = () => (activeLive() ? displays.live : displays.replay);
const replayLength = decisions(DATA.payment).length;
const revealInterval = 2600;
let shownPayment = null;

const notes = DATA.notes.trim().split(/^## /m).slice(1);
let presenter = null;
let lastTime = performance.now();

function fit() {
    $('#deck').style.transform = `scale(${Math.min(innerWidth / 1440, innerHeight / 810)})`;
}

function render() {
    const p = state.page;
    const { title, scene } = pages[p];
    const view = currentView();
    $('#brand').textContent = state.delivery ? 'Delivery' : p ? title : 'ITMO';
    $('#section').textContent = scene === 'payment' ? 'DeepSeek V4 Flash' : scene === 'upload' ? 'Simulator' : '';
    $('#mode').innerHTML = scene
        ? `<div class="switch">
        ${button('live', 'Live', activeLive() ? 'live' : '')}
        ${button('fallback', 'Replay', activeLive() ? '' : 'replay')}</div>`
        : view === traffic
          ? '<small>Simulator replay</small>'
          : '';
    if (scene && (!DATA.online || (scene === 'payment' && !DATA.deepseek))) {
        const disabled = $('#mode [data-cmd=live]');
        disabled.disabled = true;
        disabled.title = 'Run the local server with --deepseek to enable all live scenes';
    }
    const root = $('main');
    const previous = $('.evidence');
    if (previous) {
        shownPayment.expanded = !!$('details[open]');
        shownPayment.scroll = previous.scrollTop;
        shownPayment.listScroll = $('.choices').scrollTop;
        shownPayment.index = previous.dataset.index;
    }
    root.innerHTML = view();
    const panel = $('.evidence');
    if (panel) {
        shownPayment = paymentDisplay();
        // При длинной истории следуем за последним шагом, пока инженер не выбрал конкретный ответ.
        const list = $('.choices');
        list.scrollTop = shownPayment.inspect === null ? list.scrollHeight : shownPayment.listScroll;
        const selected = $('.choices .selected');
        if (selected && shownPayment.index !== panel.dataset.index) selected.scrollIntoView({ block: 'nearest' });
        if (shownPayment.index === panel.dataset.index) {
            if (shownPayment.expanded && $('details')) $('details').open = true;
            panel.scrollTop = shownPayment.scroll;
        }
    }
    if ($('.published') && paymentDisplay().animate) {
        paymentDisplay().animate = false;
        if (!matchMedia('(prefers-reduced-motion: reduce)').matches)
            $('.published').animate(
                [
                    { opacity: 0, transform: 'translateY(22px)' },
                    { opacity: 1, transform: 'translateY(0)' },
                ],
                { duration: 650, easing: 'ease-out' },
            );
    }
    $('#count').textContent = pad(p + 1) + ' / ' + pad(pages.length);
    $('#chapters').innerHTML = pages
        .map(
            ({ title }, i) =>
                `<button data-cmd="go-${i}" class="${i === p ? 'here' : i < p ? 'seen' : ''}" title="${title}" aria-label="${title}"></button>`,
        )
        .join('');
    $('#prev').disabled = p === 0;
    $('#next').disabled = p === pages.length - 1;
    if (!p) drawSignal(0);
}

function show(n) {
    if (!Number.isInteger(n) || n < 0 || n >= pages.length) n = state.page;
    if (n === state.page && $('main').firstElementChild && !state.delivery) return;
    state.page = n;
    state.delivery = false;
    location.hash = String(state.page + 1);
    render();
    showNotes();
    $('main').animate(
        [
            { opacity: 0, transform: 'translateY(8px)' },
            { opacity: 1, transform: 'none' },
        ],
        { duration: 245 },
    );
}

// Окно для ведущего не попадает на проекцию, если показывать только вкладку со слайдами.
function showNotes() {
    if (!presenter || presenter.closed) return;
    const note = notes[state.page];
    const [title, ...lines] = note.trim().split('\n');
    presenter.document.body.innerHTML = `<style>body{margin:40px;background:#111719;color:#f7f5eb;font:22px/1.48 system-ui}
      h2{color:#c6eb82;font-size:26px}small{color:#a7b6be}em{color:#ff9974;font-size:19px}</style>
      <h2>${esc(title)}</h2>${lines
          .filter(Boolean)
          .map((l) =>
              l.startsWith('[')
                  ? `<em>${esc(l)}</em>`
                  : l.startsWith('Source')
                    ? `<small>${esc(l)}</small>`
                    : `<p>${esc(l)}</p>`,
          )
          .join('')}`;
    presenter.scrollTo(0, 0);
}

// Live получает решения по мере записи в БД. Темп показа нужен только для записи.
function startReplay() {
    const replay = displays.replay;
    replay.started = true;
    replay.visible = 1;
    replay.nextReveal = performance.now() + revealInterval;
}

const versions = { payment: 0, upload: 0 };
const busy = new Set();

async function request(scene, action, payload) {
    if (busy.has(scene)) return;
    if (action !== 'view') busy.add(scene);
    // Запоздалый опрос не должен отменять результат команды, например Reset.
    const id = ++versions[scene];
    const before = runs[scene];
    try {
        const res = await fetch(`/api/${scene}/${action}`, {
            method: 'POST',
            headers: { 'X-Demo': '1', 'Content-Type': 'application/json' },
            body: JSON.stringify(payload),
            signal: AbortSignal.timeout(4500),
        });
        if (!res.ok) throw Error();
        const snapshot = await res.json();
        if (id !== versions[scene]) return;
        if (action === 'view' && JSON.stringify(before) === JSON.stringify(snapshot)) return;
        runs[scene] = snapshot;
        if (scene === 'payment') {
            if (action === 'reset' || snapshot.job?.created_at !== before.job?.created_at)
                displays.live = newDisplay();
            if (!displays.live.pause) displays.live.visible = decisions(snapshot.job).length;
        }
    } catch {
        if (id === versions[scene]) runs[scene] = { ...before, error: true };
    } finally {
        if (action !== 'view') busy.delete(scene);
        if (id === versions[scene] && before !== runs[scene] && scene === pages[state.page].scene && activeLive())
            render();
    }
}

async function control(cmd) {
    const { scene } = pages[state.page];
    const run = runs[scene];
    if (cmd.startsWith('go-')) return show(+cmd.slice(3));
    if (cmd === 'resume-worker') {
        liveMode.set(recovery, true);
        return show(state.page);
    }
    if (cmd === 'live' || cmd === 'fallback') {
        const live = cmd === 'live';
        if (activeLive() === live) return;
        liveMode.set(currentView(), live);
        render();
        if (live) await request(scene, 'view');
        return;
    }
    if (cmd === 'agent' || cmd === 'status') paymentDisplay().tab = cmd;
    if (cmd === 'draft') {
        paymentDisplay().tab = 'agent';
        paymentDisplay().inspect = paymentDisplay().visible - 1;
    }
    if (cmd === 'approve' || cmd === 'reject') return reviewPayment(cmd === 'approve');
    if (cmd === 'start') {
        paymentDisplay().tab = 'agent';
        if (activeLive()) return request(scene, 'start');
        startReplay();
    }
    if (cmd === 'again') {
        if (activeLive()) return request(scene, 'reset');
        displays.replay = newDisplay();
    }
    if (cmd === 'jump' || cmd === 'pace') {
        const display = paymentDisplay();
        display.inspect = null;
        display.pause = cmd === 'pace' && !display.pause;
        if (activeLive()) display.visible = decisions(run.job).length;
        else if (cmd === 'jump') display.visible = replayLength;
        else if (!display.pause) display.nextReveal = performance.now() + revealInterval;
    }
    // Просмотр старого ответа фиксирует только правую колонку. Новые шаги по-прежнему видны.
    if (cmd.startsWith('item-')) paymentDisplay().inspect = +cmd.slice(5);
    if (cmd === 'operate') {
        if (activeLive()) {
            const action =
                run.error || run.job?.draft ? 'reset' : !run.pid ? 'pause' : run.killed ? 'restart' : 'kill';
            return request(scene, action);
        }
        state.kill = state.kill >= 4 ? 0 : state.kill === 2 ? 4 : state.kill + 1;
    }
    if (cmd === 'deliver') {
        if (activeLive())
            return request(
                scene,
                run.error || run.job?.status === 'SUCCEEDED'
                    ? 'reset'
                    : run.posts?.length
                      ? 'retry'
                      : run.pid
                        ? 'publish'
                        : 'prepare',
            );
        state.post = (state.post + 1) % 3;
    }
    if (cmd === 'advance') state.arch = (state.arch + 1) % 5;
    if (cmd === 'backstep') state.arch = Math.max(0, state.arch - 1);
    if (cmd === 'play') {
        if (state.time === 48) state.time = 0;
        state.play = !state.play;
    }
    if (cmd === 'curves') state.curves = !state.curves;
    if (cmd === 'peak') {
        state.play = false;
        state.time = 20.5;
    }
    if (cmd === 'summary') {
        state.play = false;
        state.summary = !state.summary;
    }
    render();
}

function tick(now) {
    // Обновляем часы независимо от открытого слайда. Скрытым сценам перерисовка не нужна.
    const dt = Math.max(0, now - lastTime) / 1000;
    lastTime = now;
    if (!state.page && !matchMedia('(prefers-reduced-motion: reduce)').matches) drawSignal(now / 2000);
    const replay = displays.replay;
    if (replay.started && !replay.pause && replay.visible < replayLength && now >= replay.nextReveal) {
        const elapsed = 1 + Math.floor((now - replay.nextReveal) / revealInterval);
        replay.visible = Math.min(replayLength, replay.visible + elapsed);
        replay.nextReveal += elapsed * revealInterval;
        if (currentView() === investigation && !activeLive()) render();
    }
    if (state.play) {
        const prev = Math.round(state.time * 10);
        state.time = Math.min(48, state.time + dt * 2);
        if (state.time === 48) {
            state.play = false;
            if (currentView() === traffic) render();
        } else if (currentView() === traffic && Math.round(state.time * 10) !== prev) updateLoad();
    }
    requestAnimationFrame(tick);
}

// Прокрутка меняет только графики и счётчики, ползунок остаётся под указателем.
function updateLoad() {
    $('#rows').innerHTML = policies.map((p) => loadRow(p, state.time)).join('');
    $('#clock').textContent = state.time.toFixed(1) + ' s';
    $('#range').value = state.time;
}
// При открытии сырого ответа не переключаем его на новый шаг посреди чтения.
document.addEventListener(
    'toggle',
    (e) => {
        if (e.target.open && e.target.matches('.evidence details') && e.target.isConnected)
            paymentDisplay().inspect = Number($('.evidence').dataset.index);
    },
    true,
);
document.addEventListener('input', (e) => {
    if (e.target.id !== 'range') return;
    state.play = false;
    $('[data-cmd=play]').textContent = 'Play';
    state.time = +e.target.value;
    updateLoad();
});
document.addEventListener('click', (e) => {
    const b = e.target.closest('button');
    if (!b) return;
    b.blur();
    if (b.dataset.cmd) control(b.dataset.cmd);
    if (b.id === 'prev') show(state.page - 1);
    if (b.id === 'next') show(state.page + 1);
    if (b.id === 'notes') {
        presenter = window.open('', 'speaker', 'width=640,height=800');
        if (presenter) {
            presenter.document.title = 'Speaker notes';
            showNotes();
        }
    }
    if (b.id === 'full')
        document.fullscreenElement ? document.exitFullscreen() : document.documentElement.requestFullscreen();
});
document.addEventListener('keydown', (e) => {
    if (e.altKey || e.ctrlKey || e.metaKey) return;
    if (e.target.matches('input,button,summary') && e.key === ' ') return;
    const k = e.key.toLowerCase();
    if (k === 'arrowright' || k === 'pagedown') show(state.page + 1);
    if (k === 'arrowleft' || k === 'pageup') show(state.page - 1);
    if (e.code === 'KeyD' && !e.repeat && pages[state.page].view === recovery) {
        if (!liveMode.has(delivery)) liveMode.set(delivery, activeLive());
        state.delivery = !state.delivery;
        render();
    }
    if (k === 'n') $('#notes').click();
    if (k === 'f') $('#full').click();
    if (k === ' ' && !e.repeat) {
        e.preventDefault();
        ($('.comparison button') ?? $('main button.primary,main button.danger'))?.click();
    }
    if (/^[1-9]$/.test(k) && +k <= pages.length) show(+k - 1);
});

// При потере API запись и управление слайдами остаются доступны из загруженного HTML.
async function poll(scene) {
    const run = runs[scene];
    if (run.active || run.retryIn > 0) await request(scene, 'view');
    setTimeout(() => poll(scene), 330);
}
window.addEventListener('resize', fit);
window.addEventListener('hashchange', () => {
    const page = Number(location.hash.slice(1)) - 1;
    if (Number.isInteger(page) && page >= 0 && page < pages.length && state.page !== page) show(page);
});
fit();
show(Number(location.hash.slice(1)) - 1 || 0);
if (DATA.online) {
    for (const scene of Object.keys(runs)) request(scene, 'view').then(() => poll(scene));
}
requestAnimationFrame(tick);
