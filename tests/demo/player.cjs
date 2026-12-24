// Из корня проекта с playwright-core и установленным Chrome: node --test tests/demo/player.cjs
// Браузер получает страницу в памяти, все ответы стенда локальные. Ключ модели не нужен.
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const test = require('node:test');
const { chromium } = require('playwright-core');

function payment(reads, done) {
    const steps = [];
    const append = (name, result) =>
        steps.push({ name, result, status: 'SUCCEEDED', finished_at: steps.length + 1 });
    const series = {
        db_query_p95_seconds: [0.011, 0.012, 0.011],
        process_cpu_ratio: [0.22, 0.23, 0.29],
        process_resident_memory_bytes: [224395264, 230686720, 222298112],
    };
    for (let i = 1; i <= reads; i++) {
        append('investigate', { action: 'query_metrics' });
        append('read', {
            action: 'query_metrics',
            id: 'S' + i,
            data: {
                series: Object.fromEntries(
                    Object.entries(series).map(([name, values]) => [
                        name,
                        { values: values.map((v, t) => [t, v]) },
                    ]),
                ),
            },
        });
    }
    const draft = done ? { hypothesis: 'Check the release.' } : null;
    if (done)
        append('investigate', {
            action: 'draft',
            draft,
            notice: { title: 'Payment issue', message: 'Investigating.' },
        });
    return { pid: 1, active: !done, job: { created_at: 0, steps, draft } };
}

test('Слайды и режимы сохраняют состояние при фоновом выполнении', async (t) => {
    const html = execFileSync('uv', [
        'run',
        '--locked',
        'python',
        '-c',
        'from scripts.demo.page import render; print(render(online=True, deepseek=True))',
    ]);
    const browser = await chromium.launch({ channel: 'chrome', headless: true });
    t.after(() => browser.close());
    const page = await browser.newPage();
    const errors = [];
    page.on('pageerror', (e) => errors.push(e.message));
    page.setDefaultTimeout(5000);
    let response = payment(5, false);
    let delivered = false;
    await page.route('**/*', (route) => {
        const path = new URL(route.request().url()).pathname;
        if (path === '/') return route.fulfill({ body: html, contentType: 'text/html' });
        if (path === '/api/payment/view') {
            if (response.job.draft) delivered = true;
            return route.fulfill({ json: response });
        }
        return route.fulfill({ json: {} });
    });

    const click = (cmd) => page.locator('[data-cmd="' + cmd + '"]').click();
    const go = (n) => page.keyboard.press(String(n));
    await page.goto('http://demo.test/#2');
    await click('item-4');
    await click('fallback');
    assert.equal(await page.locator('.choices button').count(), 0);
    await click('status');
    await click('start');
    await click('item-0');
    await go(3);
    response = payment(8, true);
    // Вне обоих режимов Live должен получить черновик, а Replay показать следующий шаг.
    await page.waitForTimeout(2800);
    assert.ok(delivered);
    await go(2);
    assert.ok((await page.locator('.choices button').count()) >= 2);
    assert.equal(await page.locator('.selected').getAttribute('data-cmd'), 'item-0');
    await click('live');
    await page.locator('[data-cmd=item-8]').waitFor();
    assert.equal(await page.locator('.selected').getAttribute('data-cmd'), 'item-4');
    assert.equal(await page.locator('.choices code').nth(7).textContent(), 'S8');

    // Размер вкладки из снимка, внешний монитор и встроенный экран в логических точках.
    for (const [width, height] of [
        [2560, 1289],
        [2560, 1440],
        [1512, 982],
        [1512, 950],
    ]) {
        await page.setViewportSize({ width, height });
        const problems = await page.evaluate(() => {
            const problems = [];
            const rect = (element) => element.getBoundingClientRect();
            const bottom = rect(document.querySelector('.runline')).top;
            for (const e of document.querySelectorAll('.choices, .choices button, .evidence, .spark > *')) {
                if (e.scrollWidth > e.clientWidth + 1 || e.scrollHeight > e.clientHeight + 1)
                    problems.push(e.outerHTML.slice(0, 80));
                if (e.matches('button') && rect(e).bottom >= bottom) problems.push('status overlap');
            }
            const [label, start, plot, end] = [...document.querySelector('.spark:last-of-type').children].map(rect);
            if (label.bottom > start.top || start.right >= plot.left || plot.right >= end.left)
                problems.push('metric overlap');
            return problems;
        });
        assert.deepEqual(problems, []);
    }
    await page.locator('summary').click();
    const scroll = await page.locator('.evidence').evaluate((e) => ((e.scrollTop = 100), e.scrollTop));
    assert.ok(scroll > 0);
    await click('fallback');
    assert.equal(await page.locator('details[open]').count(), 0);
    await click('jump');
    await click('live');
    assert.equal(await page.locator('details[open]').count(), 1);
    assert.equal(await page.locator('.evidence').evaluate((e) => e.scrollTop), scroll);
    await click('item-8');
    assert.equal(await page.locator('.evidence .copy').textContent(), 'Check the release.');

    // Отказ в записи оставляет страницу статуса пустой. Повторный запуск разрешает другой выбор.
    await click('fallback');
    const reason = await page.locator('.reject-choice span').textContent();
    await click('reject');
    assert.ok((await page.locator('aside').innerText()).includes(reason));
    assert.equal(await page.locator('[data-cmd=approve]').count(), 0);
    await click('status');
    assert.ok(await page.locator('.no-incidents').isVisible());
    await click('again');
    await click('start');
    await click('jump');
    await click('approve');
    await page.locator('.published').waitFor();
    assert.equal(await page.locator('.public-page .copy').count(), 0);

    // Интерфейс не привязан к действующему бюджету модели. Проверяем прокрутку длинной истории.
    response = payment(34, true);
    await click('live');
    await page.locator('[data-cmd=item-34]').waitFor();
    await click('draft');
    assert.equal(await page.locator('.selected').getAttribute('data-cmd'), 'item-34');
    assert.ok(await page.locator('.choices').evaluate((e) => e.scrollTop > 0));

    await go(4);
    await click('fallback');
    await click('operate');
    await click('live');
    await click('fallback');
    assert.equal(await page.locator('[data-cmd=operate]').textContent(), 'Kill worker');
    await page.keyboard.press('d');
    await click('deliver');
    await click('live');
    await go(4);
    assert.equal(await page.locator('[data-cmd=operate]').textContent(), 'Kill worker');
    await page.keyboard.press('d');
    await click('fallback');
    assert.equal(await page.locator('[data-cmd=deliver]').textContent(), 'Retry delivery');

    // Состояние получателя опережает локальную квитанцию ровно на одну попытку.
    const records = page.locator('.receipts h2');
    assert.deepEqual(await records.allTextContents(), ['No receipt', 'Incident #1']);
    assert.equal(await page.locator('.deliveries td:last-child').textContent(), 'Connection closed');
    await click('deliver');
    assert.deepEqual(await records.allTextContents(), ['Incident #1', 'Incident #1']);
    const keys = await page.locator('.deliveries code').allTextContents();
    assert.equal(keys.length, 2);
    assert.equal(keys[0], keys[1]);
    assert.deepEqual(await page.locator('.deliveries td:last-child').allTextContents(), [
        'Connection closed',
        'HTTP 200',
    ]);

    // Журнал доступен для вопросов, но стрелки ведут от восстановления сразу к нагрузке.
    await page.keyboard.press('d');
    assert.equal(await page.locator('#brand').textContent(), 'Recovery');
    await page.keyboard.press('ArrowRight');
    assert.equal(await page.locator('#count').textContent(), '05 / 06');
    assert.equal(await page.locator('#brand').textContent(), 'Scheduling');
    assert.equal(await page.locator('#chapters button').count(), 6);
    await click('play');
    await go(6);
    await page.waitForTimeout(450);
    await go(5);
    assert.ok(parseFloat(await page.locator('#clock').textContent()) >= 0.8);
    await click('summary');
    await go(1);
    await go(5);
    assert.ok(await page.locator('.comparison').isVisible());
    // У повторного нажатия на границе нет ни перерисовки, ни новой анимации.
    for (const [number, arrow] of [
        [1, 'ArrowLeft'],
        [6, 'ArrowRight'],
    ]) {
        await go(number);
        const title = await page.locator('h1').elementHandle();
        await page.keyboard.press(arrow);
        assert.ok(await title.evaluate((e) => e.isConnected));
    }
    assert.deepEqual(errors, []);
});
