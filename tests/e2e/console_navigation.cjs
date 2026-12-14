// Run against a local console: node tests/e2e/console_navigation.cjs http://127.0.0.1:8081
// Requires Playwright and Chrome. Only GET requests for documents and assets reach the console.
const {chromium} = require('playwright');
const assert = require('node:assert/strict');
const origin = new URL(process.argv[2] || 'http://127.0.0.1:8081').origin;
(async () => {
  const browser = await chromium.launch({channel:'chrome', headless:true});
  try {
    const context = await browser.newContext({viewport:{width:1366,height:850}});
    const errors = [];
    context.on('page', p => {
      p.on('pageerror', e => errors.push(p.url()+' '+e.message));
      p.on('dialog', d => d.dismiss());
    });
    await context.route('**/*', route => {
      const url = new URL(route.request().url());
      if (url.origin !== origin || route.request().method() !== 'GET') return route.abort();
      if (url.pathname.startsWith('/api/')) {
        const fake = {
          '/api/v2/handoffs':{operations:[]},
          '/api/v2/perf/runs':{runs:[]},
          '/api/v2/devices/gpu-usage':{gpus:[]},
          '/api/v2/cost/reports':{reports:[]},
          '/api/v2/training/active':{activeJobs:0}
        };
        return route.fulfill({json:fake[url.pathname]||{}});
      }
      return route.continue();
    });
    const p = await context.newPage();
    await p.goto(origin);
    const routes = await p.locator('#ti-side [aria-current],#ti-side details a').evaluateAll(links => links.map(a => a.pathname));
    assert.ok(routes.length >= 40);
    assert.equal(new Set(routes).size,routes.length);
    const steps = await p.locator('#flows a').evaluateAll(links => links.map(a => a.pathname));
    assert.equal(steps.length,12);
    for (const path of steps) assert.ok(routes.includes(path),path);
    await p.locator('#flows a[href="/cluster#grpo"]').click();
    await p.locator('#grpo').waitFor();
    await p.reload();
    assert.equal(await p.locator('#ti-side [aria-current]').getAttribute('href'),'/cluster');
    await p.goBack();
    await p.waitForURL(origin+'/');
    await p.keyboard.press('Control+k');
    await p.locator('#ti-search input').fill('交接记录');
    await p.keyboard.press('Enter');
    await p.waitForURL(origin+'/tidal-handoff');
    const total = routes.length;
    async function check() {
      const tab = await context.newPage();
      tab.setDefaultTimeout(6000);
      while (routes.length) {
        const path = routes.shift();
        await tab.setViewportSize({width:1366,height:850});
        const response = await tab.goto(origin+path,{waitUntil:'domcontentloaded'});
        assert.equal(response.status(),200,path);
        const active = tab.locator('#ti-side [aria-current="page"]');
        await active.waitFor();
        assert.equal(await active.getAttribute('href'),path);
        assert.equal(await tab.locator('#ti-side').count(),1);
        await tab.setViewportSize({width:390,height:844});
        await tab.locator('#ti-toggle').click();
        await active.waitFor();
        await tab.keyboard.press('Escape');
        await active.waitFor({state:'hidden'});
      }
    }
    await Promise.all(Array.from({length:3},check));
    assert.deepEqual(errors,[]);
    console.log('Verified',total,'routes on desktop and mobile, workflow links, refresh, history and search.');
  } finally {
    await browser.close();
  }
})().catch(error=>{console.error(error);process.exitCode=1;});
