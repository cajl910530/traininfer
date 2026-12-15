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
      p.on('dialog', d => d.type()==='confirm' && d.message().includes('demo / v2') ? d.accept() : d.dismiss());
    });
    let demoStatus='candidate';
    await context.route('**/*', route => {
      const url = new URL(route.request().url());
      if (url.origin===origin && url.pathname==='/api/models/demo/versions/v2' && route.request().method()==='POST') {
        demoStatus=route.request().postDataJSON().status;
        return route.fulfill({json:{versions:[{version:'v2',status:demoStatus}]}});
      }
      if (url.origin !== origin || route.request().method() !== 'GET') return route.abort();
      if (url.pathname.startsWith('/api/')) {
        const fake = {
          '/api/v2/handoffs':{operations:[]},
          '/api/v2/perf/runs':{runs:[]},
          '/api/v2/devices/gpu-usage':{gpus:[]},
          '/api/v2/cost/reports':{reports:[]},
          '/api/v2/training/active':{activeJobs:0},
          '/api/models':{items:[{name:'demo',versionCount:2}]},
          '/api/models/demo':{versions:[{version:'v1',revision:'base',status:'verified'},{version:'v2',revision:'tuned',status:demoStatus}]},
          '/api/v2/versions/models':{versions:[]},
          '/api/cluster/verl-jobs':{items:[{name:'test-rl',phase:'Running'}]},
          '/api/cluster/verl-jobs/test-rl/log':{pod:'test-worker',log:'<b>step 42</b>'},
          '/api/v2/training/sessions':{sessions:[{session_id:'session-7',job_id:'test-rl'}]},
          '/api/v2/training/checkpoints':{checkpoints:[{step:42,checkpoint_path:'/ckpt/step42'}]}
        };
        if (url.pathname==='/api/cluster/jobs') return route.fulfill({status:503,json:{error:'test: no cluster'}});
        return route.fulfill({json:fake[url.pathname]||{}});
      }
      return route.continue();
    });
    const p = await context.newPage();
    await p.goto(origin);
    await p.locator('#ti-side').waitFor({timeout:5000});
    const routes = await p.locator('#ti-side [aria-current],#ti-side details a').evaluateAll(links => links.map(a => a.pathname));
    assert.equal(routes.length,19);
    assert.equal(new Set(routes).size,routes.length);
    const navShape = await p.evaluate(() => window.TrainInferNav.groups.map(g => g.items.length));
    assert.deepEqual(navShape,[1,3,4,4,4,3]);
    // Tabs etc. keep canonical paths (navigation itself is page-level).
    const steps = await p.locator('#flows a').evaluateAll(links => links.map(a => a.pathname));
    assert.equal(steps.length,12);
    for (const path of steps) assert.ok(routes.includes(path),path);
    await p.locator('#flows a[href="/workloads/training?tab=submit#grpo"]').click();
    await p.locator('#grpo').waitFor();
    await p.reload();
    assert.equal(await p.locator('#ti-side [aria-current]').getAttribute('href'),'/workloads/training');
    await p.goBack();
    await p.waitForURL(origin+'/');
    await p.keyboard.press('Control+k');
    await p.locator('#ti-search input').fill('调度驾驶舱');
    await p.keyboard.press('Enter');
    await p.waitForURL(origin+'/scheduling/cockpit');
    // Legacy URLs redirect to the canonical page and preserve query params.
    await p.goto(origin+'/model-list');
    await p.waitForURL(origin+'/workloads/models?tab=list');
    await p.getByText('查看详情',{exact:true}).click();
    await p.locator('#manifest a').click();
    await p.getByLabel('基准版本').waitFor();
    assert.match(await p.locator('#revisions').innerText(),/差异项/);
    await p.getByLabel('仓库状态',{exact:true}).selectOption('deprecated');
    await p.getByRole('button',{name:'更新仓库状态'}).click();
    await p.locator('#revisions tbody tr').first().getByText('已废弃',{exact:true}).waitFor({timeout:4000});
    await p.goto(origin+'/training-jobs');
    await p.waitForURL(origin+'/workloads/training?tab=list');
    await p.locator('#jobs .problem').waitFor();
    await p.locator('#verl a').click();
    await p.waitForURL(origin+'/workloads/training/detail?job=test-rl');
    assert.equal(await p.locator('#ti-side [aria-current="page"]').getAttribute('href'),'/workloads/training');
    assert.equal(await p.locator('#ti-tabs').count(),0);
    await p.locator('#detail-tabs button[data-tab="logs"]').click();
    await p.locator('#panel pre.json-box').waitFor();
    assert.equal(await p.locator('#panel pre.json-box').textContent(),'<b>step 42</b>');
    await p.goBack();
    await p.locator('#sessions a').click();
    await p.locator('#detail-tabs button[data-tab="checkpoints"]').waitFor();
    await p.getByText('/ckpt/step42',{exact:false}).first().waitFor();
    await p.goto(origin+'/training-log?job=removed');
    await p.waitForURL(origin+'/workloads/training?tab=logs&job=removed');
    await p.getByText(/没有链接指定的verl/).waitFor();
    await p.goto(origin+'/workloads/training/detail?job=removed');
    await p.locator('#missing').waitFor();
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
    console.log('Verified',total,'canonical routes on desktop and mobile, workflow links, refresh, history, search and legacy redirects.');
  } finally {
    await browser.close();
  }
})().catch(error=>{console.error(error);process.exitCode=1;});
