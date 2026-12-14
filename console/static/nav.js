// Global navigation. Each route has one canonical location, including direct links.
(() => {
  if (document.getElementById('ti-side') || document.documentElement.dataset.tfnav === 'off') return;
  const groups = [
    ['工作台','M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z', [['/','工作台']]],
    ['集群与算力','M4 3h16v7H4zM4 14h16v7H4zM7 6.5h1M7 17.5h1', [
      ['/cluster-access','集群接入'],['/cluster-resources','资源总览'],['/devices-nodes','节点与设备'],['/gpu-monitor','GPU 监控'],['/gpu-topology','GPU 拓扑'],['/pod-resources','Pod 资源'],['/device-compatibility','设备兼容性']]],
    ['模型与推理','M12 2 3 7v10l9 5 9-5V7zM3 7l9 5 9-5M12 12v10', [
      ['/model-list','模型清单'],['/models','集群部署'],['/model-deploy','部署管理'],['/model-versions','版本管理'],['/model-inference','在线推理'],['/inference','推理调度台'],['/nodes','推理节点池'],['/model-monitor','服务监控'],['/trace','流向追踪'],['/model-chain','模型链路'],['/evaluation','模型评估']]],
    ['训练作业','M4 20V10m6 10V4m6 16v-7m5 7V7', [
      ['/cluster','提交作业 · GRPO'],['/training-jobs','任务列表'],['/training-monitor','训练监控'],['/training-log','训练日志'],['/training-models','训练产物']]],
    ['潮汐调度','M2 8q5-6 10 0t10 0M2 16q5-6 10 0t10 0', [
      ['/tidal-scheduler','调度时间轴'],['/tidal-policies','交接策略'],['/tidal','训推编排'],['/tidal-handoff','交接记录']]],
    ['性能实验室','M9 3h6M10 3v7L4 20q0 1 2 1h12q2 0 2-1l-6-10V3M8 14h8', [
      ['/benchmark','推理压测'],['/benchmark-config','压测配置'],['/benchmark-jobs','压测任务'],['/benchmark-results','压测结果'],['/benchmark-comparison','结果对比'],['/benchmark-engine-comparison','引擎对比'],['/benchmark-card-comparison','卡型对比'],['/benchmark-report','压测报告'],['/perf-profile','异构选型'],['/performance-profiles','性能画像库']]],
    ['成本与收益','M3 4v16h18M6 15l5-5 4 3 6-8', [
      ['/revenue','今日收益'],['/revenue-overview','收益总览'],['/revenue-trend','收益趋势'],['/revenue-cost','成本构成']]],
    ['运维与审计','M2 12h5l3-8 4 16 3-8h5', [
      ['/monitoring','节点监控'],['/alerts','告警中心'],['/audit-log','操作审计'],['/intents','意图收件箱'],['/v21','模块控制台']]]
  ];
  const here = location.pathname.replace(/^\/static\/(.*)\.html$/, '/$1');
  const current = groups.find(g => g[2].some(([url]) => url === here));
  const label = current?.[2].find(([url]) => url === here)[1] || '其他页面';
  const icon = d => `<svg viewBox="0 0 24 24" width="19" height="19" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${d}"/></svg>`;
  if (!document.querySelector('link[href="/static/nav.css"]')) {
    const link = document.createElement('link');
    link.rel = 'stylesheet'; link.href = '/static/nav.css'; document.head.append(link);
  }
  const mobile = matchMedia('(max-width: 900px)');
  const side = document.createElement('aside');
  side.id = 'ti-side';
  side.setAttribute('aria-label','主导航');
  side.innerHTML = `<a href="/" class="ti-logo"><svg width="31" height="31" viewBox="0 0 32 32" fill="none" aria-hidden="true"><path d="M2 5h28l-4 7H6z" fill="#73e5d5"/><path d="M8 15h8v14l-8-5z" fill="#5d9bff"/><path d="M19 15h7l-7 12z" fill="#73e5d5"/></svg>TrainInfer</a>
    <div class="ti-list">${groups.map(([title,path,items],i) => {
      const active = groups[i] === current;
      const row = icon(path) + title;
      if (!i) return `<a href="/" class="ti-root" ${active?'aria-current="page"':''}>${row}</a><div class="ti-section">工作空间</div>`;
      return `${i===6?'<div class="ti-section">运营管理</div>':''}<details ${active?'open class="ti-here"':''}><summary>${row}<span>›</span></summary>${items.map(([url,name]) =>
        `<a href="${url}" ${url===here?'aria-current="page"':''}>${name}</a>`).join('')}</details>`;
    }).join('')}</div><a class="ti-bottom" href="/cluster-access">${icon('M4 7h16v10H4zM8 21h8M12 17v4')}连接集群 <span>↗</span></a>`;
  const bar = document.createElement('div');
  bar.id = 'ti-bar';
  bar.innerHTML = `<button type="button" aria-label="打开导航" aria-controls="ti-side" aria-expanded="false" id="ti-toggle">${icon('M3 6h18M3 12h18M3 18h18')}</button><a href="/">${current && current!==groups[0]?current[0]:'TrainInfer'}</a><span>/</span><strong>${label}</strong><button type="button" id="ti-find" aria-label="查找页面">${icon('M17 10a7 7 0 1 1-14 0 7 7 0 0 1 14 0M15 15l6 6')}<span>查找页面</span><kbd>Ctrl K</kbd></button>`;
  bar.querySelector('a').href = current?.[2][0][0] || '/';
  // Keep the existing environment selector, including its handlers and connection panel.
  const header = document.querySelector('header.topbar');
  if (header?.querySelector('.env')) bar.append(header);
  else header?.remove();
  const shade = document.createElement('div');
  shade.id = 'ti-shade';
  document.body.prepend(side,shade,bar);
  document.documentElement.classList.add('ti-shell');
  const toggle = bar.querySelector('#ti-toggle');
  function drawer(open) {
    document.documentElement.classList.toggle('ti-open',open);
    toggle.setAttribute('aria-expanded',String(open));
    side.inert = mobile.matches && !open;
    if (open) side.querySelector('[aria-current], .ti-logo').focus();
  }
  drawer(false);
  toggle.onclick = () => drawer(true);
  shade.onclick = () => { drawer(false); toggle.focus(); };
  mobile.addEventListener('change', () => drawer(false));
  window.addEventListener('pageshow', () => drawer(false));
  side.querySelectorAll('details').forEach(section => section.addEventListener('toggle', () => {
    if (section.open) side.querySelectorAll('details[open]').forEach(other => {
      if (other !== section) other.open = false;
    });
  }));
  const active = side.querySelector('[aria-current]');
  if (active && active.offsetTop > innerHeight - 100) active.scrollIntoView({block:'center'});
  const dialog = document.createElement('dialog');
  dialog.id = 'ti-search';
  dialog.setAttribute('aria-label','查找页面');
  dialog.innerHTML = '<form method="dialog"><input type="search" aria-label="页面名称" placeholder="搜索功能或路径，如 GRPO、交接、GPU" autofocus><button>关闭</button></form><div></div>';
  document.body.append(dialog);
  const input = dialog.querySelector('input'), results = dialog.querySelector('div');
  function filter() {
    const q = input.value.trim().toLowerCase();
    results.innerHTML = groups.flatMap(([title,,items]) => items.filter(([url,name]) =>
      (title+name+url).toLowerCase().includes(q)).map(([url,name]) =>
      `<a href="${url}">${name}<small>${title}</small></a>`)).join('') || '<p>没有匹配的页面</p>';
    results.scrollTop = 0;
  }
  dialog.querySelector('form').onsubmit = event => {
    if (event.submitter && document.activeElement !== input) return;
    event.preventDefault(); results.querySelector('a')?.click();
  };
  input.oninput = filter;
  const search = () => { drawer(false); input.value = ''; filter(); dialog.showModal(); input.focus(); };
  bar.querySelector('#ti-find').onclick = search;
  document.addEventListener('keydown', event => {
    if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase()==='k') { event.preventDefault(); search(); }
    if (event.key==='Escape' && toggle.getAttribute('aria-expanded')==='true') shade.click();
  });
  window.TrainInferNav = {groups:groups.map(([title,,items])=>({title,items:items.map(([href,label])=>({href,label}))})),open:()=>drawer(true),close:()=>drawer(false)};
})();
