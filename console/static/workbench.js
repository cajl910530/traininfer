(() => {
  const $ = id => document.getElementById(id);
  const {api,esc} = window.Console;
  const flows = [
    ['部署与验证模型','把模型部署到集群，再发送请求检查响应。','#72aaff','M12 2 3 7v10l9 5 9-5V7zM3 7l9 5 9-5M12 12v10',
      [['接入集群','/resources/cluster-devices?tab=access'],['部署模型','/workloads/models?tab=deploy'],['在线推理','/workloads/inference?tab=online']]],
    ['训练与评估','提交 GRPO 训练，跟踪作业状态和模型表现。','#b19bff','M4 19V8m6 11V3m6 16v-7m5 7V6',
      [['提交 GRPO','/workloads/training?tab=submit#grpo'],['查看作业','/workloads/training'],['模型评估','/workloads/models?tab=evaluation']]],
    ['潮汐交接','查看资源分配时段，核对交接过程和成本。','#55d9c1','M2 8q5-6 10 0t10 0M2 16q5-6 10 0t10 0',
      [['调度时间轴','/scheduling/handoff?tab=timeline'],['交接记录','/scheduling/handoff?tab=records'],['查看收益','/operations/cost?tab=today']]],
    ['压测与硬件选型','对比推理性能，根据达标吞吐选择设备。','#ffbb77','M9 3h6M10 3v7L4 20q0 1 2 1h12q2 0 2-1l-6-10V3M8 14h8',
      [['推理压测','/lab/experiments?tab=benchmark'],['结果对比','/lab/experiments?tab=comparison'],['异构选型','/lab/selection']]]
  ];
  $('flows').innerHTML = flows.map(([name,desc,color,path,steps]) =>
    `<div class="task-flow" style="--tone:${color}"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="${path}"/></svg><div>
    <strong>${name}</strong><p>${desc}</p><div class="steps">${steps.map(([title,url])=>`<a href="${url}">${title}</a>`).join(' → ')}</div></div></div>`).join('');
  const metric = (id,value,detail) => {
    $(id).querySelector('b').textContent = value ?? '未采集';
    $(id).querySelector('small').textContent = detail;
  };
  const tasks = {
    cluster:['cluster/status',data => {
      $('context').textContent = data.connected ? [data.context,data.namespace].filter(Boolean).join(' / ') : '本地模式 · 接入集群后可部署模型和提交训练';
      metric('cluster',data.connected ? data.nodeCount || '待确认' : '未连接',data.connected ? '查看集群资源' : '查看资源与接入状态');
      $('cluster').href = data.connected ? '/resources/cluster-devices?tab=overview' : '/resources/cluster-devices?tab=access';
    }],
    gpu:['devices/gpu-usage',data => {
      if (data.status==='read_failed') throw Error();
      const latest = new Map();
      for (const row of data.gpus) {
        const ts = Date.parse(row.timestamp);
        if (row.source!=='measured' || !Number.isFinite(ts) || row.gpuId==null) continue;
        if (!latest.has(row.gpuId) || ts>latest.get(row.gpuId).ts) latest.set(row.gpuId,{ts,value:row.utilization});
      }
      const rows = [...latest.values()].filter(r=>Number.isFinite(r.value) && Math.abs(Date.now()-r.ts)<120000);
      if (!rows.length) return metric('gpu',latest.size?'采样过期':'未采集','查看 GPU 监控');
      metric('gpu',Math.round(rows.reduce((a,b)=>a+b.value,0)/rows.length)+'%',rows.length+' 张卡 · 近 2 分钟最新采样');
    }],
    training:['training/active',data => metric('training',data.activeJobs,`已完成 ${data.completedJobs ?? '—'} · 失败 ${data.failedJobs ?? '—'}`)],
    cost:['cost/reports',data => {
      const day = new Intl.DateTimeFormat('sv-SE',{timeZone:'Asia/Shanghai'}).format(new Date());
      const latest = new Map();
      for (const r of data.reports) if (r.night===day && !latest.has(r.poolId)) latest.set(r.poolId,r);
      const reports = [...latest.values()];
      if (!reports.length || reports.some(r=>r.currency!=='CNY' || !(r.coveragePercentage>0) || !Number.isFinite(r.totalCost))) {
        return metric('cost',null,reports.length?'缺少计价或用量数据':'暂无成本报告');
      }
      metric('cost','¥'+reports.reduce((a,b)=>a+b.totalCost,0).toFixed(2),reports.length+' 个资源池 · 最新报告');
    }],
    ops:['handoffs',data => {
      const states = {SUCCEEDED:'成功',FAILED:'失败',ROLLED_BACK:'已回滚',CANCELLED:'已取消',BLOCKED:'受阻',PREFLIGHT:'预检',DRAIN:'排空中',START:'启动中',VERIFY:'验证中'};
      $('ops').innerHTML = data.operations.sort((a,b)=>Date.parse(b.startedAt)-Date.parse(a.startedAt)).slice(0,4).map(op =>
        `<div class="sample"><span>${esc(op.sourceUid)} → ${esc(op.targetUid)}<small>${esc(op.poolId)} · ${esc(new Date(op.startedAt).toLocaleString('zh-CN',{hour12:false}))}</small></span><b data-phase="${esc(op.phase)}">${esc(states[op.phase] || op.phase)}</b></div>`).join('') ||
        '<div class="hint">暂无交接记录。<a href="/tidal-scheduler">查看调度时间轴 →</a></div>';
    }],
    perf:['perf/runs',data => {
      const rows = data.runs.filter(r=>r.source==='measured' && Number.isFinite(r.goodputTokensPerSecond)).sort((a,b)=>Date.parse(b.startedAt)-Date.parse(a.startedAt));
      if (!rows.length) {
        $('perf').innerHTML='<div class="hint">暂无实测画像。<a href="/perf-profile">查看标准请求集 →</a></div>';
        return;
      }
      const first = rows[0], series = new Map();
      for (const r of rows) {
        if (['model','engine','precision','deviceModel','gpuCount','requestSetHash','fingerprintHash'].every(k=>r[k]===first[k]) &&
            JSON.stringify(r.slo)===JSON.stringify(first.slo) && !series.has(r.concurrency)) series.set(r.concurrency,r.goodputTokensPerSecond);
      }
      const max = Math.max(1,...series.values());
      $('perf').innerHTML = `<p>${esc(first.model)} · ${esc(first.deviceModel)} · ${esc(first.engine)}</p>`+
        [...series].sort(([a],[b])=>a-b).slice(0,6).map(([c,v])=>`<div class="sample"><span>并发 ${esc(c)}</span><div class="bar"><i style="width:${100*v/max}%"></i></div><b>${v.toFixed(1)} tok/s</b></div>`).join('');
    }]
  };
  async function refresh() {
    if ($('refresh').disabled || document.hidden) return;
    $('refresh').disabled = true;
    $('updated').textContent = '更新中…';
    let errors = 0;
    await Promise.all(Object.entries(tasks).map(async ([id,[path,render]])=>{
      try { render(await api('/api/v2/'+path,{signal:AbortSignal.timeout(12000)})); }
      catch {
        errors++;
        if (id==='cluster') $('context').textContent='集群状态未知';
        if ($(id).classList.contains('metric')) metric(id,'读取失败','点击查看详情');
        else $(id).innerHTML='<div class="hint">读取失败，请刷新重试。</div>';
      }
    }));
    $('refresh').disabled = false;
    $('updated').textContent = (errors?errors+' 项读取失败 · ':'已更新 ')+new Date().toLocaleTimeString('zh-CN',{hour12:false});
  }
  $('refresh').onclick = refresh;
  document.addEventListener('visibilitychange',refresh);
  refresh();
  setInterval(refresh,30000);
})();
