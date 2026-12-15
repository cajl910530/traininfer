// Shared list/detail views. Requests in one section must not erase other sections.
(() => {
  const {api, esc} = window.Console;
  const params = new URLSearchParams(location.search);
  const enc = encodeURIComponent;
  const show = value => esc(value ?? '—');
  const date = value => value && Number.isFinite(Date.parse(value)) ?
    new Date(value).toLocaleString('zh-CN', {hour12:false}) : '—';
  const host = id => document.querySelector('#'+id+' .records');
  const labels = {Running:'运行中',Pending:'排队中',Complete:'完成',Succeeded:'成功',Failed:'失败',
    Suspended:'已停止',Suspending:'停止中',Terminating:'删除中',candidate:'候选',verified:'已验证',
    deprecated:'已废弃',validated:'校验通过',registered:'已登记',serviceable:'可服务',retired:'已退役',
    failed:'失败',running:'运行中',paused:'已暂停',completed:'完成'};
  const status = value => show(Object.hasOwn(labels,value) ? labels[value] : value);
  const table = (headers,rows,empty) => rows.length ?
    '<div class="table-wrap"><table><thead><tr>'+headers.map(h=>'<th scope="col">'+h+'</th>').join('')+
    '</tr></thead><tbody>'+rows.map(row=>'<tr>'+row.map(cell=>'<td>'+cell+'</td>').join('')+'</tr>').join('')+
    '</tbody></table></div>' : '<p>'+empty+'</p>';
  const pending = new WeakMap();
  async function load(node,url,field,render) {
    pending.get(node)?.abort();
    const request = new AbortController();
    pending.set(node,request);
    node.textContent='读取中…';
    const timer = setTimeout(()=>request.abort(),20000);
    try {
      const data = await api(url,{signal:request.signal});
      if (pending.get(node)!==request) return;
      if (!data || (field && !Array.isArray(data[field]))) throw Error('响应缺少 '+field+' 列表');
      render(field ? data[field] : null,data);
    } catch(error) {
      if (pending.get(node)!==request) return;
      const msg = request.signal.aborted?'请求超时':error.message;
      node.innerHTML='<p class="problem">读取失败 · '+esc(msg)+'</p>'+
        '<div class="tools"><button type="button" class="btn btn-ghost">重新读取</button>'+
        (url.startsWith('/api/cluster/')?'<a href="/cluster-access">检查集群连接</a>':'')+'</div>';
      node.querySelector('button').onclick=()=>load(node,url,field,render);
    } finally { clearTimeout(timer); }
  }
  // Only offer jobs actually returned by the current cluster. A stale link must
  // never auto-select the first unrelated job.
  function picker(node,entries,key,title,draw) {
    const initial = params.get(key);
    node.innerHTML='<div class="tools"><select></select><button type="button" class="btn btn-ghost">刷新</button></div><div></div>';
    const select=node.querySelector('select'), output=node.lastElementChild;
    select.setAttribute('aria-label',title);
    select.add(new Option('选择'+title,''));
    for(const [id,name] of entries) select.add(new Option(name,id));
    function update() {
      if (select.value) draw(select.value,output);
      else {
        pending.get(output)?.abort();
        pending.delete(output);
        output.textContent=entries.length?'请选择'+title:'暂无'+title;
      }
    }
    select.onchange=()=>{
      if(select.value) params.set(key,select.value);
      else params.delete(key);
      history.replaceState(null,'',location.pathname+(params.size?'?'+params:'')+location.hash);
      update();
    };
    node.querySelector('button').onclick=update;
    select.value=initial || (key==='model' ? entries[0]?.[0] : '') || '';
    if(initial && !select.value) output.textContent='当前列表中没有链接指定的'+title+'，请重新选择。';
    else update();
  }
  const sessions='/api/v2/training/sessions?limit=100';
  const verl='/api/cluster/verl-jobs';
  if(host('verl')){
    load(host('verl'),verl,'items',items=>{
      host('verl').innerHTML=table(['作业','状态','创建时间','说明','操作'],items.map(j=>[
        show(j.name),status(j.phase),date(j.createdAt),show(j.message||j.reason),
        '<a href="/workloads/training/detail?job='+enc(j.name)+'">查看详情</a>'
      ]),'暂无 verl 作业。<a href="/cluster#grpo">提交 GRPO 作业 →</a>');
    });
    function jobs(page) {
      load(host('jobs'),'/api/cluster/jobs?page='+page+'&pageSize=20','items',(items,data)=>{
        const node=host('jobs');
        node.innerHTML=table(['作业','命名空间','状态','创建时间','操作'],items.map(j=>[
          show(j.metadata.name),show(j.metadata.namespace||data.namespace),status(j.status?.phase),
          date(j.metadata.creationTimestamp),'<a href="/cluster?jobUid='+enc(j.metadata.uid)+'">详情与训练日志</a>'
        ]),'暂无分布式训练作业。<a href="/cluster">提交训练 →</a>');
        if (data.pages>1 || page>1){
          node.insertAdjacentHTML('beforeend','<div class="tools"><button class="btn btn-ghost">上一页</button>'+page+' / '+show(data.pages)+'<button class="btn btn-ghost">下一页</button></div>');
          const [prev,next]=node.querySelectorAll('button');
          prev.disabled=page<=1; next.disabled=page>=data.pages;
          prev.onclick=()=>jobs(page-1); next.onclick=()=>jobs(page+1);
        }
      });
    }
    jobs(1);
    load(host('sessions'),sessions,'sessions',items=>{
      host('sessions').innerHTML=table(['最近 100 个会话','模型','进度','状态','操作'],items.map(s=>[
        show(s.job_id),show(s.model_name),show(s.current_step)+' / '+show(s.total_steps),status(s.status),
        '<a href="/workloads/training/detail?session='+enc(s.session_id)+'&tab=checkpoints">查看任务</a>'
      ]),'暂无训练会话记录。');
    });
  }
  if(host('logs')){
    load(host('logs'),verl,'items',items=>picker(host('logs'),items.map(j=>[j.name,j.name]),'job','verl 作业',(name,out)=>{
      // Log responses contain a single Pod and a text stream, not a list.
      load(out,verl+'/'+enc(name)+'/log',null,(_,data)=>{
        out.innerHTML='<small>Pod · '+show(data.pod)+'</small><pre></pre>';
        out.lastElementChild.textContent=[data.diagnostic,data.log].filter(Boolean).join('\n')||'当前 Pod 暂无日志输出。';
      });
    }));
    load(host('checkpoints'),sessions,'sessions',items=>picker(host('checkpoints'),items.map(s=>[s.session_id,s.job_id+' · '+s.session_id]),'session','训练会话',(id,out)=>{
      load(out,'/api/v2/training/checkpoints?sessionId='+enc(id),'checkpoints',rows=>{
        out.innerHTML=table(['步数','保存时间','存储位置','大小','校验'],rows.map(r=>[
          show(r.step),date(r.created_at),show(r.checkpoint_path),
          Number.isFinite(r.size_bytes)?(r.size_bytes/1048576).toFixed(1)+' MiB':'—',
          r.validation_error?show(r.validation_error):r.validated?'已通过':'待校验'
        ]),'该会话尚无检查点。');
      });
    }));
  }
  function versions(name,node,compare) {
    load(node,'/api/models/'+enc(name),'versions',entries=>{
      const rows=entries.slice().reverse();
      node.innerHTML=table(['版本','修订标识','来源作业','状态','登记时间','备注'],rows.map(v=>[
        show(v.version),show(v.revision),show(v.sourceJob),status(v.status),date(v.createdAt),show(v.notes)
      ]),'尚未登记版本。');
      if (!compare) {
        node.insertAdjacentHTML('beforeend','<p><a href="/model-versions?model='+enc(name)+'">比较版本与查看权重校验 →</a></p>');
        return;
      }
      // A repository status is metadata. It does not roll out a deployment.
      if(rows.length) {
        const form=document.createElement('form');
        form.className='tools';
        form.innerHTML='<select aria-label="选择要更新的版本"></select>'+
          '<select aria-label="仓库状态"><option value="candidate">候选</option><option value="verified">已验证</option><option value="deprecated">已废弃</option></select>'+
          '<button class="btn btn-ghost">更新仓库状态</button><small role="status">仅修改仓库标记，不切换在线服务。</small>';
        const [version,state]=form.querySelectorAll('select');
        rows.forEach((v,i)=>version.add(new Option(v.version,i)));
        version.onchange=()=>{state.value=rows[version.value].status;};
        version.onchange();
        form.onsubmit=async event=>{
          event.preventDefault();
          const v=rows[version.value], next=state.value;
          const note=form.querySelector('small');
          if(v.status===next){note.textContent='状态没有变化。';return;}
          if(!next || !confirm('将 '+name+' / '+v.version+' 标记为「'+labels[next]+'」？')) return;
          const button=form.querySelector('button');
          button.disabled=true;
          try {
            const result=await window.Console.post('/api/models/'+enc(name)+'/versions/'+enc(v.version),{status:next});
            if(!result.versions?.some(item=>item.version===v.version && item.status===next)) throw Error('服务端未确认状态');
            if(form.isConnected) versions(name,node,true);
          } catch(error) {
            note.textContent='更新失败 · '+error.message;
            button.disabled=false;
          }
        };
        node.append(form);
      }
      if(rows.length<2) return;
      const tools=document.createElement('div');
      tools.className='tools'; tools.textContent='对比修订';
      const diff=document.createElement('div');
      function choice(title,index) {
        const select=document.createElement('select');
        select.setAttribute('aria-label',title);
        rows.forEach((v,i)=>select.add(new Option(v.version,i)));
        select.selectedIndex=index;
        select.onchange=renderDiff;
        tools.append(select);
        return select;
      }
      const left=choice('基准版本',1),right=choice('目标版本',0);
      function renderDiff() {
        const a=rows[left.value],b=rows[right.value];
        if(a===b){ diff.textContent='请选择两个不同版本。'; return; }
        const fields={revision:'修订标识',sourceJob:'来源作业',status:'仓库状态',notes:'备注'};
        diff.innerHTML=table(['差异项',show(a.version),show(b.version)],Object.entries(fields)
          .filter(([key])=>a[key]!==b[key]).map(([key,title])=>[title,show(a[key]),show(b[key])]),'所选版本的登记字段相同。');
      }
      node.append(tools,diff); renderDiff();
    });
  }
  if(host('catalog')){
    load(host('catalog'),'/api/models','items',items=>{
      host('catalog').innerHTML=table(['模型','版本数量','创建时间','操作'],items.map(m=>[
        show(m.name),show(m.versionCount),date(m.createdAt),
        '<a href="/model-list?model='+enc(m.name)+'#manifest">查看详情</a>'
      ]),'模型仓库暂无记录。');
    });
    const model=params.get('model');
    if(model) {
      document.querySelector('#manifest h2').textContent='模型详情 · '+model;
      versions(model,host('manifest'),false);
    } else document.getElementById('manifest').hidden=true;
  }
  if(host('revisions')){
    load(host('revisions'),'/api/models','items',items=>picker(host('revisions'),items.map(m=>[m.name,m.name]),'model','仓库模型',(name,out)=>versions(name,out,true)));
    load(host('artifacts'),'/api/v2/versions/models?limit=100','versions',items=>{
      host('artifacts').innerHTML='<p>最近 100 条校验记录，独立于上方仓库筛选。</p>'+items.map(v=>
        '<details><summary>'+show(v.modelName)+' · '+show(v.versionId)+' · '+status(v.status)+'</summary>'+
        '<pre>'+esc(JSON.stringify(v,null,2))+'</pre></details>').join('')+(items.length?'':'暂无校验记录。');
    });
  }
})();
