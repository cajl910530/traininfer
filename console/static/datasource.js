/* 数据可信度渲染约定（TrainInfer）
 *
 * 后端所有指标响应都带 `source` 字段：
 *   measured  —— 真机实测
 *   estimated —— 模型估算，必须同时展示误差区间
 *   demo      —— 演示数据，一律加水印，禁止用于任何决策展示
 *   not_collected / null —— 未采集，显示"未采集"而不是 0
 *
 * 用法：
 *   <script src="/static/datasource.js"></script>
 *   DataSource.badge(el, payload.source);
 *   el.textContent = DataSource.metric(payload.totalCost, {source: payload.source, unit: '¥'});
 *   DataSource.empty(el, payload.status);
 */
(function (global) {
  'use strict';

  var LABELS = {
    measured: '实测',
    estimated: '估算',
    demo: '演示数据',
    not_collected: '未采集'
  };

  var COLORS = {
    measured: '#059669',
    estimated: '#d97706',
    demo: '#6b7280',
    not_collected: '#9ca3af'
  };

  function normalize(source) {
    return LABELS[source] ? source : 'not_collected';
  }

  /** 生成一个可信度徽标元素。 */
  function badge(source, options) {
    var src = normalize(source);
    var el = document.createElement('span');
    el.className = 'ds-badge ds-badge-' + src;
    el.textContent = LABELS[src];
    el.title = options && options.title ? options.title : '数据来源：' + LABELS[src];
    el.style.cssText = [
      'display:inline-block',
      'margin-left:6px',
      'padding:1px 6px',
      'border-radius:8px',
      'font-size:11px',
      'line-height:16px',
      'color:#fff',
      'background:' + COLORS[src]
    ].join(';');
    return el;
  }

  /** 给元素追加徽标（幂等：重复调用会替换旧徽标）。 */
  function attach(el, source, options) {
    if (!el) return;
    var old = el.querySelector(':scope > .ds-badge');
    if (old) old.remove();
    el.appendChild(badge(source, options));
  }

  /**
   * 渲染一个指标值。
   *   value 为 null/undefined → "未采集"
   *   source 为 demo          → 追加水印
   *   options.error           → 估算值展示误差区间
   */
  function metric(value, options) {
    options = options || {};
    var source = normalize(options.source);
    if (value === null || value === undefined || value === '') {
      return '未采集';
    }
    var text;
    if (typeof value === 'number') {
      text = (options.prefix || '') + value.toLocaleString() + (options.unit || '');
      if (options.decimals !== undefined) {
        text = (options.prefix || '') + value.toFixed(options.decimals) + (options.unit || '');
      }
    } else {
      text = String(value);
    }
    if (source === 'estimated' && options.error !== undefined && options.error !== null) {
      text += ' ±' + options.error + (options.unit || '');
    }
    return text;
  }

  /** 把元素内容替换为"未采集/读取失败"占位。 */
  function empty(el, status, options) {
    if (!el) return;
    var text = '未采集';
    if (status === 'read_failed') text = '读取失败';
    else if (status === 'no_data_recorded' || status === 'no_samples_recorded'
             || status === 'no_benchmark_recorded' || status === 'no_jobs_recorded'
             || status === 'no_cost_report_today') text = '未采集';
    el.textContent = text;
    el.style.color = COLORS.not_collected;
    if (options && options.hint) el.title = options.hint;
  }

  /**
   * 页面级水印：当响应里 hasDemoData 为 true 时，在页面顶部插入醒目提示。
   * 任何展示 demo 数据的页面都必须调用。
   */
  function demoWatermark(root, hasDemoData) {
    if (!hasDemoData) return;
    var host = root || document.body;
    if (host.querySelector('.ds-demo-watermark')) return;
    var bar = document.createElement('div');
    bar.className = 'ds-demo-watermark';
    bar.textContent = '⚠ 当前页面包含演示数据（非实测），不可用于容量规划或选型决策';
    bar.style.cssText = [
      'position:sticky',
      'top:0',
      'z-index:9999',
      'padding:8px 12px',
      'background:#374151',
      'color:#fff',
      'font-size:13px',
      'text-align:center'
    ].join(';');
    host.insertBefore(bar, host.firstChild);
  }

  /** 统一处理 fetch 失败：绝不回填任何数字。 */
  function showError(el, error) {
    if (!el) return;
    el.textContent = '读取失败';
    el.style.color = COLORS.not_collected;
    if (error) el.title = String(error);
  }

  global.DataSource = {
    LABELS: LABELS,
    normalize: normalize,
    badge: badge,
    attach: attach,
    metric: metric,
    empty: empty,
    demoWatermark: demoWatermark,
    showError: showError
  };
})(window);
