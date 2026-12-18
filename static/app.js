(() => {
  'use strict';

  const state = {
    status: null,
    ws: null,
    cooldownTimer: null,
    urlPreviewTimer: null,
  };

  const $ = (id) => document.getElementById(id);

  function escapeHtml(str) {
    return String(str ?? '')
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#039;');
  }

  function toast(message, kind = 'info') {
    const container = $('toast-container');
    const colors = {
      info: 'border-slate-700 bg-slate-900 text-slate-100',
      success: 'border-emerald-500/50 bg-emerald-950/90 text-emerald-100',
      warn: 'border-amber-500/50 bg-amber-950/90 text-amber-100',
      error: 'border-rose-500/60 bg-rose-950/95 text-rose-100',
    };
    const el = document.createElement('div');
    el.className = `rounded-lg border px-3.5 py-2.5 text-xs font-medium shadow-xl transition-opacity ${colors[kind] || colors.info}`;
    el.textContent = message;
    container.appendChild(el);
    setTimeout(() => {
      el.style.opacity = '0';
      setTimeout(() => el.remove(), 250);
    }, 3600);
  }

  async function api(path, options = {}) {
    const res = await fetch(path, {
      headers: { 'Content-Type': 'application/json', ...(options.headers || {}) },
      ...options,
    });
    const contentType = res.headers.get('content-type') || '';
    const body = contentType.includes('application/json') ? await res.json() : await res.text();
    if (!res.ok) {
      const detail = typeof body === 'object' && body !== null ? body.detail : body;
      const err = new Error(
        typeof detail === 'object' && detail !== null
          ? detail.message || JSON.stringify(detail)
          : String(detail || `HTTP ${res.status}`)
      );
      err.status = res.status;
      err.detail = detail;
      throw err;
    }
    return body;
  }

  function formatBytes(bytes) {
    if (!bytes) return '0 B';
    const units = ['B', 'KB', 'MB', 'GB'];
    let val = bytes;
    let idx = 0;
    while (val >= 1024 && idx < units.length - 1) {
      val /= 1024;
      idx += 1;
    }
    return `${val.toFixed(idx === 0 ? 0 : 1)} ${units[idx]}`;
  }

  function formatDuration(sec) {
    const s = Math.max(0, Math.floor(sec));
    const m = Math.floor(s / 60);
    const rem = s % 60;
    return `${String(m).padStart(2, '0')}:${String(rem).padStart(2, '0')}`;
  }

  function switchTab(tabId) {
    document.querySelectorAll('.tab-btn').forEach((btn) => {
      const active = btn.dataset.tab === tabId;
      btn.setAttribute('aria-selected', active ? 'true' : 'false');
    });
    document.querySelectorAll('.tab-panel').forEach((panel) => {
      panel.classList.toggle('hidden', panel.id !== tabId);
    });
  }

  // ------------------------------------------------------------------
  // Render Status, Auth Gate, Circuit Breaker & Usage
  // ------------------------------------------------------------------
  function renderAuth(auth) {
    if (!auth) return;
    const badge = $('auth-badge');
    const badgeText = $('auth-badge-text');
    const btnSignIn = $('btn-sign-in');
    const gateBanner = $('auth-gate-banner');

    badge.className = 'inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-xs font-semibold';
    if (auth.status === 'authenticated') {
      badge.classList.add('border-emerald-500/30', 'bg-emerald-500/10', 'text-emerald-300');
      badgeText.textContent = auth.user_id ? `Signed In (${auth.user_id})` : 'Signed In';
      badge.querySelector('span').className = 'h-2 w-2 rounded-full bg-emerald-400';
      btnSignIn.classList.add('hidden');
      gateBanner.classList.add('hidden');
    } else if (auth.status === 'signing_in' || auth.status === 'verifying') {
      badge.classList.add('border-sky-500/30', 'bg-sky-500/10', 'text-sky-300');
      badgeText.textContent = auth.status === 'signing_in' ? 'Signing In...' : 'Verifying...';
      badge.querySelector('span').className = 'h-2 w-2 animate-pulse rounded-full bg-sky-400';
      btnSignIn.classList.add('hidden');
      gateBanner.classList.remove('hidden');
    } else {
      badge.classList.add('border-amber-500/30', 'bg-amber-500/10', 'text-amber-300');
      badgeText.textContent = 'Not Signed In';
      badge.querySelector('span').className = 'h-2 w-2 rounded-full bg-amber-400';
      btnSignIn.classList.remove('hidden');
      gateBanner.classList.remove('hidden');
    }
    syncActionLocks();
  }

  function renderCircuitBreaker(cb) {
    const banner = $('circuit-breaker-banner');
    if (!cb || !cb.tripped) {
      banner.classList.add('hidden');
    } else {
      banner.classList.remove('hidden');
      $('cb-reason').textContent = cb.reason || 'Safety checkpoint or account warning triggered.';
      $('cb-timestamp').textContent = cb.tripped_at ? `Triggered: ${cb.tripped_at}` : '';
      const link = $('cb-screenshot-link');
      if (cb.screenshot) {
        link.href = `/api/logs/screenshots/${encodeURIComponent(cb.screenshot)}`;
        link.classList.remove('hidden');
      } else {
        link.classList.add('hidden');
      }
    }
    syncActionLocks();
  }

  function renderUsage(usage) {
    if (!usage) return;
    $('usage-counter').textContent = `${usage.graphql_requests} / ${usage.daily_cap}`;
    $('usage-counter').className = `mono-font text-xs font-bold ${
      usage.cap_reached ? 'text-rose-400' : 'text-white'
    }`;
    if (document.activeElement !== $('input-daily-cap')) {
      $('input-daily-cap').value = usage.daily_cap;
    }
    $('stat-posts-today').textContent = usage.posts_collected ?? 0;
    $('stat-comments-today').textContent = usage.comments_collected ?? 0;
    syncActionLocks();
  }

  function syncActionLocks() {
    const st = state.status;
    if (!st) return;
    const locked =
      !st.auth?.authenticated ||
      Boolean(st.circuit_breaker?.tripped) ||
      Boolean(st.usage?.cap_reached) ||
      Boolean(st.busy);

    document.querySelectorAll('.crawler-action-btn').forEach((btn) => {
      btn.disabled = locked;
    });
  }

  function renderCooldown(rotation) {
    if (!rotation) return;
    if (state.cooldownTimer) {
      clearInterval(state.cooldownTimer);
      state.cooldownTimer = null;
    }
    let remaining = Number(rotation.cooldown_remaining_seconds || 0);

    const updateUi = () => {
      const pill = $('cooldown-pill');
      const warnBox = $('cooldown-warning-box');
      if (remaining > 0) {
        pill.textContent = `Cooldown ${formatDuration(remaining)}`;
        pill.className =
          'mono-font rounded-full border border-amber-500/40 bg-amber-500/15 px-2.5 py-0.5 text-[11px] font-semibold text-amber-300';
        warnBox.classList.remove('hidden');
        $('cooldown-warning-text').textContent =
          `A keyword discovery run occurred recently. ${formatDuration(remaining)} remaining in the recommended 1-hour cooldown before running Discovery Test-Crawl.`;
      } else {
        pill.textContent = 'Cooldown Ready';
        pill.className =
          'mono-font rounded-full border border-emerald-500/30 bg-emerald-500/10 px-2.5 py-0.5 text-[11px] font-semibold text-emerald-300';
        warnBox.classList.add('hidden');
      }
    };

    updateUi();
    if (remaining > 0) {
      state.cooldownTimer = setInterval(() => {
        remaining -= 1;
        updateUi();
        if (remaining <= 0) {
          clearInterval(state.cooldownTimer);
          state.cooldownTimer = null;
        }
      }, 1000);
    }
  }

  function renderKeywords(rotation) {
    if (!rotation) return;
    $('rotation-cursor-badge').textContent = `Cursor: ${rotation.next_index} / ${rotation.total_rotating}`;
    $('total-keywords-badge').textContent = `${rotation.total_keywords} keywords`;

    const todayList = $('todays-keywords-list');
    todayList.innerHTML = (rotation.todays_keywords || [])
      .map((kw, i) => {
        const tag =
          i === 0
            ? '<span class="rounded bg-emerald-500/20 px-1.5 py-0.5 text-[10px] font-semibold text-emerald-300">ANCHOR</span>'
            : `<span class="mono-font text-[10px] text-slate-400">#${i}</span>`;
        return `<li class="flex items-center justify-between gap-2 rounded bg-slate-900/80 px-2 py-1"><span>${escapeHtml(kw)}</span>${tag}</li>`;
      })
      .join('');

    const grid = $('keyword-queue-grid');
    grid.innerHTML = (rotation.keywords_status || [])
      .map((item) => {
        const isAnchor = item.role === 'anchor';
        const isToday = item.role === 'today';
        let rolePill = '<span class="rounded border border-slate-700 bg-slate-800 px-1.5 py-0.5 text-[10px] font-semibold text-slate-400">QUEUED</span>';
        if (isAnchor) {
          rolePill = '<span class="rounded border border-emerald-500/40 bg-emerald-500/15 px-1.5 py-0.5 text-[10px] font-semibold text-emerald-300">ANCHOR #1</span>';
        } else if (isToday) {
          rolePill = `<span class="rounded border border-sky-500/40 bg-sky-500/15 px-1.5 py-0.5 text-[10px] font-semibold text-sky-300">TODAY #${item.batch_position}</span>`;
        }

        const priorityBtn = isAnchor
          ? ''
          : `<button type="button" data-kw-prioritize="${escapeHtml(item.keyword)}" class="rounded border border-slate-700 bg-slate-800 px-2 py-0.5 text-[11px] font-medium text-sky-300 hover:bg-slate-700">Prioritize</button>`;
        const removeBtn = isAnchor
          ? ''
          : `<button type="button" data-kw-remove="${escapeHtml(item.keyword)}" class="rounded border border-slate-700 bg-slate-800 px-2 py-0.5 text-[11px] font-medium text-rose-300 hover:border-rose-500/40 hover:bg-rose-950/40">Remove</button>`;

        return `
          <div class="flex items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 px-3 py-1.5 text-xs">
            <div class="flex items-center gap-2 min-w-0">
              ${rolePill}
              <span class="truncate font-medium text-slate-100">${escapeHtml(item.keyword)}</span>
            </div>
            <div class="flex shrink-0 items-center gap-1.5">
              ${priorityBtn}
              ${removeBtn}
            </div>
          </div>
        `;
      })
      .join('');
  }

  function applyStatusSnapshot(st) {
    state.status = st;
    renderAuth(st.auth);
    renderCircuitBreaker(st.circuit_breaker);
    renderUsage(st.usage);
    renderKeywords(st.rotation);
    renderCooldown(st.rotation);
    $('stat-seen-total').textContent = st.seen_posts_total ?? 0;
    $('stat-exports-count').textContent = st.exports_count ?? 0;
    if (st.current_run) {
      renderProgress(st.current_run);
    }
  }

  // ------------------------------------------------------------------
  // Tab 2: URL Classifier, Focus Sources, Private Candidates & Scorer
  // ------------------------------------------------------------------
  async function previewParsedUrls() {
    const raw = $('textarea-target-urls').value.trim();
    const container = $('parsed-url-preview');
    if (!raw) {
      container.innerHTML = '';
      return;
    }
    try {
      const res = await api('/api/targets/parse', {
        method: 'POST',
        body: JSON.stringify({ raw_urls: raw }),
      });
      const badges = (res.targets || []).map((t) => {
        const typeColors = {
          group: 'border-emerald-500/40 bg-emerald-500/10 text-emerald-300',
          page: 'border-sky-500/40 bg-sky-500/10 text-sky-300',
          profile: 'border-amber-500/40 bg-amber-500/10 text-amber-300',
        };
        return `<span class="inline-flex items-center gap-1 rounded border px-2 py-0.5 text-[11px] ${typeColors[t.source_type] || 'border-slate-700 text-slate-300'}"><strong class="uppercase">${escapeHtml(t.source_type)}</strong> <span class="mono-font">${escapeHtml(t.identifier)}</span></span>`;
      });
      const invalidBadges = (res.invalid || []).map(
        (bad) => `<span class="inline-flex items-center gap-1 rounded border border-rose-500/40 bg-rose-500/10 px-2 py-0.5 text-[11px] text-rose-300">INVALID: ${escapeHtml(bad)}</span>`
      );
      container.innerHTML = [...badges, ...invalidBadges].join('');
    } catch {
      // Ignore transient typing error
    }
  }

  async function loadFocusSources() {
    const sources = await api('/api/focus-sources');
    const container = $('focus-sources-list');
    if (!sources.length) {
      container.innerHTML = '<div class="rounded-lg border border-dashed border-slate-800 p-4 text-center text-xs text-slate-500">No Focus sources saved yet. Save approved Groups, Pages, or Profiles above.</div>';
      return;
    }
    container.innerHTML = sources
      .map((src) => {
        const typeClass =
          src.source_type === 'group'
            ? 'text-emerald-300 bg-emerald-500/10 border-emerald-500/30'
            : src.source_type === 'profile'
              ? 'text-amber-300 bg-amber-500/10 border-amber-500/30'
              : 'text-sky-300 bg-sky-500/10 border-sky-500/30';
        return `
          <div class="flex items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 px-3 py-2 text-xs">
            <label class="flex min-w-0 flex-1 cursor-pointer items-center gap-2.5">
              <input type="checkbox" data-focus-select="${src.id}" ${src.enabled ? 'checked' : ''} class="h-3.5 w-3.5 rounded border-slate-700 bg-slate-900 text-sky-500" />
              <span class="rounded border px-1.5 py-0.5 text-[10px] font-semibold uppercase ${typeClass}">${escapeHtml(src.source_type)}</span>
              <div class="min-w-0">
                <div class="truncate font-semibold text-white">${escapeHtml(src.label)}</div>
                <div class="mono-font truncate text-[10px] text-slate-400">${escapeHtml(src.url)}</div>
              </div>
            </label>
            <div class="flex shrink-0 items-center gap-1.5">
              <button type="button" data-focus-delete="${src.id}" class="rounded border border-slate-700 bg-slate-800 px-2 py-1 text-[11px] text-rose-300 hover:bg-rose-950/40">Remove</button>
            </div>
          </div>
        `;
      })
      .join('');
  }

  async function loadPrivateCandidates() {
    const items = await api('/api/private-candidates');
    $('private-count-badge').textContent = items.length;
    const container = $('private-candidates-list');
    if (!items.length) {
      container.innerHTML = '<div class="text-slate-500">No rejected private groups recorded.</div>';
      return;
    }
    container.innerHTML = items
      .map(
        (item) => `
        <div class="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 px-3 py-2">
          <div class="min-w-0">
            <div class="font-semibold text-amber-300">${escapeHtml(item.detected_name || item.url)}</div>
            <div class="mono-font truncate text-[11px] text-slate-400">${escapeHtml(item.url)} &mdash; ${escapeHtml(item.reason)}</div>
          </div>
          <button type="button" data-priv-del="${item.id}" class="rounded border border-slate-700 bg-slate-800 px-2 py-1 text-[11px] text-slate-300 hover:text-rose-300">Dismiss</button>
        </div>
      `
      )
      .join('');
  }

  async function loadScores() {
    const rows = await api('/api/scores');
    const tbody = $('scorer-tbody');
    if (!rows.length) {
      tbody.innerHTML =
        '<tr><td colspan="9" class="py-5 text-center text-xs text-slate-500">Crawl candidate URLs in Tab 2 to populate the 4-Criteria Quick Scorer.</td></tr>';
      return;
    }
    tbody.innerHTML = rows
      .map((row) => {
        const urlAttr = escapeHtml(row.url);
        return `
        <tr data-score-row="${urlAttr}" data-source-name="${escapeHtml(row.source_name || '')}" data-source-type="${escapeHtml(row.source_type || 'group')}">
          <td class="py-2.5 pr-3">
            <div class="font-semibold text-white">${escapeHtml(row.source_name || row.url)}</div>
            <div class="mono-font max-w-[230px] truncate text-[10px] text-slate-400">${urlAttr}</div>
            <div class="text-[10px] text-slate-500">${escapeHtml(row.source_type)} &bull; ${row.posts_found || 0} posts</div>
          </td>
          <td class="px-2 py-2.5 text-center"><input type="checkbox" data-field="right_audience" ${row.right_audience ? 'checked' : ''} class="score-chk h-4 w-4 rounded border-slate-700 bg-slate-900 text-emerald-500" /></td>
          <td class="px-2 py-2.5 text-center"><input type="checkbox" data-field="relevant_topics" ${row.relevant_topics ? 'checked' : ''} class="score-chk h-4 w-4 rounded border-slate-700 bg-slate-900 text-emerald-500" /></td>
          <td class="px-2 py-2.5 text-center"><input type="checkbox" data-field="active" ${row.active ? 'checked' : ''} class="score-chk h-4 w-4 rounded border-slate-700 bg-slate-900 text-emerald-500" /></td>
          <td class="px-2 py-2.5 text-center"><input type="checkbox" data-field="limited_sales" ${row.limited_sales ? 'checked' : ''} class="score-chk h-4 w-4 rounded border-slate-700 bg-slate-900 text-emerald-500" /></td>
          <td class="px-2 py-2.5 text-center"><span class="score-badge mono-font rounded bg-slate-800 px-2 py-0.5 font-bold text-emerald-400">${row.score_total} / 4</span></td>
          <td class="px-2 py-2.5">
            <select data-field="decision" class="rounded border border-slate-700 bg-slate-950 px-2 py-1 text-xs text-slate-200">
              <option value="pending" ${row.decision === 'pending' ? 'selected' : ''}>Pending</option>
              <option value="approved_for_focus" ${row.decision === 'approved_for_focus' ? 'selected' : ''}>Approved (Focus)</option>
              <option value="watch" ${row.decision === 'watch' ? 'selected' : ''}>Watch</option>
              <option value="reject" ${row.decision === 'reject' ? 'selected' : ''}>Reject</option>
            </select>
          </td>
          <td class="px-2 py-2.5">
            <input type="text" data-field="notes" value="${escapeHtml(row.notes || '')}" placeholder="Notes for Jimmy & Alex..." class="w-40 rounded border border-slate-700 bg-slate-950 px-2 py-1 text-xs text-slate-200" />
          </td>
          <td class="py-2.5 pl-2 text-right">
            <div class="inline-flex items-center gap-1">
              <button type="button" data-action="save-score" class="rounded bg-emerald-600 px-2.5 py-1 text-[11px] font-semibold text-white hover:bg-emerald-500">Save</button>
              <button type="button" data-action="promote-focus" class="rounded border border-sky-500/40 bg-sky-500/10 px-2 py-1 text-[11px] font-semibold text-sky-300 hover:bg-sky-500/20">To Focus</button>
            </div>
          </td>
        </tr>`;
      })
      .join('');
  }

  // ------------------------------------------------------------------
  // Tab 3: Terminal, Exports & Runs
  // ------------------------------------------------------------------
  function appendLogLine(entry) {
    const out = $('terminal-output');
    const line = document.createElement('div');
    line.className = `log-line-${entry.level || 'INFO'} whitespace-pre-wrap break-words`;
    line.textContent = `[${entry.local_time || '--:--:--'}] [${entry.level || 'INFO'}] ${entry.message}`;
    out.appendChild(line);
    while (out.children.length > 400) {
      out.firstChild.remove();
    }
    if ($('toggle-autoscroll').checked) {
      out.scrollTop = out.scrollHeight;
    }
  }

  function renderProgress(data) {
    const dot = $('progress-status-dot');
    const label = $('progress-label');
    const bar = $('progress-bar');
    const pct = $('progress-percent');

    if (!data) return;
    const percentVal = data.percent ?? 0;
    bar.style.width = `${percentVal}%`;
    pct.textContent = `${percentVal}%`;
    label.textContent = `${data.phase}: ${data.label}`;

    dot.className = 'h-2.5 w-2.5 rounded-full';
    if (data.status === 'running') {
      dot.classList.add('animate-pulse', 'bg-emerald-400');
      bar.className = 'h-full rounded-full bg-emerald-500 transition-all duration-300';
    } else if (data.status === 'circuit_breaker' || data.status === 'error' || data.status === 'rate_limited') {
      dot.classList.add('bg-rose-500');
      bar.className = 'h-full rounded-full bg-rose-500 transition-all duration-300';
    } else {
      dot.classList.add('bg-sky-400');
      bar.className = 'h-full rounded-full bg-sky-500 transition-all duration-300';
    }
  }

  async function loadExports() {
    const items = await api('/api/exports');
    $('stat-exports-count').textContent = items.length;
    const container = $('exports-list');
    if (!items.length) {
      container.innerHTML =
        '<div class="rounded-lg border border-dashed border-slate-800 p-5 text-center text-xs text-slate-500">No ZIP exports yet. Run a crawl or export Handoff Scores.</div>';
      return;
    }
    container.innerHTML = items
      .map(
        (item) => `
        <div class="flex items-center justify-between gap-2 rounded-lg border border-slate-800 bg-slate-950/70 px-3 py-2 text-xs">
          <div class="min-w-0">
            <div class="mono-font truncate font-semibold text-white">${escapeHtml(item.filename)}</div>
            <div class="text-[11px] text-slate-400">${formatBytes(item.size_bytes)} &bull; ${escapeHtml(item.created_at.slice(0, 19).replace('T', ' '))} UTC</div>
          </div>
          <a href="/api/exports/${encodeURIComponent(item.filename)}" download class="shrink-0 rounded-md bg-emerald-600 px-2.5 py-1 text-[11px] font-semibold text-white hover:bg-emerald-500">Download</a>
        </div>
      `
      )
      .join('');
  }

  async function loadRuns() {
    const runs = await api('/api/runs');
    const tbody = $('runs-tbody');
    if (!runs.length) {
      tbody.innerHTML = '<tr><td colspan="8" class="py-4 text-center text-slate-500">No crawl runs recorded yet.</td></tr>';
      return;
    }
    tbody.innerHTML = runs
      .map((r) => {
        const statusColor =
          r.status === 'completed'
            ? 'text-emerald-300'
            : r.status === 'running'
              ? 'text-sky-300'
              : 'text-rose-300';
        const zipCell = r.zip_filename
          ? `<a href="/api/exports/${encodeURIComponent(r.zip_filename)}" class="mono-font text-sky-400 underline">${escapeHtml(r.zip_filename)}</a>`
          : '<span class="text-slate-500">-</span>';
        return `
        <tr>
          <td class="mono-font py-2 pr-3 text-slate-300">${escapeHtml(r.run_id)}</td>
          <td class="px-2 py-2 text-slate-200">${escapeHtml(r.run_type)}</td>
          <td class="px-2 py-2 font-semibold ${statusColor}">${escapeHtml(r.status)}</td>
          <td class="mono-font px-2 py-2">${r.posts_saved}</td>
          <td class="mono-font px-2 py-2">${r.comments_saved}</td>
          <td class="mono-font px-2 py-2">${r.graphql_requests}</td>
          <td class="px-2 py-2">${zipCell}</td>
          <td class="mono-font py-2 pl-2 text-slate-400">${escapeHtml((r.started_at || '').slice(0, 19).replace('T', ' '))}</td>
        </tr>`;
      })
      .join('');
  }

  async function refreshAll() {
    const st = await api('/api/status');
    applyStatusSnapshot(st);
    await Promise.all([loadFocusSources(), loadPrivateCandidates(), loadScores(), loadExports(), loadRuns()]);
  }

  // ------------------------------------------------------------------
  // WebSocket Live Stream
  // ------------------------------------------------------------------
  function connectWebSocket() {
    const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const ws = new WebSocket(`${proto}//${window.location.host}/ws/logs`);
    state.ws = ws;

    ws.onopen = () => {
      $('ws-status-pill').textContent = 'Live';
      $('ws-status-pill').className = 'rounded bg-emerald-500/20 px-2 py-0.5 text-[10px] font-semibold text-emerald-300';
    };

    ws.onmessage = (event) => {
      let msg;
      try {
        msg = JSON.parse(event.data);
      } catch {
        return;
      }

      if (msg.type === 'init') {
        if (msg.data?.status) applyStatusSnapshot(msg.data.status);
        $('terminal-output').innerHTML = '';
        (msg.data?.logs || []).forEach(appendLogLine);
      } else if (msg.type === 'log') {
        appendLogLine(msg.data);
      } else if (msg.type === 'auth_state') {
        if (state.status) state.status.auth = msg.data;
        renderAuth(msg.data);
        refreshAll().catch(() => {});
      } else if (msg.type === 'usage_update') {
        if (state.status) state.status.usage = msg.data;
        renderUsage(msg.data);
      } else if (msg.type === 'circuit_breaker') {
        if (state.status) state.status.circuit_breaker = msg.data;
        renderCircuitBreaker(msg.data);
      } else if (msg.type === 'progress') {
        renderProgress(msg.data);
      } else if (msg.type === 'run_counts') {
        $('progress-run-counts').textContent = `Posts: ${msg.data.posts} | Comments: ${msg.data.comments}`;
      } else if (msg.type === 'private_candidate') {
        loadPrivateCandidates().catch(() => {});
      } else if (msg.type === 'run_finished') {
        refreshAll().catch(() => {});
        toast(`Run finished (${msg.data.status})`, msg.data.status === 'completed' ? 'success' : 'warn');
      }
    };

    ws.onclose = () => {
      $('ws-status-pill').textContent = 'Reconnecting...';
      $('ws-status-pill').className = 'rounded bg-amber-500/20 px-2 py-0.5 text-[10px] font-semibold text-amber-300';
      setTimeout(connectWebSocket, 2500);
    };
  }

  // ------------------------------------------------------------------
  // Event Wiring
  // ------------------------------------------------------------------
  function wireEvents() {
    document.querySelectorAll('.tab-btn').forEach((btn) => {
      btn.addEventListener('click', () => switchTab(btn.dataset.tab));
    });

    const triggerSignIn = async () => {
      try {
        await api('/api/auth/login', { method: 'POST' });
        toast('Opened Camoufox window for Facebook sign-in.', 'info');
      } catch (err) {
        toast(err.message, 'error');
      }
    };
    $('btn-sign-in').addEventListener('click', triggerSignIn);
    $('btn-gate-signin').addEventListener('click', triggerSignIn);

    $('btn-verify-session').addEventListener('click', async () => {
      try {
        const res = await api('/api/auth/verify', { method: 'POST' });
        toast(res.authenticated ? 'Facebook session verified.' : 'Session is not authenticated.', res.authenticated ? 'success' : 'warn');
        await refreshAll();
      } catch (err) {
        toast(err.message, 'error');
      }
    });

    $('btn-logout').addEventListener('click', async () => {
      if (!confirm('Clear saved Facebook session in D:\\milo-crawler\\session_profile?')) return;
      try {
        await api('/api/auth/logout', { method: 'POST' });
        toast('Session cleared.', 'warn');
        await refreshAll();
      } catch (err) {
        toast(err.message, 'error');
      }
    });

    document.querySelectorAll('.cap-preset-btn').forEach((btn) => {
      btn.addEventListener('click', () => {
        $('input-daily-cap').value = btn.dataset.capPreset;
      });
    });

    $('btn-save-cap').addEventListener('click', async () => {
      const val = parseInt($('input-daily-cap').value, 10);
      if (Number.isNaN(val)) return;
      try {
        const usage = await api('/api/settings/daily-cap', {
          method: 'POST',
          body: JSON.stringify({ daily_cap: val }),
        });
        renderUsage(usage);
        toast(`Daily cap updated to ${usage.daily_cap}.`, 'success');
      } catch (err) {
        toast(err.message, 'error');
      }
    });

    $('btn-emergency-stop').addEventListener('click', async () => {
      try {
        await api('/api/crawl/stop', { method: 'POST' });
        toast('Emergency stop signal sent.', 'warn');
      } catch (err) {
        toast(err.message, 'error');
      }
    });

    $('btn-clear-cb').addEventListener('click', async () => {
      try {
        const cb = await api('/api/circuit-breaker/clear', { method: 'POST' });
        if (state.status) state.status.circuit_breaker = cb;
        renderCircuitBreaker(cb);
        toast('Safety lock cleared.', 'success');
      } catch (err) {
        toast(err.message, 'error');
      }
    });

    // Tab 1: Keywords
    $('form-add-keyword').addEventListener('submit', async (e) => {
      e.preventDefault();
      const kw = $('input-new-keyword').value.trim();
      const prioritize = $('check-new-kw-priority').checked;
      if (!kw) return;
      try {
        const rot = await api('/api/keywords', {
          method: 'POST',
          body: JSON.stringify({ keyword: kw, prioritize }),
        });
        $('input-new-keyword').value = '';
        $('check-new-kw-priority').checked = false;
        renderKeywords(rot);
        toast(`Keyword '${kw}' saved.`, 'success');
      } catch (err) {
        toast(err.message, 'error');
      }
    });

    $('keyword-queue-grid').addEventListener('click', async (e) => {
      const prioBtn = e.target.closest('[data-kw-prioritize]');
      const remBtn = e.target.closest('[data-kw-remove]');
      try {
        if (prioBtn) {
          const rot = await api('/api/keywords/prioritize', {
            method: 'POST',
            body: JSON.stringify({ keyword: prioBtn.dataset.kwPrioritize }),
          });
          renderKeywords(rot);
          toast(`Moved '${prioBtn.dataset.kwPrioritize}' to next batch.`, 'success');
        } else if (remBtn) {
          const kw = remBtn.dataset.kwRemove;
          const rot = await api(`/api/keywords?keyword=${encodeURIComponent(kw)}`, {
            method: 'DELETE',
          });
          renderKeywords(rot);
          toast(`Removed '${kw}'.`, 'info');
        }
      } catch (err) {
        toast(err.message, 'error');
      }
    });

    $('btn-run-keywords').addEventListener('click', async () => {
      try {
        await api('/api/crawl/keywords', {
          method: 'POST',
          body: JSON.stringify({ collect_comments: $('toggle-kw-comments').checked }),
        });
        switchTab('tab-terminal');
        toast('Started Discovery Keyword Batch.', 'success');
      } catch (err) {
        toast(err.message, 'error');
      }
    });

    // Tab 2: Targets & Focus
    $('textarea-target-urls').addEventListener('input', () => {
      clearTimeout(state.urlPreviewTimer);
      state.urlPreviewTimer = setTimeout(previewParsedUrls, 250);
    });

    $('btn-run-targets').addEventListener('click', async () => {
      const rawUrls = $('textarea-target-urls').value.trim();
      const mode = document.querySelector('input[name="target-crawl-mode"]:checked')?.value || 'discovery_test';
      const collectComments = $('toggle-target-comments').checked;
      const forceCooldown = $('check-override-cooldown').checked;
      if (!rawUrls) {
        toast('Paste at least one Facebook URL.', 'warn');
        return;
      }
      try {
        await api('/api/crawl/targets', {
          method: 'POST',
          body: JSON.stringify({
            raw_urls: rawUrls,
            mode,
            collect_comments: collectComments,
            force_cooldown_override: forceCooldown,
          }),
        });
        switchTab('tab-terminal');
        toast('Started Target URL crawl.', 'success');
      } catch (err) {
        toast(err.message, 'error');
      }
    });

    $('form-add-focus').addEventListener('submit', async (e) => {
      e.preventDefault();
      const url = $('input-focus-url').value.trim();
      const label = $('input-focus-label').value.trim();
      if (!url) return;
      try {
        await api('/api/focus-sources', {
          method: 'POST',
          body: JSON.stringify({ url, label: label || null }),
        });
        $('input-focus-url').value = '';
        $('input-focus-label').value = '';
        await loadFocusSources();
        toast('Saved to Focus Daily sources.', 'success');
      } catch (err) {
        toast(err.message, 'error');
      }
    });

    $('focus-sources-list').addEventListener('change', async (e) => {
      const chk = e.target.closest('[data-focus-select]');
      if (!chk) return;
      try {
        await api(`/api/focus-sources/${chk.dataset.focusSelect}`, {
          method: 'PATCH',
          body: JSON.stringify({ enabled: chk.checked }),
        });
      } catch (err) {
        toast(err.message, 'error');
      }
    });

    $('focus-sources-list').addEventListener('click', async (e) => {
      const del = e.target.closest('[data-focus-delete]');
      if (!del) return;
      try {
        await api(`/api/focus-sources/${del.dataset.focusDelete}`, { method: 'DELETE' });
        await loadFocusSources();
        toast('Focus source removed.', 'info');
      } catch (err) {
        toast(err.message, 'error');
      }
    });

    $('btn-run-focus').addEventListener('click', async () => {
      const selected = Array.from(document.querySelectorAll('[data-focus-select]:checked')).map((el) =>
        parseInt(el.dataset.focusSelect, 10)
      );
      if (!selected.length) {
        toast('Select at least one Focus source.', 'warn');
        return;
      }
      try {
        await api('/api/crawl/focus', {
          method: 'POST',
          body: JSON.stringify({ source_ids: selected, collect_comments: true }),
        });
        switchTab('tab-terminal');
        toast(`Started Focus Daily Crawl (${selected.length} sources).`, 'success');
      } catch (err) {
        toast(err.message, 'error');
      }
    });

    $('private-candidates-list').addEventListener('click', async (e) => {
      const btn = e.target.closest('[data-priv-del]');
      if (!btn) return;
      try {
        await api(`/api/private-candidates/${btn.dataset.privDel}`, { method: 'DELETE' });
        await loadPrivateCandidates();
      } catch (err) {
        toast(err.message, 'error');
      }
    });

    $('scorer-tbody').addEventListener('change', (e) => {
      if (!e.target.classList.contains('score-chk')) return;
      const tr = e.target.closest('tr');
      const checkedCount = tr.querySelectorAll('.score-chk:checked').length;
      tr.querySelector('.score-badge').textContent = `${checkedCount} / 4`;
    });

    $('scorer-tbody').addEventListener('click', async (e) => {
      const btn = e.target.closest('[data-action]');
      if (!btn) return;
      const tr = btn.closest('tr');
      const url = tr.dataset.scoreRow;
      const sourceName = tr.dataset.sourceName || null;
      const sourceType = tr.dataset.sourceType || 'group';
      const action = btn.dataset.action;

      if (action === 'save-score') {
        const payload = {
          url,
          source_name: sourceName,
          source_type: sourceType,
          right_audience: tr.querySelector('[data-field="right_audience"]').checked,
          relevant_topics: tr.querySelector('[data-field="relevant_topics"]').checked,
          active: tr.querySelector('[data-field="active"]').checked,
          limited_sales: tr.querySelector('[data-field="limited_sales"]').checked,
          decision: tr.querySelector('[data-field="decision"]').value,
          notes: tr.querySelector('[data-field="notes"]').value,
        };
        try {
          await api('/api/scores', { method: 'PUT', body: JSON.stringify(payload) });
          toast('Saved 4-Criteria score.', 'success');
        } catch (err) {
          toast(err.message, 'error');
        }
      } else if (action === 'promote-focus') {
        try {
          await api('/api/focus-sources', {
            method: 'POST',
            body: JSON.stringify({ url, label: sourceName }),
          });
          await loadFocusSources();
          toast('Promoted candidate to Focus Daily sources.', 'success');
        } catch (err) {
          toast(err.message, 'error');
        }
      }
    });

    $('btn-export-handoff').addEventListener('click', async () => {
      try {
        const res = await api('/api/scores/handoff-export', { method: 'POST' });
        await loadExports();
        switchTab('tab-terminal');
        toast(`Generated Handoff ZIP: ${res.filename}`, 'success');
      } catch (err) {
        toast(err.message, 'error');
      }
    });

    // Tab 3
    $('btn-clear-terminal').addEventListener('click', () => {
      $('terminal-output').innerHTML = '';
    });
    $('btn-refresh-exports').addEventListener('click', () => {
      loadExports().catch(() => {});
      loadRuns().catch(() => {});
    });
  }

  // Boot
  wireEvents();
  connectWebSocket();
  refreshAll().catch((err) => toast(`Initial load error: ${err.message}`, 'error'));
})();
