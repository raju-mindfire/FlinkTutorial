// PropertyStream dashboard - vanilla JS, polls the API every 5 s (the API answers from Redis).
const REFRESH_MS = 5000;
const state = {
  minutes: 60,
  selected: null,                         // property id
  open: { List: false, Room: false },     // expanded sections
  interval: { List: 'minute', Room: 'minute' },
  userDate: new Date().toISOString().slice(0, 10),
  openUser: null,
};

const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const fmt = (n) => (n ?? 0).toLocaleString();
const money = (n) => (n == null ? '–' : Number(n).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 }));
const time = (iso) => (iso ? new Date(iso).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' }) : '–');
const dateTime = (iso) => (iso ? new Date(iso).toLocaleString([], { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' }) : '–');

async function api(path) {
  const r = await fetch(path);
  if (!r.ok) throw new Error(`${path}: ${r.status}`);
  return r.json();
}

// ------------------------------------------------------------------ tiles
async function loadTiles(props) {
  const s = await api('/api/stats');
  const c = s.counters || {};
  const rec = s.reconciler || {};
  const valid = c.valid || 0, invalid = c.invalid || 0;
  const reasons = Object.entries(s.invalidReasons || {}).sort((a, b) => b[1] - a[1]).slice(0, 2)
    .map(([k, v]) => `${k} ${fmt(v)}`).join(' · ');
  const tiles = [
    ['Views in window', fmt(props.totalViews), `${fmt(props.properties.length)} properties · ${props.minutes} min`],
    ['Events accepted', fmt(valid), 'validated + standardized by Flink'],
    ['Events rejected', fmt(invalid), reasons || 'none so far'],
    ['Late events', fmt(c.late || 0), 'after the window closed: the reconciler counts them'],
    ['Raw logs archived', fmt(c.archived || 0), 'MongoDB raw_logs, stored as received'],
    ['Last reconcile', rec.lastRunAt ? time(rec.lastRunAt) : 'pending',
      rec.lastRunAt ? `${fmt(+rec.corrected)} corrected · ${fmt(+rec.created)} new · Δ ${(+rec.countDelta >= 0 ? '+' : '') + fmt(+rec.countDelta)} views` : 'runs every 10 min'],
  ];
  $('tiles').innerHTML = tiles.map(([l, v, n]) =>
    `<div class="tile"><div class="label">${esc(l)}</div><div class="value">${esc(v)}</div><div class="note">${esc(n)}</div></div>`).join('');
}

// ------------------------------------------------------------------ 1. properties
async function loadProperties() {
  const d = await api(`/api/properties?minutes=${state.minutes}`);
  $('propSource').textContent = `from ${d.source}`;
  const max = Math.max(1, ...d.properties.map((p) => p.total));
  $('propRows').innerHTML = d.properties.map((p, i) => `
    <tr class="clickable ${p.propertyId === state.selected ? 'selected' : ''}" data-pid="${p.propertyId}">
      <td class="muted">${i + 1}</td>
      <td><b>${p.propertyId}</b></td>
      <td class="num">${fmt(p.List)}</td>
      <td class="num">${fmt(p.Room)}</td>
      <td class="num"><b>${fmt(p.total)}</b></td>
      <td><div class="mix" title="List ${p.List} · Room ${p.Room}">
        ${p.List ? `<span class="l" style="width:${(p.List / max) * 100}%"></span>` : ''}
        ${p.Room ? `<span class="r" style="width:${(p.Room / max) * 100}%"></span>` : ''}
      </div></td>
    </tr>`).join('') || `<tr><td colspan="6" class="muted">No views yet in this window - Flink writes each minute once it closes.</td></tr>`;
  return d;
}

$('propRows').addEventListener('click', (e) => {
  const tr = e.target.closest('tr[data-pid]');
  if (!tr) return;
  state.selected = +tr.dataset.pid;
  state.open = { List: false, Room: false };
  document.querySelectorAll('#propRows tr').forEach((r) => r.classList.toggle('selected', r === tr));
  renderDetailShell();
  loadDetail();
});
$('windowSel').addEventListener('change', (e) => { state.minutes = +e.target.value; refresh(); });

// ------------------------------------------------------------------ 2/3. property detail
function renderDetailShell() {
  const pid = state.selected;
  $('detailTitle').textContent = `Property ${pid}`;
  $('detailBody').innerHTML = `
    <div class="counts">
      <div class="tile"><div class="label"><span class="legend"><span><i style="background:var(--series-list)"></i>List page views</span></span></div><div class="value" id="cntList">–</div><div class="note" id="cntWin"></div></div>
      <div class="tile"><div class="label"><span class="legend"><span><i style="background:var(--series-room)"></i>Room page views</span></span></div><div class="value" id="cntRoom">–</div><div class="note">same window</div></div>
    </div>
    ${['List', 'Room'].map((page) => `
      <details class="section" data-page="${page}" ${state.open[page] ? 'open' : ''}>
        <summary><span class="chev">▶</span><span class="swatch" style="background:var(--series-${page.toLowerCase()})"></span>
          <b>${page} page</b><span class="muted" id="sum${page}"></span></summary>
        <div class="inner">
          <div style="display:flex;align-items:center;gap:10px;flex-wrap:wrap">
            <h3 style="flex:1">Average price by ${state.interval[page] === 'minute' ? 'minute (last hour)' : 'hour (last 24 h)'}</h3>
            <div class="seg" data-page="${page}">
              <button data-iv="minute" class="${state.interval[page] === 'minute' ? 'on' : ''}">Minute</button>
              <button data-iv="hour" class="${state.interval[page] === 'hour' ? 'on' : ''}">Hour</button>
            </div>
          </div>
          <div class="chart" id="chart${page}"></div>
          <h3>Users who opened this ${page.toLowerCase()} page <span class="muted" style="font-weight:400">· select a user for their events</span></h3>
          <div class="subtable"><table><thead><tr><th>User</th><th>Name</th><th class="num">Views</th><th>Last seen</th></tr></thead><tbody id="users${page}"></tbody></table></div>
        </div>
      </details>`).join('')}`;

  $('detailBody').querySelectorAll('details.section').forEach((det) => {
    det.addEventListener('toggle', () => {
      state.open[det.dataset.page] = det.open;
      if (det.open) loadSection(det.dataset.page);
    });
  });
  $('detailBody').querySelectorAll('.seg').forEach((seg) => {
    seg.addEventListener('click', (e) => {
      const b = e.target.closest('button[data-iv]');
      if (!b) return;
      const page = seg.dataset.page;
      state.interval[page] = b.dataset.iv;
      seg.querySelectorAll('button').forEach((x) => x.classList.toggle('on', x === b));
      seg.previousElementSibling.textContent = `Average price by ${b.dataset.iv === 'minute' ? 'minute (last hour)' : 'hour (last 24 h)'}`;
      loadSection(page);
    });
  });
  ['List', 'Room'].forEach((page) => {
    $(`users${page}`).addEventListener('click', (e) => {
      const tr = e.target.closest('tr[data-uid]');
      if (tr) openEvents({ propertyId: state.selected, userId: +tr.dataset.uid, page }, `Property ${state.selected} · ${page} · user ${tr.dataset.uid}`);
    });
  });
}

async function loadDetail() {
  const pid = state.selected;
  if (pid == null) return;
  const d = await api(`/api/properties/${pid}?minutes=${state.minutes}`);
  if (pid !== state.selected) return;
  $('cntList').textContent = fmt(d.List);
  $('cntRoom').textContent = fmt(d.Room);
  $('cntWin').textContent = `${d.minutes} min window`;
  $('detailSource').textContent = `from ${d.source}`;
  for (const page of ['List', 'Room']) if (state.open[page]) loadSection(page);
}

async function loadSection(page) {
  const pid = state.selected;
  const iv = state.interval[page];
  const d = await api(`/api/properties/${pid}/pages/${page}?interval=${iv}`);
  if (pid !== state.selected || iv !== state.interval[page]) return;
  $(`sum${page}`).textContent = ` · ${fmt(d.total)} views · ${d.users.length} users (${iv === 'minute' ? 'last hour' : 'last 24 h'})`;
  renderBars($(`chart${page}`), d.series, page, iv, (pt) => {
    const step = iv === 'minute' ? 60000 : 3600000;
    openEvents({ propertyId: pid, page, fromMs: pt.tMs, toMs: pt.tMs + step },
      `Property ${pid} · ${page} · ${iv === 'minute' ? time(pt.t) : dateTime(pt.t)}`);
  });
  $(`users${page}`).innerHTML = d.users.map((u) => `
    <tr class="clickable" data-uid="${u.id}"><td>${u.id}</td><td>${esc(u.name)}</td><td class="num">${fmt(u.count)}</td><td>${time(u.lastSeen)}</td></tr>`).join('')
    || `<tr><td colspan="4" class="muted">No ${page.toLowerCase()} views in this period.</td></tr>`;
}

// Bar chart: average price per interval. One series, colored by page type.
function renderBars(el, points, page, iv, onClick) {
  const W = Math.max(320, el.clientWidth || 600), H = 220;
  const m = { t: 10, r: 8, b: 24, l: 52 };
  const iw = W - m.l - m.r, ih = H - m.t - m.b;
  const vals = points.filter((p) => p.avgPrice != null).map((p) => p.avgPrice);
  if (!vals.length) {
    el.innerHTML = `<div class="muted" style="padding:30px 0;text-align:center">No ${page.toLowerCase()} views in this period.</div>`;
    return;
  }
  const maxV = niceMax(Math.max(...vals));
  const n = points.length;
  const slot = iw / n;
  const gap = Math.min(2, slot * 0.25);
  const bw = Math.max(1, slot - gap);
  const y = (v) => m.t + ih - (v / maxV) * ih;
  const color = `var(--series-${page.toLowerCase()})`;
  const ticks = [0, 0.25, 0.5, 0.75, 1].map((f) => maxV * f);
  const labelEvery = iv === 'minute' ? 10 : 4;

  let svg = `<svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="none" role="img" aria-label="Average ${page} price by ${iv}">`;
  svg += `<g class="axis">`;
  for (const t of ticks) {
    svg += `<line class="gridline" x1="${m.l}" x2="${W - m.r}" y1="${y(t)}" y2="${y(t)}"/>`;
    svg += `<text x="${m.l - 6}" y="${y(t) + 4}" text-anchor="end">${t.toLocaleString(undefined, { maximumFractionDigits: maxV >= 20 ? 0 : 2 })}</text>`;
  }
  points.forEach((p, i) => {
    const d = new Date(p.t);
    const isLabel = iv === 'minute' ? d.getUTCMinutes() % labelEvery === 0 : d.getUTCHours() % labelEvery === 0;
    if (isLabel) svg += `<text x="${m.l + i * slot + slot / 2}" y="${H - 6}" text-anchor="middle">${d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}</text>`;
  });
  svg += `</g>`;
  points.forEach((p, i) => {
    if (p.avgPrice == null) return;
    const x = m.l + i * slot + gap / 2, top = y(p.avgPrice), h = m.t + ih - top;
    const r = Math.min(4, bw / 2, h);
    // rounded data-end, square at the baseline
    const path = `M${x},${m.t + ih} V${top + r} Q${x},${top} ${x + r},${top} H${x + bw - r} Q${x + bw},${top} ${x + bw},${top + r} V${m.t + ih} Z`;
    svg += `<path class="bar" data-i="${i}" d="${path}" fill="${color}"/>`;
    // wider invisible hit target
    svg += `<rect class="hit" data-i="${i}" x="${m.l + i * slot}" y="${m.t}" width="${slot}" height="${ih}" fill="transparent" style="cursor:pointer"/>`;
  });
  svg += `</svg>`;
  el.innerHTML = svg + `<div class="tooltip" style="display:none"></div>`;

  const tip = el.querySelector('.tooltip');
  const svgEl = el.querySelector('svg');
  el.querySelectorAll('.hit').forEach((h) => {
    const p = points[+h.dataset.i];
    if (p.avgPrice == null) { h.remove(); return; }
    h.addEventListener('mouseenter', () => {
      el.querySelector(`.bar[data-i="${h.dataset.i}"]`)?.classList.add('hl');
      tip.innerHTML = `<b>${iv === 'minute' ? time(p.t) : dateTime(p.t)}</b><br>
        Avg price <b>${money(p.avgPrice)}</b><br>
        <span class="muted">Min ${money(p.minPrice)} · Max ${money(p.maxPrice)}</span><br>
        <span class="muted">${fmt(p.count)} views · select for events</span>`;
      tip.style.display = 'block';
    });
    h.addEventListener('mousemove', (ev) => {
      const box = el.getBoundingClientRect();
      let left = ev.clientX - box.left + 12;
      if (left + tip.offsetWidth > box.width) left = ev.clientX - box.left - tip.offsetWidth - 12;
      tip.style.left = `${left}px`;
      tip.style.top = `${Math.max(0, ev.clientY - box.top - 40)}px`;
    });
    h.addEventListener('mouseleave', () => {
      tip.style.display = 'none';
      el.querySelector(`.bar[data-i="${h.dataset.i}"]`)?.classList.remove('hl');
    });
    h.addEventListener('click', () => onClick(p));
  });
  svgEl.style.height = `${H}px`;
}

function niceMax(v) {
  const p = 10 ** Math.floor(Math.log10(v || 1));
  for (const f of [1, 1.2, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10]) if (f * p >= v) return f * p;
  return 10 * p;
}

// ------------------------------------------------------------------ 4. users
async function loadUsers() {
  const d = await api(`/api/users?date=${state.userDate}`);
  $('userSource').textContent = `from ${d.source}`;
  $('userRows').innerHTML = d.users.map((u) => `
    <tr class="clickable ${state.openUser === u.userId ? 'selected' : ''}" data-uid="${u.userId}">
      <td>${u.userId}</td><td>${esc(u.name)}</td>
      <td class="num"><b>${fmt(u.distinctProperties)}</b></td><td class="num">${fmt(u.visits)}</td>
      <td>${time(u.firstSeen)}</td><td>${time(u.lastSeen)}</td>
      <td style="white-space:normal">${state.openUser === u.userId
        ? u.properties.map((p) => `<span class="pill" data-pid="${p.propertyId}" data-uid="${u.userId}" title="List ${p.List} · Room ${p.Room}">${p.propertyId} · ${p.total}</span>`).join('')
        : `<span class="muted">${u.properties.slice(0, 4).map((p) => p.propertyId).join(', ')}${u.properties.length > 4 ? ` +${u.properties.length - 4}` : ''}</span>`}</td>
    </tr>`).join('') || `<tr><td colspan="7" class="muted">No user activity on ${esc(d.date)}.</td></tr>`;
}

$('userRows').addEventListener('click', (e) => {
  const pill = e.target.closest('.pill');
  if (pill) {
    openEvents({ userId: +pill.dataset.uid, propertyId: +pill.dataset.pid }, `User ${pill.dataset.uid} · property ${pill.dataset.pid}`);
    return;
  }
  const tr = e.target.closest('tr[data-uid]');
  if (!tr) return;
  state.openUser = state.openUser === +tr.dataset.uid ? null : +tr.dataset.uid;
  loadUsers();
});
$('userDate').value = state.userDate;
$('userDate').addEventListener('change', (e) => { state.userDate = e.target.value; state.openUser = null; loadUsers(); });

// ------------------------------------------------------------------ invalid + reconciler
async function loadInvalid() {
  const d = await api('/api/invalid?limit=25');
  $('invalidRows').innerHTML = d.events.map((e) => `
    <tr class="clickable" data-eid="${esc(e.eventId)}"><td>${time(e.detectedAt)}</td><td class="bad">${esc(e.reason)}</td>
    <td style="max-width:420px;overflow:hidden;text-overflow:ellipsis"><code>${esc(e.raw)}</code></td></tr>`).join('')
    || `<tr><td colspan="3" class="muted">Nothing rejected yet.</td></tr>`;
}
$('invalidRows').addEventListener('click', (e) => {
  const tr = e.target.closest('tr[data-eid]');
  if (tr) { openModal('Rejected event', ''); showEvent(tr.dataset.eid); }
});

async function loadRuns() {
  const d = await api('/api/reconciler/runs?limit=12');
  $('runRows').innerHTML = d.runs.map((r) => `
    <tr><td>${dateTime(r.finishedAt)}</td><td class="num">${fmt(r.rawLogsInWindow)}</td><td class="num">${fmt(r.minutesRecomputed)}</td>
    <td class="num">${fmt(r.created)}</td><td class="num">${fmt(r.corrected)}</td><td class="num">${fmt(r.deleted)}</td>
    <td class="num">${r.countDelta > 0 ? '+' : ''}${fmt(r.countDelta)}</td></tr>`).join('')
    || `<tr><td colspan="7" class="muted">First run at the next 10-minute mark.</td></tr>`;
}

// ------------------------------------------------------------------ 5. JSON drill-down
function openModal(title, source) {
  $('modalTitle').textContent = title;
  $('modalSource').textContent = source;
  $('modalRows').innerHTML = '';
  $('modalJson').innerHTML = '<p class="muted">Select an event to see its exact JSON.</p>';
  $('modalBack').classList.add('open');
}
function closeModal() { $('modalBack').classList.remove('open'); }
$('modalClose').addEventListener('click', closeModal);
$('modalBack').addEventListener('click', (e) => { if (e.target === $('modalBack')) closeModal(); });
document.addEventListener('keydown', (e) => { if (e.key === 'Escape') closeModal(); });

async function openEvents(filter, title) {
  openModal(title, 'loading…');
  const qs = new URLSearchParams(Object.entries(filter).filter(([, v]) => v != null)).toString();
  const d = await api(`/api/events?${qs}&limit=100`);
  $('modalSource').textContent = `${d.events.length} events · from ${d.source}`;
  $('modalRows').innerHTML = d.events.map((e) => `
    <tr class="clickable" data-eid="${esc(e.eventId)}"><td>${esc(e.eventTime.replace('T', ' ').replace('Z', ''))}</td>
    <td>${e.page}</td><td>${esc(e.userName)} <span class="muted">${e.userId}</span></td><td class="num">${money(e.price)}</td></tr>`).join('')
    || `<tr><td colspan="4" class="muted">No events found.</td></tr>`;
  const first = $('modalRows').querySelector('tr[data-eid]');
  if (first) { first.classList.add('selected'); showEvent(first.dataset.eid); }
}
$('modalRows').addEventListener('click', (e) => {
  const tr = e.target.closest('tr[data-eid]');
  if (!tr) return;
  $('modalRows').querySelectorAll('tr').forEach((r) => r.classList.toggle('selected', r === tr));
  showEvent(tr.dataset.eid);
});

async function showEvent(id) {
  $('modalJson').innerHTML = '<p class="muted">Loading…</p>';
  const d = await api(`/api/events/${encodeURIComponent(id)}`);
  let pretty;
  try { pretty = JSON.stringify(JSON.parse(d.rawText), null, 2); } catch { pretty = d.rawText; }
  $('modalJson').innerHTML = `
    <h3 style="margin:0">Event ${esc(d.eventId)} ${d.invalidReason ? `<span class="bad">· rejected: ${esc(d.invalidReason)}</span>` : `<span class="ok">· valid</span>`}</h3>
    <p class="muted" style="margin:4px 0 0">${d.kafka ? `Kafka partition ${d.kafka.partition}, offset ${d.kafka.offset} · archived ${esc(dateTime(d.ingestedAt))}` : ''}</p>
    <h3>Exact JSON as received (MongoDB raw_logs)</h3>
    <pre>${esc(pretty)}</pre>
    ${d.standardized ? `<h3>Standardized by the pipeline</h3><pre>${esc(JSON.stringify(d.standardized, null, 2))}</pre>` : ''}`;
}

// ------------------------------------------------------------------ refresh loop
async function refresh() {
  try {
    const props = await loadProperties();
    await Promise.all([
      loadTiles(props),
      loadDetail(),
      state.userDate === new Date().toISOString().slice(0, 10) ? loadUsers() : Promise.resolve(),
      loadInvalid(),
      loadRuns(),
    ]);
    $('liveDot').classList.remove('stale');
    $('liveText').textContent = `updated ${new Date().toLocaleTimeString()}`;
  } catch (err) {
    console.error(err);
    $('liveDot').classList.add('stale');
    $('liveText').textContent = `refresh failed - retrying`;
  }
}

loadUsers();
refresh();
setInterval(refresh, REFRESH_MS);
