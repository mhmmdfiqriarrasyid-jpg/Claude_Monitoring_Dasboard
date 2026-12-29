// @part radio — Radio Traffic: CSV upload, hourly / daily charts, Talk Group ranking and emergency follow-up
// ============================================================
// RADIO TRAFFIC (2.56.0; summary charts and repeaters: js/radio-charts.js)
// ------------------------------------------------------------
// The radio system exports one CSV row per recorded call. The page text is
// Indonesian on purpose (the owner's spec); the rest of the app is English.
//
// IDs are for the Super Admin only, on the server too. Everything the other
// accounts can read uses a neutral reference (c1, c2 …):
//   radioDays/{YYYY-MM-DD}   the calls of one date, packed (see radioPackRow)
//   radioContacts/names      reference → name to show; never an ID
//   radioIds/ids             reference → ID (owner only, firestore.rules)
//   radioFollowups/{call}    status and note of an emergency call
//
// The ID is whatever stands in the last brackets of "Nama(ID)": dispatchers
// have letters there. Letter case counts: "abc1" and "ABC1" are two IDs.
//
// Same call = same IDs, times, duration and kinds; the name is left out, since
// it can be changed in the radio system. Each distinct call keeps the highest
// number of times ONE file held it, so uploading a file again adds nothing
// while repeats inside one file still count (and are marked).
// ============================================================
const RADIO_COLUMNS = ['Caller', 'Callee', 'Call Mode', 'Call type', 'Duplex mode', 'Call priority', 'Setup time', 'Initiation time', 'Call duration'];
const RADIO_STATUS = ['Belum dicek', 'Kejadian nyata', 'Uji coba', 'Tidak sengaja'];
const RADIO_EMERGENCY = 'Emergency call';
const RADIO_DAYS_STEP = 120;          // dates read at first, and more with each "load older"
const RADIO_DAY_NAMES = ['Senin', 'Selasa', 'Rabu', 'Kamis', 'Jumat', 'Sabtu', 'Minggu'];

// ---- Reading the CSV (no DOM, no cloud) ----
// "Nama(ID)" → { name, id }; null without brackets or with nothing in them.
function radioParty(v) {
    const m = /^([\s\S]*)\(([^()]*)\)$/.exec(String(v == null ? '' : v).trim());
    const id = m ? m[2].trim() : '';
    return id ? { name: m[1].trim(), id } : null;
}
// The time as written, no time zone: { day, t: 'HHMMSS', ms } (ms only to subtract two of them).
function radioTime(v) {
    const m = /^(\d{4})-(\d{2})-(\d{2}) (\d{2}):(\d{2}):(\d{2})$/.exec(String(v == null ? '' : v).trim());
    if (!m) return null;
    const ms = Date.UTC(+m[1], m[2] - 1, +m[3], +m[4], +m[5], +m[6]);
    if (new Date(ms).toISOString().slice(0, 19) !== `${m[1]}-${m[2]}-${m[3]}T${m[4]}:${m[5]}:${m[6]}`) return null;
    return { day: `${m[1]}-${m[2]}-${m[3]}`, t: m[4] + m[5] + m[6], ms };
}
function radioSeconds(v) {
    const m = /^(\d{1,3}):([0-5]\d):([0-5]\d)$/.exec(String(v == null ? '' : v).trim());
    return m ? m[1] * 3600 + m[2] * 60 + +m[3] : null;
}
// Rows of cells (the first is the header) → { missing } when it is not a call report, otherwise
// { calls, failed: [{ line, why }] }. Lines are counted as in the file, the header being line 1.
function radioFromRows(rows) {
    const cell = v => String(v == null ? '' : v).replace(/^\uFEFF/, '').trim();
    const head = (rows[0] || []).map(v => cell(v).toLowerCase());
    const at = RADIO_COLUMNS.map(c => head.indexOf(c.toLowerCase()));
    const missing = RADIO_COLUMNS.filter((_, i) => at[i] < 0);
    if (missing.length) return { missing };
    const calls = [], failed = [];
    rows.slice(1).forEach((r, i) => {
        if (!r.some(v => cell(v))) return;
        const [caller, callee, mode, type, duplex, prio, setup, init, dur] = at.map(k => cell(r[k]));
        const a = radioParty(caller), b = radioParty(callee), s = radioTime(setup), n = radioTime(init), sec = radioSeconds(dur);
        const why = !a ? 'pemanggil tidak berbentuk Nama(ID)' : !b ? 'tujuan tidak berbentuk Nama(ID)' : !s ? (setup ? 'Setup time tidak terbaca' : 'Setup time kosong')
            : !n ? (init ? 'Initiation time tidak terbaca' : 'Initiation time kosong') : sec == null ? (dur ? 'durasi tidak terbaca' : 'durasi kosong') : !type ? 'jenis panggilan kosong' : '';
        if (why) { failed.push({ line: i + 2, why }); return; }
        calls.push({ a, b, day: s.day, t: s.t, off: (n.ms - s.ms) / 1000, sec, kind: [type, mode, duplex, prio].map(x => x.replace(/\|/g, '/').slice(0, 60)).join('|') });
    });
    return { calls, failed };
}

// ---- References instead of IDs ----
// A name everyone may see: not one that is, or holds, an ID.
function radioPublicName(p) {
    const n = p.name.replace(/\s+/g, ' ').slice(0, 80);
    return !n || /^[\d\s+-]+$/.test(n) || n.toLowerCase() === p.id.toLowerCase() || (p.id.length >= 4 && n.toLowerCase().includes(p.id.toLowerCase())) ? '' : n;
}
function radioContactsCopy(names, ids) {
    const list = {};
    Object.entries((names && names.list) || {}).forEach(([k, v]) => { list[k] = { ...v }; });
    return { names: { next: 1, unnamed: 0, ...(names || {}), list }, ids: { ids: { ...((ids && ids.ids) || {}) } } };
}
function radioRefMap(ids) { return new Map(Object.entries((ids && ids.ids) || {}).map(([ref, id]) => [id, ref])); }
function _radioAddContact(c, map, id, name) {
    const ref = 'c' + c.names.next++;
    c.ids.ids[ref] = id; map.set(id, ref);
    c.names.list[ref] = { n: name, at: '' };
    if (!name) c.names.list[ref].no = ++c.names.unnamed;
    return ref;
}
// Adds the IDs seen in `calls` that are new, and keeps the name each ID had in its latest call.
function radioMergeContacts(names, ids, calls) {
    const c = radioContactsCopy(names, ids), map = radioRefMap(c.ids);
    calls.forEach(x => [x.a, x.b].forEach(p => {
        const name = radioPublicName(p), when = `${x.day} ${x.t}`;
        const e = c.names.list[map.get(p.id) || _radioAddContact(c, map, p.id, name)];
        if (name && when >= (e.at || '')) { e.n = name; e.at = when; }
    }));
    return { ...c, map };
}
// A dispatcher signs in with a user name and also has a dispatch number: two IDs, one person.
// The second one points to the first (as).
function radioResolve(names, ref) { const e = names && names.list && names.list[ref]; return (e && e.as) || ref; }
function radioDispatchers(names, ids) {
    const l = (names && names.list) || {}, id = (ids && ids.ids) || {};
    return Object.keys(l).filter(k => l[k].d).map(k => ({ label: l[k].l || '', user: id[k] || '', number: id[Object.keys(l).find(x => l[x].as === k)] || '' }));
}
function radioSetDispatchers(names, ids, rows) {
    const c = radioContactsCopy(names, ids), map = radioRefMap(c.ids);
    Object.values(c.names.list).forEach(e => { delete e.d; delete e.l; delete e.as; });
    rows.forEach((r, i) => {
        const refs = [r.user, r.number].filter(Boolean).map(id => map.get(id) || _radioAddContact(c, map, id, ''));
        Object.assign(c.names.list[refs[0]], { d: true, l: r.label || `Dispatcher ${i + 1}` });
        if (refs[1]) c.names.list[refs[1]].as = refs[0];
    });
    return c;
}

// ---- One date, packed ----
// One line per call: "HHMMSS|caller|callee|kind no|seconds|initiation minus setup|times in one file".
// One text field, not a list: Firestore would index every item of a list.
function radioPackRow(r, kinds) {
    let k = kinds.indexOf(r.kind);
    if (k < 0) k = kinds.push(r.kind) - 1;
    return [r.t, r.a, r.b, k, r.sec, r.off, r.n].join('|');
}
function radioUnpackDay(d) {
    return (d.rows || '').split('\n').filter(Boolean).map(x => {
        const [t, a, b, k, sec, off, n] = x.split('|');
        return { day: d.day, t, a, b, kind: d.kinds[k] || '', sec: +sec, off: +off, n: +n || 1 };
    });
}
function radioKey(r, resolve) { return [r.day, r.t, resolve(r.a), resolve(r.b), r.kind, r.sec, r.off].join('|'); }
// Calls of one file as Map key → row with n = how often this file holds it.
function radioCount(calls, map, resolve) {
    const out = new Map();
    calls.forEach(c => {
        const r = { day: c.day, t: c.t, a: map.get(c.a.id), b: map.get(c.b.id), kind: c.kind, sec: c.sec, off: c.off, n: 1 };
        const k = radioKey(r, resolve), had = out.get(k);
        if (had) had.n++; else out.set(k, r);
    });
    return out;
}
// Puts a counted file on top of what is there; returns how many calls that adds.
function radioMergeInto(have, counted) {
    let added = 0;
    counted.forEach((r, k) => {
        const h = have.get(k);
        if (!h) { have.set(k, { ...r }); added += r.n; }
        else if (r.n > h.n) { added += r.n - h.n; h.n = r.n; }
    });
    return added;
}
function radioDayMap(doc, resolve) {
    const m = new Map();
    if (doc) radioUnpackDay(doc).forEach(r => radioMergeInto(m, new Map([[radioKey(r, resolve), r]])));
    return m;
}
function radioDayDoc(day, map) {
    const kinds = [], list = [...map.values()].sort((x, y) => x.t < y.t ? -1 : x.t > y.t ? 1 : 0);
    const rows = list.map(r => radioPackRow(r, kinds));
    return { day, kinds, rows: rows.join('\n'), calls: list.reduce((s, r) => s + r.n, 0) };
}

// ---- Figures ----
function radioStats(rows) {
    const s = { total: 0, zero: 0, twin: 0, hours: Array(24).fill(0), days: new Map(), week: Array.from({ length: 7 }, () => Array(24).fill(0)), callees: new Map() };
    let sum = 0; const secs = [];
    rows.forEach(r => {
        const h = +r.t.slice(0, 2);
        s.total += r.n; sum += r.sec * r.n; s.hours[h] += r.n; s.week[radioWeekday(r.day)][h] += r.n; s.twin += r.n - 1;
        if (!r.sec) s.zero += r.n;
        for (let i = 0; i < r.n; i++) secs.push(r.sec);
        const d = s.days.get(r.day) || { n: 0, first: r.t, last: r.t };
        d.n += r.n; if (r.t < d.first) d.first = r.t; if (r.t > d.last) d.last = r.t; s.days.set(r.day, d);
        const c = s.callees.get(r.b) || { n: 0, sec: 0 };
        c.n += r.n; c.sec += r.sec * r.n; s.callees.set(r.b, c);
    });
    secs.sort((x, y) => x - y);
    const m = secs.length >> 1;
    s.avg = s.total ? sum / s.total : 0;
    s.median = !secs.length ? 0 : secs.length % 2 ? secs[m] : (secs[m - 1] + secs[m]) / 2;
    s.peak = s.hours.indexOf(Math.max(...s.hours));
    return s;
}
function radioWeekday(day) { return (new Date(day + 'T00:00:00Z').getUTCDay() + 6) % 7; }
function radioDateSpan(a, b) {
    const out = [];
    for (let t = Date.parse(a + 'T00:00:00Z'), e = Date.parse(b + 'T00:00:00Z'); t <= e; t += 86400000) out.push(new Date(t).toISOString().slice(0, 10));
    return out;
}
// Green (nothing) → yellow → red (the busiest of that chart).
function radioHue(v) {
    const [a, b, k] = v < .5 ? [[93, 187, 123], [247, 206, 84], v * 2] : [[247, 206, 84], [217, 45, 32], v * 2 - 1];
    return `rgb(${a.map((x, i) => Math.round(x + (b[i] - x) * k)).join(',')})`;
}

// ---- State ----
const _rt = { state: 'load', why: '', unsubs: [], started: false, limit: RADIO_DAYS_STEP, days: null, names: null, ids: null, follow: new Map(),
    rows: [], has: new Set(), min: '', max: '', from: '', to: '', table: { h: false, d: false }, tab: 'e', upload: null, busy: false, emStale: false };

function stopRadio() {
    _radioChartsReset();
    _rt.unsubs.forEach(u => { try { u(); } catch (_) {} });
    Object.assign(_rt, { state: 'load', why: '', unsubs: [], started: false, limit: RADIO_DAYS_STEP, days: null, names: null, ids: null, follow: new Map(),
        rows: [], has: new Set(), min: '', max: '', from: '', to: '', tab: 'e', upload: null, busy: false, emStale: false });
}
// Read only once the page is opened: nobody else pays for it at sign-in.
function _radioStart() {
    if (_rt.started || _rt.state === 'err') return;   // after an error only "Coba lagi" asks again
    if (!window.cloud || !window.cloud.subscribeRadioDays) { _radioFail({ code: 'stale-client' }); return; }
    _rt.started = true; _rt.state = 'load';
    const fail = err => _radioFail(err);
    _rt.unsubs.push(window.cloud.subscribeRadioDays(_rt.limit, applyRadioDays, fail));
    _rt.unsubs.push(window.cloud.subscribeRadioNames(applyRadioNames, fail));
    if (isOwner()) _rt.unsubs.push(window.cloud.subscribeRadioIds(applyRadioIds, fail));
    _rt.unsubs.push(window.cloud.subscribeRadioFollowups(applyRadioFollowups, err => console.warn('[radio] follow-ups:', err && err.code)));
}
function _radioFail(err) {
    console.warn('[radio] read failed:', err && err.code);
    _rt.unsubs.forEach(u => { try { u(); } catch (_) {} });
    _rt.unsubs = []; _rt.started = false; _rt.state = 'err';
    _rt.why = err && err.code === 'permission-denied'
        ? (isOwner() ? 'Server menolak. Deploy firestore.rules versi terbaru, lalu coba lagi.' : 'Akun ini belum boleh membaca data radio. Hubungi admin.')
        : 'Periksa koneksi internet, lalu coba lagi. Data yang tersimpan tidak berubah.';
    if (currentView === 'radio') renderRadioView();
}
function radioRetry() { _rt.state = 'load'; _radioStart(); renderRadioView(); }
function radioLoadOlder() {
    _rt.limit += RADIO_DAYS_STEP * 2;
    _rt.unsubs.forEach(u => { try { u(); } catch (_) {} });
    _rt.unsubs = []; _rt.started = false; _rt.days = null;
    _radioStart(); renderRadioView();
}
function applyRadioDays(docs, fromCache) {
    // An empty answer from this device's cache is not "no data".
    if (!docs.length && fromCache) { if (navigator.onLine === false) _radioFail({ code: 'unavailable' }); return; }
    _rt.days = docs; _radioRebuild();
}
function applyRadioNames(d, fromCache) {
    if (!d && fromCache) return;
    _rt.names = d || { list: {} }; _radioRebuild();
}
function applyRadioIds(d) { _rt.ids = d || { ids: {} }; _radioRebuild(); }
function applyRadioFollowups(list) {
    _rt.follow = new Map(list.map(f => [f.id, f]));
    if (currentView === 'radio' && _rt.state === 'ok') _radioRenderBody();
}
function _radioRebuild() {
    if (!_rt.days || !_rt.names) return;
    const re = ref => radioResolve(_rt.names, ref);
    _rt.rows = _rt.days.flatMap(d => [...radioDayMap(d, re).values()]).map(r => ({ ...r, id: `${r.day}_${r.t}_${r.a}_${r.b}_${r.sec}`, a: re(r.a), b: re(r.b), type: r.kind.split('|')[0] }))
        .sort((x, y) => (x.day + x.t < y.day + y.t ? -1 : x.day + x.t > y.day + y.t ? 1 : 0));
    _rt.has = new Set(_rt.rows.map(r => r.day));
    _rt.min = _rt.rows.length ? _rt.rows[0].day : ''; _rt.max = _rt.rows.length ? _rt.rows[_rt.rows.length - 1].day : '';
    // A Talk Group is a named contact that was called as a group; the rest is "Lainnya".
    _rt.groups = new Set(_rt.rows.filter(r => /group|emergency/i.test(r.type)).map(r => r.b)
        .filter(ref => { const e = _rt.names.list[ref]; return e && e.n && !e.d; }));
    _rt.state = _rt.rows.length ? 'ok' : 'empty';
    if (currentView === 'radio') renderRadioView();
}

// ---- Text ----
const _rtn = n => n.toLocaleString('id-ID');
const _rt1 = n => n.toLocaleString('id-ID', { minimumFractionDigits: 1, maximumFractionDigits: 1 });
function _rtHour(h) { const p = String(h).padStart(2, '0'); return `${p}.00–${p}.59`; }
function _rtClock(t, sec) { return `${t.slice(0, 2)}.${t.slice(2, 4)}${sec ? '.' + t.slice(4) : ''}`; }
function _rtDate(day, year = true) { return new Date(day + 'T00:00:00Z').toLocaleDateString('id-ID', { day: 'numeric', month: 'short', ...(year ? { year: 'numeric' } : {}), timeZone: 'UTC' }); }
function radioName(ref) {
    const e = (_rt.names && _rt.names.list[ref]) || {};
    return e.l || e.n || `Tanpa nama ${e.no || ''}`.trim();
}
// The IDs behind a reference; empty for everyone but the owner, who alone receives them.
function radioIdText(ref) {
    if (!isOwner() || !_rt.ids) return '';
    const l = _rt.names.list;
    return [ref, ...Object.keys(l).filter(k => l[k].as === ref)].map(k => _rt.ids.ids[k]).filter(Boolean).join(' / ');
}
function _rtWho(ref) { const id = radioIdText(ref); return radioName(ref) + (id ? ` (${id})` : ''); }

// ---- Page ----
function renderRadioView() {
    _radioStart();
    const $ = id => document.getElementById(id), st = _rt.state, ok = st === 'ok', owner = isOwner();
    $('rtUpBtn').hidden = $('rtDispBtn').hidden = $('rtRpBtn').hidden = !owner;
    $('rtUpBtn').disabled = $('rtDispBtn').disabled = !(ok || st === 'empty') || !_rt.ids;
    $('rtRpBtn').disabled = !ok || !_rt.ids;
    $('rtExportBtn').disabled = !ok;
    $('rtPage').hidden = !ok; $('rtState').hidden = ok;
    const up = _rt.names && _rt.names.lastUpload;
    $('rtSub').textContent = ok && up ? `Data terakhir diunggah ${new Date(up.at).toLocaleDateString('id-ID', { day: 'numeric', month: 'short', year: 'numeric' })} oleh ${up.byName || 'admin'}` : 'Ringkasan panggilan radio dari file CSV';
    if (!ok) {
        $('rtState').innerHTML = st === 'load'
            ? `<div role="status"><p class="rt-mute rt-loading">Memuat data panggilan...</p><div class="rt-kpi">${'<span class="rt-sk"></span>'.repeat(6)}</div><div class="rt-sk rt-sk--big"></div></div>`
            : st === 'empty'
                ? `<div class="rt-card rt-msg"><i class="fas fa-walkie-talkie" aria-hidden="true"></i><h2>Belum ada data panggilan</h2><p>${owner ? 'Upload file CSV dari sistem radio untuk mulai melihat ringkasannya.' : 'Data akan muncul di sini setelah admin mengunggah file dari sistem radio.'}</p></div>`
                : `<div class="rt-card rt-msg rt-msg--bad"><i class="fas fa-triangle-exclamation" aria-hidden="true"></i><h2>Data panggilan gagal dimuat</h2><p>${escapeHtml(_rt.why)}</p><button type="button" class="btn btn-secondary" onclick="radioRetry()"><i class="fas fa-rotate-right" aria-hidden="true"></i> Coba lagi</button></div>`;
        return;
    }
    if (_rt.from && (_rt.from < _rt.min || _rt.from > _rt.max)) _rt.from = '';
    if (_rt.to && (_rt.to < _rt.min || _rt.to > _rt.max)) _rt.to = '';
    [['rtFrom', _rt.from || _rt.min], ['rtTo', _rt.to || _rt.max]].forEach(([id, v]) => { const e = $(id); e.min = _rt.min; e.max = _rt.max; if (e.value !== v) e.value = v; });
    const fill = (id, opts) => { const e = $(id), was = e.value; e.innerHTML = opts.map(o => `<option value="${escapeHtml(o[0])}">${escapeHtml(o[1])}</option>`).join(''); e.value = opts.some(o => o[0] === was) ? was : ''; };
    fill('rtTeam', [['', 'Semua Talk Group'], ...[..._rt.groups].map(r => [r, _rtWho(r)]).sort((a, b) => a[1].localeCompare(b[1])), ['*', 'Lainnya (bukan Talk Group)']]);
    fill('rtType', [['', 'Semua jenis'], ...[...new Set(_rt.rows.map(r => r.type))].sort().map(t => [t, t])]);
    const rps = radioRepeaters();
    fill('rtRp', [['', 'Semua repeater'], ...rps.map(n => [String(n), `Repeater ${n}`])]);
    $('rtRp').closest('label').hidden = !rps.length;
    radioView(_rtc.view);
    _radioRenderBody();
}
function radioFilter(id) {
    const $ = i => document.getElementById(i), f = $('rtFrom'), t = $('rtTo');
    if (!f.value) f.value = _rt.min;
    if (!t.value) t.value = _rt.max;
    if (f.value > t.value) { if (id === 'rtFrom') t.value = f.value; else f.value = t.value; }
    _rt.from = f.value === _rt.min ? '' : f.value; _rt.to = t.value === _rt.max ? '' : t.value;
    _radioRenderBody();
}
function radioClearFilter() {
    _rt.from = _rt.to = '';
    ['rtTeam', 'rtRp', 'rtType'].forEach(i => { document.getElementById(i).value = ''; });
    document.getElementById('rtZero').checked = false;
    renderRadioView();
}
function _radioFiltered() { return !!(_rt.from || _rt.to) || filtersActive(['rtTeam', 'rtRp', 'rtType', 'rtZero']); }
function radioRows() {
    const v = i => document.getElementById(i).value, team = v('rtTeam'), type = v('rtType'), rp = +v('rtRp'), noZero = document.getElementById('rtZero').checked;
    const from = _rt.from || _rt.min, to = _rt.to || _rt.max;
    return _rt.rows.filter(r => r.day >= from && r.day <= to && (!team || (team === '*' ? !_rt.groups.has(r.b) : r.b === team)) && (!rp || (radioRepeater(r.b) || {}).rp === rp) && (!type || r.type === type) && (!noZero || r.sec > 0));
}
function radioFollow(r) { const f = _rt.follow.get(r.id) || {}; return { status: RADIO_STATUS.includes(f.status) ? f.status : RADIO_STATUS[0], note: f.note || '' }; }
function radioTeams(s) {
    const list = [], rest = { ref: '*', n: 0, sec: 0 };
    s.callees.forEach((c, ref) => { if (_rt.groups.has(ref)) list.push({ ref, ...c }); else { rest.n += c.n; rest.sec += c.sec; } });
    list.sort((x, y) => y.n - x.n);
    return rest.n ? list.concat(rest) : list;
}
function _rtCount(rows) { return rows.reduce((n, r) => n + r.n, 0); }
function _rtNice(m) { const p = 10 ** Math.floor(Math.log10(Math.max(m, 2))); return [1, 2, 4, 5, 6, 8, 10].map(k => k * p).find(v => v >= m && v % 2 === 0); }
function _rtTip(text, cls) { return `tabindex="0" role="img" aria-label="${escapeHtml(text.replace(/\n/g, ', '))}" data-rt-tip="${escapeHtml(text)}"${cls ? ` class="${cls}"` : ''}`; }
function _rtTable(head, body) {
    return `<div class="rt-tb"><table class="rt-table"><thead><tr>${head.map((h, i) => `<th${i ? ' class="n"' : ''}>${h}</th>`).join('')}</tr></thead><tbody>${body.map(r => `<tr>${r.map((c, i) => `<td${i ? ' class="n"' : ''}>${c}</td>`).join('')}</tr>`).join('')}</tbody></table></div>`;
}
function _rtColumns(top, bars, labels) {
    return `<div class="rt-plot"><div class="rt-y"><span>${_rtn(top)}</span><span>${_rtn(top / 2)}</span><span>0</span></div><div class="rt-bars">${bars}</div><div class="rt-x">${labels}</div></div>`;
}
function _radioRenderBody() {
    const $ = id => document.getElementById(id), rows = radioRows(), s = radioStats(rows), on = _radioFiltered(), phone = window.innerWidth < 640;
    const all = _rtCount(_rt.rows), pct = n => _rt1(n / s.total * 100) + '%';
    $('rtSum').innerHTML = `<span>${on ? `${_rtn(s.total)} dari ${_rtn(all)} panggilan` : `Semua data, ${_rtDate(_rt.min)} sampai ${_rtDate(_rt.max)}`}</span>`
        + (s.zero ? `<span>${_rtn(s.zero)} panggilan 0 detik ikut dihitung</span>` : '')
        + (s.twin ? `<span>${_rtn(s.twin)} baris kembar di dalam file ikut dihitung</span>` : '')
        + (on ? '<button type="button" class="rt-link" onclick="radioClearFilter()">Hapus filter</button>' : '')
        + (_rt.days.length >= _rt.limit ? `<span>Hanya ${_rtn(_rt.limit)} tanggal terbaru yang dimuat</span><button type="button" class="rt-link" onclick="radioLoadOlder()">Muat yang lebih lama</button>` : '');
    $('rtNone').hidden = s.total > 0; $('rtBody').hidden = !s.total;
    if (!s.total) return;

    const teams = radioTeams(s), top = teams[0], em = rows.filter(r => r.type === RADIO_EMERGENCY);
    const open = _rtCount(em.filter(r => radioFollow(r).status === RADIO_STATUS[0]));
    $('rtKpi').innerHTML = [
        ['total', 'Total panggilan', _rtn(s.total), `di ${s.days.size} tanggal`],
        ['peak', 'Jam tersibuk', _rtHour(s.peak), `${_rtn(s.hours[s.peak])} panggilan`, 1],
        ['team', 'Talk Group teratas', top.ref === '*' ? 'Bukan Talk Group' : escapeHtml(radioName(top.ref)), `${_rtn(top.n)} panggilan (${pct(top.n)})`, 1],
        ['avg', 'Rata-rata durasi', `${_rt1(s.avg)} detik`, 'per panggilan tercatat'],
        ['median', 'Median durasi', `${s.median % 1 ? _rt1(s.median) : s.median} detik`, 'nilai tengah durasi'],
        ['em', 'Panggilan darurat', _rtn(_rtCount(em)), `${_rtn(open)} belum dicek`]
    ].map(k => `<div data-kpi="${k[0]}"${k[4] ? ' class="rt-kpi--text"' : ''}><small>${k[1]}</small><b>${k[2]}</b><small>${k[3]}</small></div>`).join('');

    _radioBadge(open);
    _radioRenderCharts(rows);

    // Per hour
    const hm = s.hours[s.peak], ht = _rtNice(hm);
    $('rtHourSub').textContent = `Puncak pukul ${_rtHour(s.peak)}, ${_rtn(hm)} panggilan. Merah berarti ramai, hijau berarti sepi.`;
    $('rtHour').innerHTML = _rt.table.h ? _rtTable(['Jam', 'Panggilan', 'Persentase'], s.hours.map((n, h) => [_rtHour(h), _rtn(n), pct(n)]))
        : _rtColumns(ht, s.hours.map((n, h) => `<i ${_rtTip(`${_rtn(n)} panggilan\n${_rtHour(h)} (${pct(n)})`)}><u style="height:${n / ht * 100}%;background:${radioHue(n / hm)}">${h === s.peak ? `<b>${_rtn(n)}</b>` : ''}</u></i>`).join(''),
            s.hours.map((_, h) => `<span${h === s.peak ? ' class="on"' : ''}>${phone && h !== s.peak && (h % 3 || Math.abs(h - s.peak) < 2) ? '' : String(h).padStart(2, '0')}</span>`).join(''));

    // Per date: a date without any call in the data is "no data"; one that the filter empties is 0.
    const span = radioDateSpan(_rt.from || _rt.min, _rt.to || _rt.max), dm = Math.max(...[...s.days.values()].map(d => d.n)), dt = _rtNice(dm);
    const busiest = span.find(d => s.days.has(d) && s.days.get(d).n === dm), every = Math.ceil(span.length / (phone ? 8 : 24));
    const dense = span.length > (phone ? 26 : 62);
    $('rtDaily').innerHTML = _rt.table.d ? _rtTable(['Tanggal', 'Panggilan', 'Pertama', 'Terakhir'], span.map(d => { const x = s.days.get(d); return [`<span class="rt-nowrap">${RADIO_DAY_NAMES[radioWeekday(d)].slice(0, 3)}, ${_rtDate(d, false)}</span>`, !_rt.has.has(d) ? 'tidak ada data' : _rtn(x ? x.n : 0), x ? _rtClock(x.first) : '–', x ? _rtClock(x.last) : '–']; }))
        : _rtColumns(dt, span.map(d => {
            const x = s.days.get(d), n = x ? x.n : 0, label = `${RADIO_DAY_NAMES[radioWeekday(d)]}, ${_rtDate(d)}`;
            if (!_rt.has.has(d)) return `<i ${_rtTip(`Tidak ada data\n${label}`, 'rt-nd')} data-day="${d}">${dense ? '' : '<span>tidak ada data</span>'}</i>`;
            return `<i ${_rtTip(`${_rtn(n)} panggilan\n${label}${x ? `\nPukul ${_rtClock(x.first)} sampai ${_rtClock(x.last)}` : ''}`)} data-day="${d}"><u style="height:${n / dt * 100}%;background:${radioHue(n / dm)}">${d === busiest ? `<b>${_rtn(n)}</b>` : ''}</u></i>`;
        }).join(''), span.map((d, i) => `<span>${i % every ? '' : span.length > 31 ? _rtDate(d, false) : +d.slice(8)}</span>`).join(''));

    // Weekday × hour; on a phone the hours run down.
    const wm = Math.max(...s.week.flat()), dates = RADIO_DAY_NAMES.map((_, w) => span.filter(d => _rt.has.has(d) && radioWeekday(d) === w).length);
    const cell = (w, h, pos) => { const n = s.week[w][h], v = n / wm; return `<i ${_rtTip(`${_rtn(n)} panggilan\n${RADIO_DAY_NAMES[w]} ${_rtHour(h)}\ndari ${dates[w]} tanggal`)} style="${pos || ''}background:${radioHue(v)}${v > .85 ? ';color:#fff' : ''}">${_rtn(n)}</i>`; };
    const hh = h => String(h).padStart(2, '0'), d3 = RADIO_DAY_NAMES.map(d => d.slice(0, 3)), nd = pos => `<div class="rt-nd" style="${pos}"><span>tidak ada data</span></div>`;
    $('rtHeat').innerHTML = phone
        ? `<div class="rt-heat rt-heat--tall"><span></span>${d3.map(d => `<span>${d}</span>`).join('')}${s.hours.map((_, h) => `<span style="grid-column:1;grid-row:${h + 2}">${hh(h)}</span>`).join('')}${d3.map((_, w) => dates[w] ? s.hours.map((_, h) => cell(w, h, `grid-column:${w + 2};grid-row:${h + 2};`)).join('') : nd(`grid-column:${w + 2};grid-row:2/26`)).join('')}</div>`
        : `<div class="rt-heat"><span></span>${s.hours.map((_, h) => `<span>${hh(h)}</span>`).join('')}${d3.map((d, w) => `<span>${d}</span>${dates[w] ? s.hours.map((_, h) => cell(w, h)).join('') : nd('grid-column:2/-1')}`).join('')}</div>`;

    // Ranking
    const tm = Math.max(...teams.map(t => t.n));
    $('rtRank').innerHTML = '<div class="rt-rank__head"><p><span>Talk Group</span><span>Jumlah</span><span>Persen</span><span>Rata-rata</span></p></div>' + teams.map(t => `<div${t.ref === '*' ? ' class="rt-rank__rest"' : ''}><p><span>${t.ref === '*' ? 'Lainnya <small>perorangan dan nomor tanpa nama</small>' : escapeHtml(_rtWho(t.ref))}</span><b>${_rtn(t.n)}</b><span>${pct(t.n)}</span><span>${_rt1(t.sec / t.n)} dtk</span></p><u style="width:${t.n / tm * 100}%${t.ref === '*' ? '' : `;background:${radioHue(t.n / tm)}`}"></u></div>`).join('');
    _radioRenderEmergency(rows, em);
}
// Ordinary calls to the emergency group are easy to miss, so they get their own list.
function _radioRenderEmergency(rows, em) {
    // Someone is typing a note: leave the table alone until they are done.
    const box = document.getElementById('rtEmBody');
    if (box.contains(document.activeElement) && document.activeElement.matches('input')) { _rt.emStale = true; return; }
    _rt.emStale = false;
    const sos = rows.filter(r => r.type !== RADIO_EMERGENCY && /\b(emergency|darurat|sos)\b/i.test(radioName(r.b)));
    const e = _rt.tab === 'e', list = (e ? em : sos).slice().reverse(), owner = isOwner();
    document.getElementById('rtEmTabs').innerHTML = [['e', 'Emergency call', em], ['s', 'Panggilan biasa ke grup darurat', sos]]
        .map(t => `<button type="button" aria-pressed="${_rt.tab === t[0]}" onclick="radioEmTab('${t[0]}')">${t[1]} (${_rtn(_rtCount(t[2]))})</button>`).join('');
    document.getElementById('rtEmSub').textContent = !e ? 'Tidak dihitung sebagai panggilan darurat, ditampilkan agar tidak terlewat.'
        : owner ? 'Status dan catatan tersimpan saat diubah.' : 'Status dan catatan diisi oleh admin.';
    const shown = list.slice(0, 200), chip = { [RADIO_STATUS[0]]: 'rt-tag--wait', [RADIO_STATUS[1]]: 'rt-tag--real' };
    box.innerHTML = !list.length ? '<p class="rt-mute rt-em__none">Tidak ada panggilan pada filter ini.</p>'
        : `<table class="rt-table"><thead><tr><th>Waktu</th><th>Pemanggil</th><th>Tujuan</th><th>Durasi</th>${e ? '<th>Tindak lanjut</th><th>Catatan</th>' : ''}</tr></thead><tbody>${shown.map(r => {
            const f = radioFollow(r), id = escapeHtml(r.id);
            return `<tr><td data-l="Waktu" class="rt-nowrap">${_rtDate(r.day)}, ${_rtClock(r.t, true)}${r.n > 1 ? ` <span class="rt-tag">tercatat ${r.n}×</span>` : ''}</td><td data-l="Pemanggil">${escapeHtml(_rtWho(r.a))}</td><td data-l="Tujuan">${escapeHtml(_rtWho(r.b))}</td><td data-l="Durasi" class="rt-nowrap">${r.sec} dtk</td>${!e ? ''
                : owner ? `<td data-l="Tindak lanjut"><select class="form-select" data-rt-status="${id}" aria-label="Tindak lanjut" onchange="saveRadioFollowup(this.dataset.rtStatus, { status: this.value })">${RADIO_STATUS.map(x => `<option${x === f.status ? ' selected' : ''}>${x}</option>`).join('')}</select></td><td data-l="Catatan"><input type="text" class="form-input" maxlength="300" data-rt-note="${id}" aria-label="Catatan" placeholder="Tulis catatan" value="${escapeHtml(f.note)}" onchange="saveRadioFollowup(this.dataset.rtNote, { note: this.value.trim() })" onblur="radioEmBlur()"></td>`
                : `<td data-l="Tindak lanjut"><span class="rt-tag ${chip[f.status] || ''}">${f.status}</span></td><td data-l="Catatan">${escapeHtml(f.note) || '–'}</td>`}</tr>`;
        }).join('')}</tbody></table>${list.length > shown.length ? `<p class="rt-mute rt-em__none">Menampilkan ${shown.length} terbaru dari ${_rtn(list.length)}. Persempit tanggal untuk melihat yang lain.</p>` : ''}`;
}
function radioEmTab(t) { _rt.tab = t; _radioRenderBody(); }
function radioEmBlur() { setTimeout(() => { if (_rt.emStale && currentView === 'radio' && _rt.state === 'ok') _radioRenderBody(); }, 0); }
function radioToggleTable(k, btn) {
    _rt.table[k] = !_rt.table[k];
    btn.setAttribute('aria-pressed', _rt.table[k]);
    btn.innerHTML = `<i class="fas ${_rt.table[k] ? 'fa-chart-column' : 'fa-table'}" aria-hidden="true"></i> ${_rt.table[k] ? 'Grafik' : 'Tabel'}`;
    _radioRenderBody();
}
async function saveRadioFollowup(id, change) {
    if (!isOwner()) return;
    const row = _rt.rows.find(r => r.id === id);
    if (!row) return;
    const before = _rt.follow.get(id), was = radioFollow(row);
    const rec = { id, day: row.day, ...change, at: Date.now(), byUid: currentUser.uid, byName: exportActor().name };
    _rt.follow.set(id, { ...(before || {}), ...rec });
    _radioRenderBody();
    const entry = { action: 'update', unitName: '[Radio HT] Panggilan darurat', field: `${_rtDate(row.day)} ${_rtClock(row.t, true)}`,
        before: 'status' in change ? was.status : was.note, after: 'status' in change ? change.status : change.note };
    try {
        await saveWithFeedback(cloudCall('saveRadioFollowup', rec), 'Tersimpan');
        logEvent(entry);
    } catch (err) {
        console.error('[radio] follow-up not saved:', err);
        if (before) _rt.follow.set(id, before); else _rt.follow.delete(id);
        if (currentView === 'radio' && _rt.state === 'ok') _radioRenderBody();
        showToast(err && err.code === 'permission-denied' ? 'Ditolak server. Deploy firestore.rules versi terbaru dulu.' : 'Tidak tersimpan. Periksa koneksi, lalu coba lagi.', 'error');
    }
}

// ---- Export ----
async function exportRadio() {
    const owner = isOwner(), rows = radioRows();
    if (!rows.length) { showToast('Tidak ada panggilan untuk diekspor', 'warning'); return; }
    const head = ['Tanggal', 'Waktu', 'Pemanggil', ...(owner ? ['ID pemanggil'] : []), 'Talk Group yang dituju', ...(owner ? ['ID tujuan'] : []), 'Jenis panggilan', 'Durasi (detik)', 'Baris kembar', 'Tindak lanjut', 'Catatan'];
    const out = [];
    rows.forEach(r => {
        const f = r.type === RADIO_EMERGENCY ? radioFollow(r) : { status: '', note: '' }, t = `${r.t.slice(0, 2)}:${r.t.slice(2, 4)}:${r.t.slice(4)}`;
        const line = [r.day, t, radioName(r.a), ...(owner ? [radioIdText(r.a)] : []), radioName(r.b), ...(owner ? [radioIdText(r.b)] : []), r.type, r.sec, r.n > 1 ? 'Ya' : '', f.status, f.note];
        for (let i = 0; i < r.n; i++) out.push(line);
    });
    if (await exportXlsx(otFileName('Radio-Traffic', { filtered: _radioFiltered() }), head, out, 'Radio Traffic', { filtered: _radioFiltered() })) showToast(`${_rtn(out.length)} panggilan diekspor`, 'success');
}

// ---- Upload (owner) ----
function openRadioUpload() {
    if (!isOwner() || !_rt.ids) return;
    _rt.upload = null; _radioUploadBody();
    document.getElementById('radioUploadModal').classList.add('open');
}
function closeRadioUpload() {
    if (_rt.busy) { showToast('Tunggu sampai penyimpanan selesai', 'info'); return; }
    document.getElementById('radioUploadModal').classList.remove('open'); _rt.upload = null;
}
function radioUploadAgain() { _rt.upload = null; _radioUploadBody(); }
async function radioPickFiles(files) {
    const list = [...(files || [])];
    if (!list.length || _rt.busy || !isOwner()) return;
    if (navigator.onLine === false) { showToast('Upload membutuhkan koneksi internet', 'warning'); return; }
    _rt.busy = true; _rt.upload = { state: 'read' }; _radioUploadBody();
    try {
        const read = [];
        for (const f of list) {
            let r;
            try {
                if (f.size > 20 * 1024 * 1024) r = { error: 'Ukuran file lebih dari 20 MB.' };
                else {
                    const text = await f.text();
                    r = radioFromRows(Papa.parse(text.replace(/^\uFEFF/, ''), { skipEmptyLines: false }).data);
                    if (r.missing) r = { error: `Kolom yang tidak ditemukan: ${r.missing.join(', ')}.` };
                    else if (!r.calls.length) r = { error: r.failed.length ? `Tidak ada baris yang terbaca. Baris ${r.failed[0].line}: ${r.failed[0].why}.` : 'File tidak berisi panggilan.' };
                }
            } catch (_) { r = { error: 'File tidak bisa dibaca.' }; }
            read.push({ file: f.name, ...r });
        }
        const good = read.filter(r => r.calls), days = [...new Set(good.flatMap(r => r.calls.map(c => c.day)))].sort();
        const c = radioMergeContacts(_rt.names, _rt.ids, good.flatMap(r => r.calls)), re = ref => radioResolve(c.names, ref);
        const have = new Map();
        (days.length ? await cloudCall('getRadioDays', days) : []).forEach(d => radioMergeInto(have, radioDayMap(d, re)));
        read.forEach(r => {
            if (!r.calls) return;
            const m = radioCount(r.calls, c.map, re);
            r.twin = r.calls.length - m.size;
            r.added = radioMergeInto(have, m);
        });
        _rt.upload = { state: 'check', read, days, added: good.reduce((n, r) => n + r.added, 0) };
    } catch (err) {
        console.error('[radio] upload check failed:', err);
        _rt.upload = { state: 'fail', why: _radioWriteError(err) };
    } finally { _rt.busy = false; _radioUploadBody(); }
}
function _radioWriteError(err) {
    return err && err.code === 'permission-denied' ? 'Ditolak server. Deploy firestore.rules versi terbaru, lalu coba lagi.' : 'Server tidak menjawab. Periksa koneksi, lalu coba lagi. File yang sama aman diunggah ulang.';
}
async function saveRadioUpload() {
    const u = _rt.upload;
    if (!u || u.state !== 'check' || !u.added || _rt.busy || !isOwner()) return;
    _rt.busy = true; u.state = 'save'; u.done = 0; _radioUploadBody();
    const good = u.read.filter(r => r.calls);
    try {
        // Names and IDs first: a date must never point to a reference nobody knows.
        const c = await cloudCall('saveRadioContacts', (names, ids) => radioMergeContacts(names, ids, good.flatMap(r => r.calls)));
        const map = radioRefMap(c.ids), re = ref => radioResolve(c.names, ref), by = exportActor().name;
        const counted = good.map(r => radioCount(r.calls, map, re));
        let added = 0;
        for (let i = 0; i < u.days.length; i += 10) {
            const part = u.days.slice(i, i + 10);
            added += await cloudCall('saveRadioDays', part, (day, doc) => {
                const have = radioDayMap(doc, re);
                const n = counted.reduce((sum, m) => sum + radioMergeInto(have, new Map([...m].filter(([, r]) => r.day === day))), 0);
                return { added: n, doc: n ? { ...radioDayDoc(day, have), at: Date.now(), byUid: currentUser.uid, byName: by } : null };
            });
            u.done = Math.min(i + 10, u.days.length); _radioUploadBody();
        }
        await cloudCall('saveRadioContacts', (names, ids) => { const x = radioContactsCopy(names, ids); x.names.lastUpload = { at: Date.now(), byName: by }; return x; });
        logEvent({ action: 'import', unitName: '[Radio HT] Data panggilan', field: 'Upload CSV', before: '', after: `${added} panggilan baru, ${u.days[0]} sampai ${u.days[u.days.length - 1]}` });
        _rt.busy = false; closeRadioUpload();
        showToast(`${_rtn(added)} panggilan baru tersimpan`, 'success');
    } catch (err) {
        console.error('[radio] upload not saved:', err);
        _rt.busy = false; _rt.upload = { state: 'fail', why: _radioWriteError(err) }; _radioUploadBody();
    }
}
function _radioUploadBody() {
    const u = _rt.upload, body = document.getElementById('rtUpBody'), save = document.getElementById('rtUpSave'), again = document.getElementById('rtUpAgain');
    save.hidden = !(u && (u.state === 'save' || (u.state === 'check' && u.added))); save.disabled = !!u && u.state === 'save';
    again.hidden = !(u && (u.state === 'check' || u.state === 'fail'));
    if (!u) {
        body.innerHTML = `<label class="rt-drop" id="rtDrop"><input type="file" id="rtFiles" multiple accept=".csv,text/csv" onchange="radioPickFiles(this.files)"><i class="fas fa-cloud-arrow-up" aria-hidden="true"></i><b>Pilih file CSV atau tarik ke sini</b><span>Bisa beberapa file sekaligus. Hasilnya bisa diperiksa dulu sebelum disimpan.</span></label>
            <p class="rt-mute rt-up__hint">Kolom yang dibutuhkan: ${RADIO_COLUMNS.join(', ')}.</p>`;
        const drop = document.getElementById('rtDrop');
        ['dragenter', 'dragover'].forEach(v => drop.addEventListener(v, e => { e.preventDefault(); drop.classList.add('over'); }));
        drop.addEventListener('dragleave', () => drop.classList.remove('over'));
        drop.addEventListener('drop', e => { e.preventDefault(); drop.classList.remove('over'); radioPickFiles(e.dataTransfer.files); });
        return;
    }
    if (u.state === 'read') { body.innerHTML = '<p class="rt-up__wait" role="status"><i class="fas fa-spinner fa-spin" aria-hidden="true"></i> Membaca file dan membandingkan dengan data tersimpan...</p>'; return; }
    if (u.state === 'fail') { body.innerHTML = `<div class="rt-file rt-file--bad"><b><i class="fas fa-circle-xmark" aria-hidden="true"></i> Upload belum selesai</b><p>${escapeHtml(u.why)}</p></div>`; return; }
    save.innerHTML = u.state === 'save' ? `<i class="fas fa-spinner fa-spin" aria-hidden="true"></i> Menyimpan ${u.done}/${u.days.length} tanggal` : `Simpan ${_rtn(u.added)} panggilan baru`;
    body.innerHTML = `<p class="rt-up__lead">${u.added ? 'Periksa hasilnya, lalu simpan.' : u.read.some(r => r.calls) ? 'Semua panggilan sudah tersimpan sebelumnya, jadi tidak ada yang ditambahkan.' : 'Tidak ada file yang bisa disimpan.'}</p>` + u.read.map(r => {
        if (!r.calls) return `<div class="rt-file rt-file--bad"><b><i class="fas fa-circle-xmark" aria-hidden="true"></i> ${escapeHtml(r.file)} ditolak</b><p>${escapeHtml(r.error)} Tidak ada baris dari file ini yang disimpan.</p></div>`;
        const notes = [r.twin ? `${_rtn(r.twin)} baris kembar di dalam file ini tetap dihitung dan diberi tanda.` : '',
            r.failed.length ? r.failed.slice(0, 5).map(f => `Baris ${f.line}: ${f.why}.`).join(' ') + (r.failed.length > 5 ? ` Dan ${_rtn(r.failed.length - 5)} baris lain.` : '') : ''].filter(Boolean);
        return `<div class="rt-file"><b><i class="fas fa-file-csv" aria-hidden="true"></i> ${escapeHtml(r.file)}</b><dl>${[['Dibaca', r.calls.length + r.failed.length], ['Baru', r.added], ['Sudah ada', r.calls.length - r.added], ['Kembar di file', r.twin], ['Gagal', r.failed.length]].map(x => `<div><dt>${x[0]}</dt><dd>${_rtn(x[1])}</dd></div>`).join('')}</dl>${notes.map(n => `<p>${escapeHtml(n)}</p>`).join('')}</div>`;
    }).join('');
}

// ---- Dispatchers (owner) ----
function _radioDispRow(r) {
    return `<div class="rt-disp__row"><label>Nama tampilan<input class="form-input" data-k="label" maxlength="60" value="${escapeHtml(r.label)}" placeholder="Dispatcher 1"></label><label>Nama pengguna<input class="form-input" data-k="user" maxlength="60" value="${escapeHtml(r.user)}" autocomplete="off"></label><label>Nomor dispatch<input class="form-input" data-k="number" maxlength="60" value="${escapeHtml(r.number)}" autocomplete="off"></label><button type="button" class="btn-icon" title="Hapus" aria-label="Hapus dispatcher" onclick="this.closest('.rt-disp__row').remove()"><i class="fas fa-trash" aria-hidden="true"></i></button></div>`;
}
function openRadioDispatchers() {
    if (!isOwner() || !_rt.ids) return;
    const list = radioDispatchers(_rt.names, _rt.ids);
    document.getElementById('rtDispRows').innerHTML = (list.length ? list : [{ label: '', user: '', number: '' }]).map(_radioDispRow).join('');
    document.getElementById('radioDispModal').classList.add('open');
}
function addRadioDispatcher() { document.getElementById('rtDispRows').insertAdjacentHTML('beforeend', _radioDispRow({ label: '', user: '', number: '' })); }
function closeRadioDispatchers() { document.getElementById('radioDispModal').classList.remove('open'); }
async function saveRadioDispatchers() {
    if (!isOwner() || _rt.busy) return;
    const rows = [...document.querySelectorAll('#rtDispRows .rt-disp__row')].map(el => Object.fromEntries([...el.querySelectorAll('input')].map(i => [i.dataset.k, i.value.trim()]))).filter(r => r.label || r.user || r.number);
    if (rows.some(r => !r.user && !r.number)) { showToast('Isi nama pengguna atau nomor dispatch', 'warning'); return; }
    const ids = rows.flatMap(r => [r.user, r.number].filter(Boolean));
    if (new Set(ids).size !== ids.length) { showToast('Ada nama pengguna atau nomor yang dipakai dua kali', 'warning'); return; }
    if (navigator.onLine === false) { showToast('Menyimpan dispatcher membutuhkan koneksi internet', 'warning'); return; }
    _rt.busy = true;
    try {
        await cloudCall('saveRadioContacts', (names, idDoc) => radioSetDispatchers(names, idDoc, rows));
        logEvent({ action: 'update', unitName: '[Radio HT] Dispatcher', field: 'Daftar', before: '', after: `${rows.length} dispatcher` });
        closeRadioDispatchers(); showToast('Daftar dispatcher tersimpan', 'success');
    } catch (err) {
        console.error('[radio] dispatchers not saved:', err);
        showToast(_radioWriteError(err), 'error');
    } finally { _rt.busy = false; }
}

// ---- Tooltip and resize ----
function _radioShowTip(e) {
    const tip = document.getElementById('rtTip'), m = e.target.closest && e.target.closest('[data-rt-tip]');
    if (!m) { tip.hidden = true; return; }
    tip.textContent = m.dataset.rtTip; tip.hidden = false;
    const r = m.getBoundingClientRect(), y = (m.querySelector('u') || m).getBoundingClientRect().top;
    let left = r.left + r.width / 2 - tip.offsetWidth / 2, top = y - tip.offsetHeight - 8;
    if (m.closest('.rt-chart')) {   // a tall column: beside it, so the curves stay in view
        left = r.right + 10 + tip.offsetWidth < window.innerWidth - 8 ? r.right + 10 : r.left - tip.offsetWidth - 10;
        top = Math.min(window.innerHeight - tip.offsetHeight - 8, r.top);
    }
    tip.style.left = Math.max(8, Math.min(window.innerWidth - tip.offsetWidth - 8, left)) + 'px';
    tip.style.top = Math.max(8, top) + 'px';
}
document.addEventListener('DOMContentLoaded', () => {
    const view = document.getElementById('viewRadio');
    ['pointerover', 'pointerdown', 'focusin'].forEach(v => view.addEventListener(v, _radioShowTip));
    const hide = () => { document.getElementById('rtTip').hidden = true; };
    view.addEventListener('pointerleave', hide);
    window.addEventListener('scroll', hide, true);
    let phone = window.innerWidth < 640;
    window.addEventListener('resize', () => {
        if (phone === window.innerWidth < 640) return;
        phone = !phone;
        if (currentView === 'radio' && _rt.state === 'ok') _radioRenderBody();
    });
});
__otPartLoaded('radio');
