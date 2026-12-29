// @part radio-charts — Radio Traffic: Talk Group / Repeater Traffic charts, time in use per hour, page tabs, repeater per Talk Group
// ============================================================
// RADIO TRAFFIC — SUMMARY CHARTS (2.58.0)
// ------------------------------------------------------------
// Two charts with one shape: a dashed curve per Talk Group (calls, or minutes
// since 2.59.0) or per repeater (minutes spoken), the total as bars below, and the list of names at
// the side that gives a curve its colour. Hourly shows the AVERAGE PER DAY, so
// a short and a long date range compare; Daily / Weekly / Monthly show sums.
// A date without data is a gap, never zero; an incomplete week or month is
// marked. Page text is Indonesian, headings and buttons English (the owner's
// choice).
//
// The call report does not say which repeater carried a call. The owner sets
// repeater (rp) and slot (sl) per Talk Group; both live on its entry in
// radioContacts/names.
//
// Time in use (2.59.0) = the sum of call durations. A call that runs past the
// hour is split over both hours; calls at the same moment all count, and the
// time with them counted once is shown apart.
// ============================================================
const RADIO_CHART_COLORS = ['#1757ac', '#d9480f', '#008a6e', '#101828', '#b0307e', '#7a5a00', '#6a3fd0', '#c01c28', '#4d7c0f', '#0e7490', '#7c4a2d', '#64748b'];
const RADIO_CHART_DASHES = ['9 5', '3 4', '15 4 3 4'];   // the next one each time the colours start over
const RADIO_REPEATERS_MAX = 10;
const _radioChartsNew = () => ({ view: 'r', per: 'h', unit: 'c', pick: { tg: null, rp: null }, use: { from: 7, to: 8, sum: false }, rows: null, width: 0 });
const _rtc = _radioChartsNew();
function _radioChartsReset() { Object.assign(_rtc, _radioChartsNew()); }

// ---- Periods (no DOM) ----
function _radioAddDays(day, n) { return new Date(Date.parse(day + 'T00:00:00Z') + n * 86400000).toISOString().slice(0, 10); }
// The columns of a chart: { k, label, title, days: dates with data, all: dates a full period has }.
function radioBuckets(per, from, to, has) {
    if (per === 'h') return Array.from({ length: 24 }, (_, h) => ({ k: String(h).padStart(2, '0'), label: String(h).padStart(2, '0'), title: _rtHour(h), days: 1, all: 1 }));
    const map = new Map();
    radioDateSpan(from, to).forEach(d => { const k = radioBucketKey(per, d); if (!map.has(k)) map.set(k, 0); if (has.has(d)) map.set(k, map.get(k) + 1); });
    const month = (k, o) => new Date(k + '-01T00:00:00Z').toLocaleDateString('id-ID', { ...o, timeZone: 'UTC' });
    return [...map].map(([k, days]) => per === 'd' ? { k, days, all: 1, label: _rtDate(k, false), title: `${RADIO_DAY_NAMES[radioWeekday(k)]}, ${_rtDate(k)}` }
        : per === 'w' ? { k, days, all: 7, label: _rtDate(k, false), title: `${_rtDate(k, false)} sampai ${_rtDate(_radioAddDays(k, 6))}` }
            : { k, days, all: new Date(Date.UTC(+k.slice(0, 4), +k.slice(5), 0)).getUTCDate(), label: month(k, { month: 'short', year: '2-digit' }), title: month(k, { month: 'long', year: 'numeric' }) });
}
function radioBucketKey(per, day, time) { return per === 'h' ? time.slice(0, 2) : per === 'd' ? day : per === 'w' ? _radioAddDays(day, -radioWeekday(day)) : day.slice(0, 7); }
// Seconds of one call in each clock hour it touches: [[hour, seconds], …]. Past midnight it goes on at 00.
function radioHourParts(t, sec) {
    const out = [];
    for (let at = +t.slice(0, 2) * 3600 + +t.slice(2, 4) * 60 + +t.slice(4, 6), end = at + sec; at < end;) {
        const h = Math.floor(at / 3600), s = Math.min(end, (h + 1) * 3600) - at;
        out.push([h % 24, s]); at += s;
    }
    return out;
}
// Per clock hour: sum = seconds of all calls, one = the same with simultaneous calls counted once, calls = calls started.
function radioUsage(rows) {
    const u = { sum: Array(24).fill(0), one: Array(24).fill(0), calls: Array(24).fill(0) }, last = new Map();
    [...rows].sort((a, b) => (a.day + a.t < b.day + b.t ? -1 : a.day + a.t > b.day + b.t ? 1 : 0)).forEach(r => {
        const at = +r.t.slice(0, 2) * 3600 + +r.t.slice(2, 4) * 60 + +r.t.slice(4, 6), end = at + r.sec, busy = Math.max(at, last.get(r.day) || 0);
        u.calls[+r.t.slice(0, 2)] += r.n;
        radioHourParts(r.t, r.sec).forEach(([h, s]) => { u.sum[h] += s * r.n; });
        if (end <= busy) return;
        const p = [busy / 3600, busy % 3600 / 60, busy % 60].map(x => String(Math.floor(x)).padStart(2, '0')).join('');
        radioHourParts(p, end - busy).forEach(([h, s]) => { u.one[h] += s; });
        last.set(r.day, end);
    });
    return u;
}
// Seconds in words: "43 detik", "2 menit 43 detik", "15 jam 6 menit".
function radioLama(sec) {
    const s = Math.round(sec), m = Math.floor(s / 60), t = Math.round(s / 60);
    if (s < 60) return `${s} detik`;
    if (s < 3600) return `${m} menit${s % 60 ? ` ${s % 60} detik` : ''}`;
    return `${_rtn(Math.floor(t / 60))} jam${t % 60 ? ` ${t % 60} menit` : ''}`;
}
// Fills x.h (per column) and x.n (whole range) for every series; `pick(row)` gives [series, amount] or null.
// timed: the amounts are minutes spoken, so Hourly splits a call over the hours it touches.
function radioFillSeries(series, buckets, per, dates, rows, pick, timed) {
    const at = new Map(buckets.map((b, i) => [b.k, i])), keys = new Map();
    series.forEach(x => { x.n = 0; x.h = buckets.map(b => (b.days ? 0 : null)); });
    let left = 0;
    rows.forEach(r => {
        const p = pick(r);
        if (!p) { left += r.n; return; }
        p[0].n += p[1];
        if (timed && per === 'h') { radioHourParts(r.t, r.sec).forEach(([h, s]) => { p[0].h[h] += s * r.n / 60 / dates; }); return; }
        let k = per === 'h' ? r.t.slice(0, 2) : keys.get(r.day);
        if (!k) keys.set(r.day, k = radioBucketKey(per, r.day, r.t));
        p[0].h[at.get(k)] += p[1] / (per === 'h' ? dates : 1);
    });
    series.sort((a, b) => b.n - a.n);
    return left;   // calls that belong to no series
}

// ---- Drawing helpers (no DOM) ----
// Smooth curve through every point that never rises above or falls below its neighbours
// (monotone cubic, Fritsch–Carlson), so it shows no value that is not in the data.
function radioCurve(P) {
    const n = P.length, d = P.slice(1).map((p, i) => (p[1] - P[i][1]) / (p[0] - P[i][0]));
    const m = P.map((_, i) => !d.length ? 0 : !i ? d[0] : i === n - 1 ? d[n - 2] : d[i - 1] * d[i] <= 0 ? 0 : 2 * d[i - 1] * d[i] / (d[i - 1] + d[i]));
    const o = (x, y) => `${x.toFixed(2)} ${y.toFixed(2)}`;
    return 'M' + o(...P[0]) + d.map((_, i) => { const h = (P[i + 1][0] - P[i][0]) / 3; return `C${o(P[i][0] + h, P[i][1] + m[i] * h)} ${o(P[i + 1][0] - h, P[i + 1][1] - m[i + 1] * h)} ${o(...P[i + 1])}`; }).join('');
}
// The curve of one series: broken where there is no data, and not drawn along zero.
function radioRuns(h, point) {
    let out = '', run = [];
    const flush = () => { if (run.length > 1) out += radioCurve(run); run = []; };
    h.forEach((n, i) => { if (n == null) { flush(); return; } if (i && !n && !h[i - 1]) flush(); run.push(point(n, i)); });
    flush();
    return out;
}
// A dot per column with a value; equal values share one dot, split into their colours.
function _radioDots(series, cx, y, small, big) {
    const at = new Map();
    series.forEach(x => { const max = Math.max(...x.h); x.h.forEach((n, i) => { if (!n) return; const k = `${i}|${y(n).toFixed(1)}`; if (!at.has(k)) at.set(k, []); at.get(k).push({ x, i, n, top: n === max }); }); });
    return [...at.values()].map(l => {
        const X = cx(l[0].i), Y = y(l[0].n), r = l.some(p => p.top) ? big : small;
        if (!r) return '';
        const p = i => { const a = i / l.length * 2 * Math.PI - Math.PI / 2; return `${(X + r * Math.cos(a)).toFixed(2)} ${(Y + r * Math.sin(a)).toFixed(2)}`; };
        return `<circle class="rt-c-ring" cx="${X}" cy="${Y}" r="${r + 1.5}"/>` + l.map(({ x }, i) => l.length === 1 ? `<circle class="rt-c-dot" data-s="${x.id}" cx="${X}" cy="${Y}" r="${r}" fill="${x.c}"/>`
            : `<path class="rt-c-dot" data-s="${x.id}" d="M${X} ${Y}L${p(i)}A${r} ${r} 0 0 1 ${p(i + 1)}Z" fill="${x.c}"/>`).join('');
    }).join('');
}
function _radioAxisTop(m) { if (m <= 1) return 1; const v = Math.max(2, m), p = 10 ** Math.floor(Math.log10(v)); return [1, 1.2, 1.5, 2, 3, 4, 5, 6, 8, 10].map(k => Math.round(k * p)).find(k => k >= v && k % 2 === 0); }
function _radioMinutes(x) { return x && x < 10 ? _rt1(x) : _rtn(Math.round(x)); }

// ---- Series ----
// The colour belongs to the Talk Group, not to its rank: refs are numbered in the order they
// first came in, so a filter or a new upload does not repaint the others.
function radioTalkGroups() {
    const refs = [..._rt.groups].sort((a, b) => a.slice(1) - b.slice(1)), seen = {};
    refs.forEach(r => { const n = radioName(r); seen[n] = (seen[n] || 0) + 1; });
    return refs.map((id, i) => ({ id, name: seen[radioName(id)] > 1 ? _rtWho(id) : radioName(id), ..._radioLook(i) }));
}
function _radioLook(i) { return { c: RADIO_CHART_COLORS[i % 12], dash: RADIO_CHART_DASHES[Math.floor(i / 12) % 3], again: i >= 12 }; }
function radioRepeater(ref) { const e = _rt.names && _rt.names.list[ref]; return e && e.rp ? { rp: e.rp, sl: e.sl || 0 } : null; }
function radioRepeaters() { return [...new Set(Object.values((_rt.names && _rt.names.list) || {}).map(e => e.rp).filter(Boolean))].sort((a, b) => a - b); }

// ---- The two charts ----
function _radioRenderCharts(rows) {
    if (rows) _rtc.rows = rows;
    const panel = document.getElementById('rtPanel-r');
    if (!_rtc.rows || panel.hidden || !panel.clientWidth) return;   // drawn once it is on screen
    _rtc.width = panel.clientWidth;
    const per = _rtc.per, hr = per === 'h', from = _rt.from || _rt.min, to = _rt.to || _rt.max;
    const dates = radioDateSpan(from, to).filter(d => _rt.has.has(d)).length, B = radioBuckets(per, from, to, _rt.has);
    const word = { h: 'jam', d: 'tanggal', w: 'minggu', m: 'bulan' }[per], Word = word[0].toUpperCase() + word.slice(1), busiest = `${Word} paling ramai`, avg = hr ? 'rata-rata ' : '', each = hr ? ' per hari' : '';
    const when = b => ({ h: 'pukul ', d: 'pada ', w: 'pada minggu ', m: 'pada bulan ' })[per] + b.title, tail = hr ? `, dihitung dari ${_rtn(dates)} tanggal.` : '.';
    document.querySelectorAll('#rtPer button').forEach(b => b.setAttribute('aria-pressed', b.dataset.per === per));
    document.getElementById('rtPerSub').textContent = { h: `Rata-rata per hari di tiap jam, dari ${_rtn(dates)} tanggal yang punya data.`, d: 'Jumlah di tiap tanggal.', w: 'Jumlah di tiap minggu, Senin sampai Minggu.', m: 'Jumlah di tiap bulan.' }[per];

    const tg = radioTalkGroups(), byRef = new Map(tg.map(x => [x.id, x]));
    const dur = _rtc.unit === 'd', calls = new Map();
    const other = radioFillSeries(tg, B, per, dates, _rtc.rows, r => { calls.set(r.b, (calls.get(r.b) || 0) + r.n); return byRef.has(r.b) ? [byRef.get(r.b), dur ? r.sec * r.n / 60 : r.n] : null; }, dur);
    if (dur) tg.forEach(x => { x.sub = `${_rtn(calls.get(x.id) || 0)} panggilan`; });
    document.querySelectorAll('#rtTgBy button').forEach(b => b.setAttribute('aria-pressed', b.dataset.by === _rtc.unit));
    const left = other ? `${_rtn(other)} panggilan ke perorangan atau nomor tanpa nama tidak masuk grafik ini.` : '';
    _radioChart('tg', tg, B, dur ? {
        fmt: _radioMinutes, unit: 'menit', head: 'Menit', none: 'Tidak ada waktu bicara ke Talk Group pada filter ini.',
        title: hr ? 'Rata-rata menit pemakaian per hari, tiap Talk Group' : `Menit pemakaian per ${word}, tiap Talk Group`, total: hr ? 'Semua Talk Group, rata-rata menit per hari' : `Total menit semua Talk Group per ${word}`,
        lead: (x, b, v) => `${Word} paling lama terpakai: <b>${b.title}</b>, ${avg}<b>${v} menit</b>${each}. Talk Group paling lama memakai: <b>${escapeHtml(x.name)}</b>, total ${radioLama(x.n * 60)}.`,
        example: (x, b, v) => `${when(b)} ${escapeHtml(x.name)} memakai radio ${avg}${v} menit${each}${tail}`,
        how: ['Talk Group yang dipilih di daftar. Awalnya 3 yang paling lama memakai.', 'Talk Group lainnya. Tekan namanya untuk memberi warna.', `${hr ? 'Rata-rata menit pemakaian per hari' : 'Menit pemakaian'} di ${word} itu. Titik besar adalah puncaknya, dua warna berarti nilainya sama.`, 'Semua Talk Group digabung. Merah lama terpakai, hijau sebentar.'],
        notes: ['Yang dijumlahkan adalah durasi panggilan, tanpa jeda diam di antaranya.', left]
    } : {
        fmt: _rtn, unit: 'panggilan', head: 'Total', none: 'Tidak ada panggilan ke Talk Group pada filter ini.',
        title: hr ? 'Rata-rata panggilan per hari, tiap Talk Group' : `Panggilan per ${word}, tiap Talk Group`, total: hr ? 'Semua Talk Group, rata-rata per hari' : `Total semua Talk Group per ${word}`,
        lead: (x, b, v) => `${busiest}: <b>${b.title}</b>, ${avg}<b>${v} panggilan</b>${each}. Talk Group terbanyak: <b>${escapeHtml(x.name)}</b>, total ${_rtn(x.n)} panggilan.`,
        example: (x, b, v) => `${when(b)} ada ${avg}${v} panggilan${each} ke ${escapeHtml(x.name)}${tail}`,
        how: ['Talk Group yang dipilih di daftar. Awalnya 3 yang terbanyak.', 'Talk Group lainnya. Tekan namanya untuk memberi warna.', `${hr ? 'Rata-rata panggilan per hari' : 'Jumlah panggilan'} di ${word} itu. Titik besar adalah puncaknya, dua warna berarti nilainya sama.`, 'Semua Talk Group digabung. Merah ramai, hijau sepi.'],
        notes: [left]
    });

    const all = radioRepeaters(), set = all.length > 0, only = +document.getElementById('rtRp').value;
    document.getElementById('rtRpChart').hidden = !set; document.getElementById('rtRpNone').hidden = set;
    if (!set) {
        document.getElementById('rtRpNone').innerHTML = isOwner() ? '<p>File dari sistem radio tidak menyebut repeater. Pilih repeater dan slot untuk tiap Talk Group, lalu grafiknya muncul di sini.</p><button type="button" class="btn btn-secondary" onclick="openRadioRepeaters()"><i class="fas fa-tower-broadcast" aria-hidden="true"></i> Atur repeater</button>' : '<p>Grafik ini muncul setelah admin mengatur repeater untuk tiap Talk Group.</p>';
        return;
    }
    const rp = all.map(n => ({ id: 'r' + n, no: n, name: `Repeater ${n}`, ..._radioLook(n - 1), slots: [0, 1, 2].map(() => Array(24).fill(0)) })).filter(x => !only || x.no === only), byNo = new Map(rp.map(x => [x.no, x]));
    const noRp = radioFillSeries(rp, B, per, dates, _rtc.rows, r => {
        const m = radioRepeater(r.b), x = m && byNo.get(m.rp);
        if (!x) return null;
        radioHourParts(r.t, r.sec).forEach(([h, s]) => { x.slots[m.sl][h] += s * r.n / 60; });
        return [x, r.sec * r.n / 60];
    }, true);
    const sum = a => a.reduce((n, v) => n + v, 0), whole = sum(rp.map(x => x.n));
    rp.forEach(x => { x.sub = [1, 2, 0].map(s => [s, sum(x.slots[s])]).filter(([s, v]) => s || v).map(([s, v]) => `${s ? `Slot ${s}` : 'Tanpa slot'}: ${_radioMinutes(v)}`).join(' · '); });
    const top = rp.flatMap(x => [1, 2].map(s => { const v = Math.max(...x.slots[s]); return { x, s, v, h: x.slots[s].indexOf(v) }; })).sort((a, b) => b.v - a.v)[0];
    _radioChart('rp', rp, B, {
        fmt: _radioMinutes, unit: 'menit', head: 'Menit', none: 'Tidak ada waktu bicara lewat repeater pada filter ini.',
        title: hr ? 'Rata-rata menit bicara per hari, tiap repeater' : `Menit bicara per ${word}, tiap repeater`, total: hr ? 'Semua repeater, rata-rata menit per hari' : `Total menit semua repeater per ${word}`,
        lead: (x, b) => `Repeater tersibuk: <b>${x.name}</b>, total <b>${_radioMinutes(x.n)} menit</b> bicara${only ? '' : ` (${_rt1(x.n / whole * 100)}% dari semua repeater)`}. ${busiest}: <b>${b.title}</b>.`,
        example: (x, b, v) => `${when(b)} ${x.name} dipakai bicara ${avg}${v} menit${each}${tail}`,
        how: ['Repeater yang dipilih di daftar. Awalnya 3 yang tersibuk.', 'Repeater lainnya. Tekan namanya untuk memberi warna.', `${hr ? 'Rata-rata menit bicara per hari' : 'Menit bicara'} di ${word} itu. Titik besar adalah puncaknya.`, 'Semua repeater digabung. Merah ramai, hijau sepi.'],
        notes: [top && top.v ? `Slot tersibuk: ${top.x.name} slot ${top.s}. Pada pukul ${_rtHour(top.h)}, slot itu rata-rata terpakai ${_rt1(top.v / 60 / dates * 100)}% dari 60 menit.` : '',
            noRp ? `${_rtn(noRp)} panggilan ke Talk Group atau nomor yang belum punya repeater tidak dihitung di grafik ini.` : '']
    });
}
function _radioChart(key, S, B, o) {
    const $ = id => document.getElementById(`rt${key === 'tg' ? 'Tg' : 'Rp'}${id}`), phone = window.innerWidth < 640, nb = B.length, hr = _rtc.per === 'h', fmt = v => (hr ? _rt1(v) : o.fmt(v));
    const on = _rtc.pick[key] || new Set(S.filter(x => x.n).slice(0, 3).map(x => x.id)), A = S.filter(x => x.n && on.has(x.id)), rest = S.filter(x => x.n && !on.has(x.id));
    const T = B.map((b, i) => (b.days ? S.reduce((n, x) => n + x.h[i], 0) : null)), tm = Math.max(0, ...T), peak = T.indexOf(tm), part = b => b.days > 0 && b.days < b.all;
    $('Lead').innerHTML = tm ? o.lead(S[0], B[peak], fmt(tm)) : o.none;
    $('Unit').textContent = o.head;
    $('Top').disabled = !_rtc.pick[key]; $('All').disabled = S.every(x => on.has(x.id));
    $('List').innerHTML = S.map(x => `<button type="button" class="rt-row" data-s="${x.id}" aria-pressed="${on.has(x.id)}" onclick="radioPick('${key}', '${x.id}')"><i${on.has(x.id) ? ` class="${x.again ? 'rt-row__again' : ''}" style="--c:${x.c}"` : ''}></i><span>${escapeHtml(x.name)}</span><b>${o.fmt(x.n)}</b>${x.sub ? `<small>${x.sub}</small>` : ''}</button>`).join('');

    // Curves on top, total bars below: each band has its own scale, the columns are shared.
    const w = Math.max(260, $('Plot').clientWidth), g = phone ? 34 : 44, cw = (w - g) / nb, cx = i => g + cw * (i + .5), top = _radioAxisTop(Math.max(0, ...S.flatMap(x => x.h))), y = v => 290 - v / top * 250;
    const path = x => radioRuns(x.h, (n, i) => [cx(i), y(n)]), every = Math.ceil(nb * (hr ? (phone ? 34 : 24) : _rtc.per === 'm' ? 48 : 46) / (w - g)), tight = cw < 9, bw = Math.max(1, Math.min(44, cw * (nb > 12 ? .8 : .6)));
    const gap = (i, at, h) => `<rect x="${g + cw * i + 1}" y="${at}" width="${Math.max(1, cw - 2)}" height="${h}" fill="url(#rtNd-${key})"/>`;
    const labels = [], peaks = [...A].sort((a, b) => Math.max(...b.h) - Math.max(...a.h)).map(x => {
        const v = Math.max(...x.h), i = x.h.indexOf(v), X = cx(i), Y = y(v) - 12;
        if (labels.some(l => Math.abs(l[0] - X) < 34 && Math.abs(l[1] - Y) < 16) || A.some(z => z !== x && Math.abs(y(z.h[i]) - Y) < 9)) return '';
        labels.push([X, Y]);
        return `<text class="rt-c-peak" data-s="${x.id}" x="${X}" y="${Y}" text-anchor="middle">${fmt(v)}</text>`;
    }).join('');
    const tip = i => `${hr ? 'Pukul ' : ''}${B[i].title}` + (T[i] == null ? '\nTidak ada data' : (part(B[i]) ? `\n${B[i].days} dari ${B[i].all} tanggal punya data` : '') + `\nTotal: ${fmt(T[i])} ${o.unit}${hr ? ' per hari' : ''}`
        + S.filter(x => x.h[i]).sort((a, b) => b.h[i] - a.h[i]).map(x => `\n${x.name}: ${fmt(x.h[i])}`).join(''));
    $('Plot').innerHTML = `<svg class="rt-c" height="456" viewBox="0 0 ${w} 456"><defs><pattern id="rtNd-${key}" width="7" height="7" patternUnits="userSpaceOnUse" patternTransform="rotate(45)"><path d="M0 0V7"/></pattern></defs><text class="rt-c-title" x="0" y="14">${o.title}</text>`
        + B.map((b, i) => (b.days ? '' : gap(i, 40, 250) + gap(i, 352, 78))).join('')
        + [0, top / 2, top].map(v => `<line class="${v ? 'rt-c-grid' : 'rt-c-axis'}" x1="${g}" x2="${w}" y1="${y(v)}" y2="${y(v)}"/><text x="${g - 8}" y="${y(v) + 4}" text-anchor="end">${_rtn(v)}</text>`).join('')
        + `<text class="rt-c-title" x="0" y="326">${o.total}</text><line class="rt-c-axis" x1="${g}" x2="${w}" y1="430" y2="430"/>${hr ? '<text x="0" y="449">Jam</text>' : ''}`
        + T.map((n, i) => { const h = (n || 0) / (tm || 1) * 78;
            return (n == null ? '' : `<rect class="rt-c-bar${part(B[i]) ? ' rt-c-bar--part' : ''}" x="${cx(i) - bw / 2}" y="${430 - h}" width="${bw}" height="${h}" rx="${Math.min(2, bw / 3)}" fill="${radioHue(n / (tm || 1))}"/>`)
                + (tm && i === peak ? `<text class="rt-c-value" x="${cx(i)}" y="${424 - h}" text-anchor="middle">${fmt(n)}</text>` : '')
                + (i % every || (!hr && cx(i) + 22 > w + 12) ? '' : `<text x="${cx(i)}" y="449" text-anchor="middle">${B[i].label}${part(B[i]) ? '*' : ''}</text>`); }).join('')
        + rest.map(x => `<path class="rt-c-rest" data-s="${x.id}" d="${path(x)}"/>` + (nb <= 8 ? x.h.map((n, i) => (n ? `<circle class="rt-c-restdot" cx="${cx(i)}" cy="${y(n)}" r="3"/>` : '')).join('') : '')).join('')
        + A.map(x => `<path class="rt-c-line" data-s="${x.id}" stroke="${x.c}" stroke-dasharray="${x.dash}" d="${path(x)}"/>`).join('')
        + _radioDots(A, cx, y, tight ? 0 : phone ? 2.75 : 4, phone || tight ? 4.5 : 6) + peaks
        + T.map((_, i) => `<rect ${_rtTip(tip(i), 'rt-c-hit')} x="${g + cw * i}" y="30" width="${cw}" height="400"/>`).join('') + '</svg>';

    const first = A[0], v = first ? Math.max(...first.h) : 0, at = first ? first.h.indexOf(v) : 0, c = first ? first.c : RADIO_CHART_COLORS[0];
    $('Example').hidden = !v;
    if (v) $('Example').innerHTML = `<b>Contoh membaca:</b> titik tertinggi ${escapeHtml(first.name)} ada di ${hr ? 'jam ' : ''}<b>${B[at].label}</b> dengan angka <b>${fmt(v)}</b>. Artinya, ${o.example(first, B[at], fmt(v))}`;
    const icon = [`<path class="rt-c-line" d="M0 9H34" stroke="${c}" stroke-dasharray="9 5"/>`, '<path class="rt-c-rest" d="M0 9H34"/>', `<circle cx="9" cy="9" r="4" fill="${c}"/><circle cx="25" cy="9" r="6.5" fill="${c}"/>`,
        [[3, 7, 0], [13, 12, .5], [23, 18, 1]].map(([x, h, k]) => `<rect x="${x}" y="${18 - h}" width="7" height="${h}" rx="1.5" fill="${radioHue(k)}"/>`).join('')];
    const notes = [B.some(part) ? `* ${_rtc.per === 'w' ? 'Minggu' : 'Bulan'} yang belum lengkap: sebagian tanggalnya tidak punya data atau di luar filter. Batangnya dibuat pudar, jadi jangan langsung dibandingkan.` : '',
        B.some(b => !b.days) ? 'Arsiran berarti tidak ada data, bukan nol panggilan.' : '', _rtc.per === 'm' && nb === 1 ? 'Rentang tanggal ini baru berisi satu bulan, jadi belum ada kurvanya.' : '',
        tight ? 'Rentangnya panjang, jadi hanya titik puncak yang ditampilkan. Persempit tanggal atau pakai Weekly agar lebih mudah dibaca.' : '', ...o.notes].filter(Boolean);
    $('How').innerHTML = ['Garis berwarna', 'Garis abu-abu', 'Titik', 'Batang'].map((t, i) => `<div><svg viewBox="0 0 34 18" aria-hidden="true">${icon[i]}</svg><span><b>${t}</b>${o.how[i]}</span></div>`).join('') + notes.map(n => `<p>${n}</p>`).join('');
}

// ---- Time in use per hour (Details) ----
const _rtJam = h => `${String(h).padStart(2, '0')}.00`;
function _radioRenderUsage(rows) {
    const $ = id => document.getElementById('rtUse' + id), { from, to, sum } = _rtc.use, table = _rt.table.u, phone = window.innerWidth < 640;
    const u = radioUsage(rows), dates = radioDateSpan(_rt.from || _rt.min, _rt.to || _rt.max).filter(d => _rt.has.has(d)).length;
    const add = a => a.slice(from, to).reduce((n, v) => n + v, 0), all = add(u.sum), calls = add(u.calls), perDay = calls / dates;
    const opts = (a, n, v) => Array.from({ length: n }, (_, i) => `<option value="${a + i}"${a + i === v ? ' selected' : ''}>${_rtJam(a + i)}</option>`).join('');
    $('From').innerHTML = opts(0, 24, from); $('To').innerHTML = opts(from + 1, 24 - from, to);
    $('Out').innerHTML = [['day', 'Rata-rata per hari', radioLama(all / dates), `${perDay % 1 && perDay < 10 ? _rt1(perDay) : _rtn(Math.round(perDay))} panggilan per hari`], ['sum', 'Total', radioLama(all), `${_rtn(calls)} panggilan, ${_rtn(dates)} tanggal`],
        ['one', 'Yang bersamaan dihitung sekali', radioLama(add(u.one)), 'total saat ada yang memakai radio']].map(k => `<div data-use="${k[0]}"><small>${k[1]}</small><b>${k[2]}</b><small>${k[3]}</small></div>`).join('');
    $('By').hidden = table;
    $('By').querySelectorAll('button').forEach(b => b.setAttribute('aria-pressed', (b.dataset.by === 'sum') === sum));
    const V = u.sum.map(s => s / 60 / (sum ? 1 : dates)), max = Math.max(...V), peak = V.indexOf(max), top = _radioAxisTop(max), short = x => (phone ? x.replace('menit', 'mnt').replace('detik', 'dtk') : x);
    $('Plot').innerHTML = table
        ? _rtTable(['Jam', 'Panggilan', phone ? 'Per hari' : 'Rata-rata per hari', 'Total'], u.sum.map((s, h) => [phone ? `${_rtJam(h).slice(0, 2)}–${_rtJam(h + 1).slice(0, 2)}` : `${_rtJam(h)}–${_rtJam(h + 1)}`, _rtn(u.calls[h]), short(radioLama(s / dates)), short(radioLama(s))].map(x => `<span class="rt-nowrap">${x}</span>`)))
        : _rtColumns(top, V.map((v, h) => {
            const text = `Pukul ${_rtJam(h)}–${_rtJam(h + 1)}\n${radioLama(u.sum[h] / dates)} per hari\nTotal ${radioLama(u.sum[h])}\n${_rtn(u.calls[h])} panggilan`, on = h >= from && h < to;
            return `<i tabindex="0" role="button" aria-pressed="${on}" data-h="${h}" aria-label="${text.replace(/\n/g, ', ')}" data-rt-tip="${text}"><u style="height:${v / top * 100}%;background:${radioHue(max ? v / max : 0)}">${max && h === peak ? `<b class="rt-nowrap">${_rt1(v)} mnt</b>` : ''}</u></i>`;
        }).join(''), V.map((_, h) => `<span${h >= from && h < to ? ' class="on"' : ''}>${phone && h % 3 ? '' : _rtJam(h).slice(0, 2)}</span>`).join(''), ' mnt');
    $('Note').textContent = `${table ? '' : 'Tekan satu batang untuk memilih jamnya. '}Panggilan yang melewati batas jam dibagi: bagian sebelum pukul 08.00 masuk ke jam 07, sisanya ke jam 08.`;
}
// Which hours: a new start keeps the length of the span; one bar = that hour.
function radioUse(change) {
    const u = _rtc.use, long = u.to - u.from;
    Object.assign(u, change);
    if ('from' in change && !('to' in change)) u.to = Math.min(24, u.from + long);
    _radioRenderUsage(_rtc.rows);
}

// ---- Buttons ----
function radioUnit(unit) { _rtc.unit = unit; _radioRenderCharts(); }
function radioPeriod(per) { _rtc.per = per; _radioRenderCharts(); }
// id = one name; 'all' = colour every one; nothing = back to the three busiest.
function radioPick(key, id) {
    const list = document.getElementById(key === 'tg' ? 'rtTgList' : 'rtRpList'), rows = [...list.children];
    if (!id) _rtc.pick[key] = null;
    else if (id === 'all') _rtc.pick[key] = new Set(rows.map(b => b.dataset.s));
    else {
        const set = new Set(rows.filter(b => b.getAttribute('aria-pressed') === 'true').map(b => b.dataset.s));
        if (!set.delete(id)) set.add(id);
        _rtc.pick[key] = set;
    }
    _radioRenderCharts();
    if (id && id !== 'all') { const b = list.querySelector(`[data-s="${id}"]`); if (b) b.focus({ preventScroll: true }); }
}
function radioView(v) {
    _rtc.view = v;
    ['r', 'd', 'e'].forEach(k => {
        const b = document.getElementById('rtNav-' + k), on = k === v;
        b.setAttribute('aria-selected', on); b.tabIndex = on ? 0 : -1;
        document.getElementById('rtPanel-' + k).hidden = !on;
    });
    if (v === 'r') _radioRenderCharts();
}
function _radioBadge(open) {
    const b = document.getElementById('rtNavBadge');
    b.textContent = _rtn(open); b.hidden = !open;
    document.getElementById('rtNav-e').setAttribute('aria-label', open ? `Emergency, ${_rtn(open)} belum dicek` : 'Emergency');
}

// ---- Repeater per Talk Group (owner) ----
// rows: [{ ref, rp, sl }]; rp 0 takes the Talk Group off its repeater.
function radioSetRepeaters(names, ids, rows) {
    const c = radioContactsCopy(names, ids);
    rows.forEach(({ ref, rp, sl }) => {
        const e = c.names.list[ref];
        if (!e) return;
        delete e.rp; delete e.sl;
        if (rp) { e.rp = rp; if (sl) e.sl = sl; }
    });
    return c;
}
function openRadioRepeaters() {
    if (!isOwner() || !_rt.ids || !_rt.groups) return;
    const l = _rt.names.list, refs = [...new Set([..._rt.groups, ...Object.keys(l).filter(k => l[k].rp)])].map(ref => [ref, _rtWho(ref), radioIdText(ref)]).sort((a, b) => a[2].localeCompare(b[2], undefined, { numeric: true }));
    const pick = (k, name, label, opts, v) => `<select class="form-select" data-k="${k}" aria-label="${label} ${escapeHtml(name)}">${opts.map(([x, t]) => `<option value="${x}"${x === v ? ' selected' : ''}>${t}</option>`).join('')}</select>`;
    document.getElementById('rtRpRows').innerHTML = refs.length ? refs.map(([ref, name]) => {
        const m = radioRepeater(ref) || { rp: 0, sl: 0 };
        return `<div class="rt-rp__row" data-ref="${ref}"><span>${escapeHtml(name)}</span>${pick('rp', name, 'Repeater', [[0, 'Tanpa repeater'], ...Array.from({ length: RADIO_REPEATERS_MAX }, (_, i) => [i + 1, `Repeater ${i + 1}`])], m.rp)}${pick('sl', name, 'Slot', [[0, 'Tanpa slot'], [1, 'Slot 1'], [2, 'Slot 2']], m.sl)}</div>`;
    }).join('') : '<p class="rt-mute">Belum ada Talk Group di data yang dimuat.</p>';
    document.getElementById('rtRpSave').disabled = !refs.length;
    document.getElementById('radioRpModal').classList.add('open');
}
function closeRadioRepeaters() { document.getElementById('radioRpModal').classList.remove('open'); }
async function saveRadioRepeaters() {
    if (!isOwner() || _rt.busy) return;
    if (navigator.onLine === false) { showToast('Menyimpan repeater membutuhkan koneksi internet', 'warning'); return; }
    const rows = [...document.querySelectorAll('#rtRpRows .rt-rp__row')].map(el => ({ ref: el.dataset.ref, rp: +el.querySelector('[data-k="rp"]').value, sl: +el.querySelector('[data-k="sl"]').value }));
    if (rows.some(r => r.sl && !r.rp)) { showToast('Ada slot yang diisi tanpa repeater', 'warning'); return; }
    _rt.busy = true;
    try {
        await cloudCall('saveRadioContacts', (names, ids) => radioSetRepeaters(names, ids, rows));
        logEvent({ action: 'update', unitName: '[Radio HT] Repeater', field: 'Talk Group', before: '', after: `${rows.filter(r => r.rp).length} Talk Group punya repeater` });
        closeRadioRepeaters(); showToast('Pengaturan repeater tersimpan', 'success');
    } catch (err) {
        console.error('[radio] repeaters not saved:', err);
        showToast(_radioWriteError(err), 'error');
    } finally { _rt.busy = false; }
}

document.addEventListener('DOMContentLoaded', () => {
    document.getElementById('rtNav').addEventListener('keydown', e => {
        const step = { ArrowRight: 1, ArrowLeft: -1 }[e.key];
        if (!step) return;
        const v = ['r', 'd', 'e'][(['r', 'd', 'e'].indexOf(_rtc.view) + step + 3) % 3];
        radioView(v); document.getElementById('rtNav-' + v).focus();
    });
    const bars = document.getElementById('rtUsePlot'), pickHour = e => {
        const b = e.target.closest('[data-h]');
        if (!b || (e.key && e.key !== 'Enter' && e.key !== ' ')) return;
        e.preventDefault();
        const h = +b.dataset.h;
        radioUse({ from: h, to: h + 1 });
        bars.querySelector(`[data-h="${h}"]`).focus({ preventScroll: true });
    };
    bars.addEventListener('click', pickHour); bars.addEventListener('keydown', pickHour);
    // Pointing at a name brings its curve forward.
    [['rtTg', 'rtTgList'], ['rtRpChart', 'rtRpList']].forEach(([box, list]) => {
        const show = id => {
            const el = document.getElementById(box);
            el.classList.toggle('rt-chart--focus', !!id);
            el.querySelectorAll('svg [data-s]').forEach(x => x.classList.toggle('on', x.dataset.s === id));
        };
        const l = document.getElementById(list);
        l.addEventListener('pointerover', e => { const b = e.target.closest('.rt-row'); if (b && e.pointerType === 'mouse') show(b.dataset.s); });
        l.addEventListener('focusin', e => { if (e.target.matches('.rt-row:focus-visible')) show(e.target.dataset.s); });
        ['pointerleave', 'focusout'].forEach(v => l.addEventListener(v, () => show('')));
    });
    // The drawing has the width of its card: draw again when that changes.
    const panel = document.getElementById('rtPanel-r');
    new ResizeObserver(() => { if (currentView === 'radio' && _rt.state === 'ok' && panel.clientWidth && panel.clientWidth !== _rtc.width) _radioRenderCharts(); }).observe(panel);
});
__otPartLoaded('radio-charts');
