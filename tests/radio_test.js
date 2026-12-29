// 2.56.0 — Trafik Radio HT (js/radio.js): baca CSV, cegah data dobel, angka,
// filter, tindak lanjut darurat, dispatcher, dan ID yang hanya untuk owner.
// 2.58.0 (js/radio-charts.js): tab, grafik Talk Group / Repeater, periode, repeater per Talk Group.
// 2.59.0: lama pemakaian (Calls / Duration, per jam di Details).
// Semua nama, ID dan angka di sini karangan.
const { launch, BASE_URL } = require('./_env');

(async () => {
    const b = await launch();
    const page = await b.newPage({ viewport: { width: 1366, height: 900 } });
    const errors = [];
    page.on('pageerror', e => { if (!/Chart is not defined/.test(e.message)) errors.push(e.message); });
    await page.goto(BASE_URL + '/index.html', { waitUntil: 'load' });
    await page.waitForTimeout(1000);

    await page.addScriptTag({ content: `(async () => { try {
        const T = []; const t = (n, g, w) => T.push({ n, g, w, pass: JSON.stringify(g) === JSON.stringify(w) });
        const tick = ms => new Promise(r => setTimeout(r, ms || 30));
        const $ = id => document.getElementById(id);
        const toasts = []; window.showToast = m => toasts.push(String(m));
        const clone = x => (x == null ? null : JSON.parse(JSON.stringify(x)));
        const ok = () => Promise.resolve();
        // Server tiruan: menyimpan dokumen dan memberi tahu pelanggan, seperti Firestore.
        const db = { days: {}, names: null, ids: null, follow: {} }, sub = {}, events = [];
        let idsAsked = 0, fail = null, txRuns = 1;
        const emit = { days: () => sub.days && sub.days(Object.values(db.days).map(clone).sort((x, y) => x.day < y.day ? 1 : -1), false),
            names: () => sub.names && sub.names(clone(db.names), false), ids: () => sub.ids && sub.ids(clone(db.ids)), follow: () => sub.follow && sub.follow(Object.values(db.follow).map(clone)) };
        const listen = k => cb => { sub[k] = cb; setTimeout(emit[k], 0); return () => { delete sub[k]; }; };
        window.cloud = { isReady: true, addHistoryEvents: l => { events.push(...clone(l)); return ok(); }, logExport: ok, newExportLogId: () => 'x',
            subscribeRadioDays: (n, cb, err) => { if (fail) { setTimeout(() => err(fail), 0); return () => {}; } return listen('days')(cb); },
            subscribeRadioNames: listen('names'), subscribeRadioIds: cb => { idsAsked++; return listen('ids')(cb); }, subscribeRadioFollowups: listen('follow'),
            getRadioDays: ds => Promise.resolve(ds.map(d => clone(db.days[d])).filter(Boolean)),
            saveRadioContacts: async merge => { if (fail) throw fail; let n; for (let i = 0; i < txRuns; i++) n = merge(clone(db.names), clone(db.ids)); db.names = clone(n.names); db.ids = clone(n.ids); emit.names(); emit.ids(); return clone(n); },
            saveRadioDays: async (ds, merge) => { if (fail) throw fail; let sum = 0; ds.forEach(d => { let r; for (let i = 0; i < txRuns; i++) r = merge(d, clone(db.days[d])); sum += r.added; if (r.doc) db.days[d] = clone(r.doc); }); emit.days(); return sum; },
            saveRadioFollowup: async rec => { if (fail) throw fail; db.follow[rec.id] = { ...db.follow[rec.id], ...clone(rec) }; emit.follow(); } };
        const owner = { uid: 'o', role: 'owner', status: 'active', email: 'o@x.id', displayName: 'Admin Uji' }, staff = { uid: 's', role: 'khl', status: 'active', email: 's@x.id' };
        const login = d => { stopRadio(); currentUser = { uid: d.uid, email: d.email }; currentUserDoc = d; cloudInitialized = true; hideAuthGates(); applyRoleGating(); };
        login(owner);

        // ---------- CSV buatan: BOM, dan tab di akhir waktu seperti file aslinya ----------
        const H = 'Caller,Callee,Call Mode,Call type,Duplex mode,Call priority,Setup time,Initiation time,Call duration';
        const row = (a, b, when, dur, type, init) => [a, b, 'Normal call', type || 'Voice group call', 'Half-duplex', type || 'Normal call', when + '\\t', (init || when) + '\\t', dur + '\\t'].join(',');
        const csv = rows => '\\uFEFF' + [H, ...rows].join('\\r\\n') + '\\r\\n';
        const file = (rows, name) => new File([Array.isArray(rows) ? csv(rows) : rows], name || 'laporan.csv', { type: 'text/csv' });

        // ---------- membaca satu nilai ----------
        t('nama dan ID: kurung terakhir', [radioParty(' Tim (AB) - Panen(41) '), radioParty('abc1(abc1)'), radioParty('tanpa kurung'), radioParty('x()')], [{ name: 'Tim (AB) - Panen', id: '41' }, { name: 'abc1', id: 'abc1' }, null, null]);
        t('waktu apa adanya, tanggal mustahil ditolak', [radioTime('2026-01-05 23:59:58\\t').day, radioTime('2026-01-05 23:59:58\\t').t, radioTime('2026-02-30 10:00:00'), radioTime('05/01/2026 10:00')], ['2026-01-05', '235958', null, null]);
        t('durasi ke detik', [radioSeconds('00:00:06\\t'), radioSeconds('01:02:03'), radioSeconds('6'), radioSeconds('')], [6, 3723, null, null]);

        // ---------- halaman kosong ----------
        navigateTo('radio');
        t('sebelum server menjawab: memuat', [/Memuat data/.test($('rtState').textContent), $('rtPage').hidden], [true, true]);
        await tick();
        t('kosong: pesan, dan owner bisa upload', [/Belum ada data/.test($('rtState').textContent), $('rtUpBtn').hidden, $('rtUpBtn').disabled, $('rtExportBtn').disabled], [true, false, false, true]);

        // ---------- unggahan pertama ----------
        const A = ['Budi(7001)', 'Tim Mawar(41)'], twin = row('Sari(7002)', 'Tim Mawar(41)', '2026-01-05 09:00:00', '00:00:10');
        const f1 = [
            row(...A, '2026-01-05 09:15:20', '00:00:06'), twin, twin, twin,
            row('7003(7003)', 'Tim Melati & Co (TM)(42)', '2026-01-05 10:00:00', '00:00:00'),
            row('abc1(abc1)', 'Tim Mawar(41)', '2026-01-07 09:30:00', '00:00:20'),
            row('ABC1(8001)', '99(99)', '2026-01-07 11:00:00', '00:00:04'),
            row('Budi(7001)', 'EMERGENCY / SOS(49)', '2026-01-07 12:00:00', '00:00:08', 'Emergency call'),
            row('Budi(7001)', 'EMERGENCY / SOS(49)', '2026-01-07 12:05:00', '00:00:02'),
            row('Budi(7001)', 'Sari(7002)', '2026-01-07 13:00:00', '00:00:30', 'Voice private call', '2026-01-07 12:59:58')];
        const bad = [row('tanpa id', 'Tim Mawar(41)', '2026-01-05 09:00:00', '00:00:01'), row(...A, '2026-01-05 09:00:00', '')];
        openRadioUpload();
        await radioPickFiles([file([...f1, ...bad], 'satu.csv'), file('Unit,Site\\r\\nT1,A\\r\\n', 'unit.csv')]);
        const up = () => $('rtUpBody').textContent;
        t('laporan: dibaca, baru, sudah ada, kembar, gagal', [...document.querySelectorAll('#rtUpBody dd')].map(x => x.textContent), ['12', '10', '0', '2', '2']);
        t('baris gagal disebut nomor dan sebabnya', [/Baris 12: pemanggil tidak berbentuk/.test(up()), /Baris 13: durasi kosong/.test(up())], [true, true]);
        t('file dengan kolom lain ditolak, kolomnya disebut', /unit\\.csv ditolak\\s*Kolom yang tidak ditemukan: Caller, Callee/.test(up()), true);
        t('belum ada yang tersimpan sebelum tombol ditekan', [Object.keys(db.days).length, db.names], [0, null]);
        txRuns = 2;   // Firestore boleh mengulang transaksi
        await saveRadioUpload(); await tick();
        txRuns = 1;
        t('tersimpan per tanggal; dialog tertutup', [Object.keys(db.days).sort(), db.days['2026-01-05'].calls, db.days['2026-01-07'].calls, $('radioUploadModal').classList.contains('open')], [['2026-01-05', '2026-01-07'], 5, 5, false]);
        const kpi = k => document.querySelector('#rtKpi [data-kpi="' + k + '"] b').textContent;
        const all = () => ['total', 'peak', 'team', 'avg', 'use', 'em'].map(kpi);
        const first = ['10', '09.00–09.59', 'Tim Mawar', '10,0 detik', '1 menit 40 detik', '1'];
        t('kartu ringkasan', all(), first);
        t('kembar dan 0 detik disebut', [/2 baris kembar/.test($('rtSum').textContent), /1 panggilan 0 detik/.test($('rtSum').textContent)], [true, true]);

        // ---------- ID tidak bocor ke dokumen yang dibaca semua akun ----------
        const pub = JSON.stringify([db.days, db.names, db.follow]);
        t('dokumen umum tanpa ID', ['7001', '7002', '7003', '8001', 'abc1'].filter(x => pub.includes(x)), []);
        t('dokumen ID lengkap', Object.values(db.ids.ids).sort(), ['41', '42', '49', '7001', '7002', '7003', '8001', '99', 'abc1']);
        t('abc1 dan ABC1 tidak digabung', new Set(Object.entries(db.ids.ids).filter(e => ['abc1', '8001'].includes(e[1])).map(e => e[0])).size, 2);
        t('riwayat tanpa ID', ['7001', 'abc1'].filter(x => JSON.stringify(events).includes(x)), []);

        // ---------- tidak dobel ----------
        const upload = async (...files) => { openRadioUpload(); await radioPickFiles(files); const n = _rt.upload.added; await saveRadioUpload(); await tick(); closeRadioUpload(); return n; };
        openRadioUpload(); await radioPickFiles([file(f1)]);
        t('file yang sama: tidak ada tombol simpan', [_rt.upload.added, $('rtUpSave').hidden, /sudah tersimpan sebelumnya/.test(up())], [0, true, true]);
        closeRadioUpload();
        t('dua file yang sama sekaligus', [await upload(file(f1), file(f1)), all()], [0, first]);
        t('nama diganti di sistem radio: panggilan lama tidak dobel', [await upload(file([row('Budi Baru(7001)', 'Tim Mawar(41)', '2026-01-05 09:15:20', '00:00:06')])), kpi('total')], [0, '10']);
        t('kembar 4 kali di file baru: hanya kelebihannya', [await upload(file([twin, twin, twin, twin])), kpi('total')], [1, '11']);
        t('durasi beda 1 detik = panggilan lain', [await upload(file([row(...A, '2026-01-05 09:15:20', '00:00:07')])), kpi('total')], [1, '12']);

        // ---------- grafik ----------
        const nd = () => [...document.querySelectorAll('#rtDaily .rt-nd')].map(x => x.dataset.day);
        t('tanggal tanpa data ditandai', [nd(), /tidak ada data/.test(document.querySelector('#rtDaily .rt-nd').textContent)], [['2026-01-06'], true]);
        t('24 batang jam, jam puncak diberi angka', [document.querySelectorAll('#rtHour .rt-bars > i').length, document.querySelector('#rtHour u > b').textContent], [24, '7']);
        t('merah untuk puncak, hijau untuk kosong', [radioHue(1), radioHue(0)], ['rgb(217,45,32)', 'rgb(93,187,123)']);
        t('heatmap: 2 hari berisi angka, 5 hari tidak ada data', [document.querySelectorAll('#rtHeat i').length, document.querySelectorAll('#rtHeat .rt-nd').length], [48, 5]);
        const rank = () => [...document.querySelectorAll('#rtRank > div:not(.rt-rank__head) p')].map(p => [...p.children].slice(0, 3).map(x => x.textContent.trim()));
        t('peringkat: grup bernama, sisanya Lainnya', rank(), [['Tim Mawar (41)', '7', '58,3%'], ['EMERGENCY / SOS (49)', '2', '16,7%'], ['Tim Melati & Co (TM) (42)', '1', '8,3%'], ['Lainnya perorangan dan nomor tanpa nama', '2', '16,7%']]);
        const tab = document.querySelector('#rtDaily').parentElement.querySelector('.btn');
        radioToggleTable('d', tab);
        t('tabel harian', [...document.querySelectorAll('#rtDaily tbody tr')].map(r => [...r.children].map(c => c.textContent).join(' ')), ['Sen, 5 Jan 7 09.00 10.00', 'Sel, 6 Jan tidak ada data – –', 'Rab, 7 Jan 5 09.30 13.00']);
        radioToggleTable('d', tab);

        // ---------- filter ----------
        $('rtZero').checked = true; radioFilter();
        t('tanpa 0 detik', [kpi('total'), /11 dari 12/.test($('rtSum').textContent)], ['11', true]);
        const ref = Object.entries(db.ids.ids).find(e => e[1] === '42')[0];
        $('rtTeam').value = ref; radioFilter();
        t('tidak ada yang cocok: pesan', [$('rtNone').hidden, $('rtBody').hidden], [false, true]);
        $('rtZero').checked = false; radioFilter();
        t('tanggal berdata yang tersaring = 0, bukan "tidak ada data"', [kpi('total'), nd(), document.querySelector('#rtDaily [data-day="2026-01-07"]').getAttribute('aria-label').startsWith('0 panggilan')], ['1', ['2026-01-06'], true]);
        radioClearFilter();
        $('rtFrom').value = '2026-01-07'; radioFilter('rtFrom');
        t('rentang tanggal', [kpi('total'), $('rtTo').value], ['5', '2026-01-07']);
        $('rtFrom').value = '2026-01-05'; $('rtTo').value = '2026-01-05'; radioFilter('rtTo');
        $('rtFrom').value = '2026-01-06'; radioFilter('rtFrom');
        t('dari > sampai: sampai ikut', $('rtTo').value, '2026-01-06');
        radioClearFilter();
        $('rtType').value = 'Emergency call'; radioFilter();
        t('jenis panggilan', kpi('total'), '1');
        radioClearFilter();
        t('hapus filter', kpi('total'), '12');

        // ---------- darurat ----------
        t('halaman dibuka di Summary', ['r', 'd', 'e'].filter(k => !$('rtPanel-' + k).hidden), ['r']);
        t('tab Emergency diberi jumlah belum dicek', [$('rtNavBadge').hidden, $('rtNavBadge').textContent], [false, '1']);
        radioView('e');
        t('panggilan biasa ke grup darurat terpisah', [...$('rtEmTabs').children].map(x => x.textContent), ['Emergency call (1)', 'Panggilan biasa ke grup darurat (1)']);
        const sel = document.querySelector('[data-rt-status]');
        sel.value = 'Uji coba'; sel.dispatchEvent(new Event('change', { bubbles: true })); await tick();
        const key = Object.keys(db.follow)[0];
        t('status tersimpan', [db.follow[key].status, /^2026-01-07_120000_c\\d+_c\\d+_8$/.test(key), /0 belum dicek/.test($('rtKpi').textContent)], ['Uji coba', true, true]);
        const note = document.querySelector('[data-rt-note]');
        note.value = 'uji <b>mingguan</b>'; note.dispatchEvent(new Event('change', { bubbles: true })); await tick();
        t('catatan tersimpan, status tetap', [db.follow[key].note, db.follow[key].status], ['uji <b>mingguan</b>', 'Uji coba']);
        const typing = document.querySelector('[data-rt-note]'); typing.focus(); typing.value = 'sedang diketik'; emit.follow();
        t('data masuk saat mengetik: ketikan tidak hilang', document.querySelector('[data-rt-note]').value, 'sedang diketik');
        typing.value = 'uji <b>mingguan</b>'; typing.blur(); await tick();
        fail = Object.assign(new Error('x'), { code: 'permission-denied' });
        const s2 = document.querySelector('[data-rt-status]'); s2.value = 'Kejadian nyata'; s2.dispatchEvent(new Event('change', { bubbles: true })); await tick();
        t('ditolak server: kembali ke semula', [document.querySelector('[data-rt-status]').value, /Ditolak server/.test(toasts.pop())], ['Uji coba', true]);
        openRadioUpload(); await radioPickFiles([file([row(...A, '2026-01-09 08:00:00', '00:00:05')])]); await saveRadioUpload(); await tick();
        t('upload ditolak: pesan, data tetap', [/Ditolak server/.test(up()), kpi('total')], [true, '12']);
        fail = null; closeRadioUpload();
        t('upload ulang tidak menghapus status', [await upload(file(f1)), document.querySelector('[data-rt-status]').value], [0, 'Uji coba']);

        // ---------- dispatcher: nama pengguna + nomor = satu ----------
        openRadioDispatchers();
        const put = (i, v) => [...document.querySelectorAll('#rtDispRows .rt-disp__row')[i].querySelectorAll('input')].forEach((el, k) => { el.value = v[k]; });
        put(0, ['Ruang Kontrol', 'abc1', '65001']); addRadioDispatcher(); put(1, ['', 'abc1', '']);
        await saveRadioDispatchers();
        t('dispatcher ganda ditolak', /dua kali/.test(toasts.pop()), true);
        put(1, ['', 'xyz2', '65002']); await saveRadioDispatchers(); await tick();
        t('daftar tersimpan', radioDispatchers(db.names, db.ids), [{ label: 'Ruang Kontrol', user: 'abc1', number: '65001' }, { label: 'Dispatcher 2', user: 'xyz2', number: '65002' }]);
        t('panggilan yang sama lewat nomor dispatch tidak dobel', await upload(file([row('Ruang(65001)', 'Tim Mawar(41)', '2026-01-07 09:30:00', '00:00:20')])), 0);
        t('dokumen umum tetap tanpa ID dispatcher', ['abc1', '65001', 'xyz2'].filter(x => JSON.stringify([db.days, db.names]).includes(x)), []);
        openRadioDispatchers(); document.querySelectorAll('#rtDispRows .btn-icon')[1].click(); await saveRadioDispatchers(); await tick();
        t('dispatcher dihapus dari daftar', radioDispatchers(db.names, db.ids).map(x => x.user), ['abc1']);

        // ---------- grafik Summary: hitungan ----------
        t('minggu dan bulan: tanggal berdata dari panjang penuh', [radioBuckets('w', '2026-01-05', '2026-01-13', new Set(['2026-01-05', '2026-01-07'])).map(b => [b.k, b.days, b.all]), radioBuckets('m', '2026-01-30', '2026-02-02', new Set(['2026-01-31'])).map(b => [b.k, b.days, b.all])],
            [[['2026-01-05', 2, 7], ['2026-01-12', 0, 7]], [['2026-01', 1, 31], ['2026-02', 0, 28]]]);
        t('Minggu masuk minggu yang dimulai Senin sebelumnya', [radioBucketKey('w', '2026-01-11'), radioBucketKey('w', '2026-01-12'), radioBucketKey('w', '2026-01-01')], ['2026-01-05', '2026-01-12', '2025-12-29']);
        const probe = document.createElementNS('http://www.w3.org/2000/svg', 'path'), pts = [[0, 50], [10, 5], [20, 5], [30, 90], [40, 88], [50, 0]];
        probe.setAttribute('d', radioCurve(pts));
        const ys = Array.from({ length: 400 }, (_, i) => probe.getPointAtLength(probe.getTotalLength() * i / 399).y);
        t('kurva tidak melampaui data', [Math.min(...ys) >= -.01, Math.max(...ys) <= 90.01], [true, true]);
        t('kurva putus di tanggal tanpa data dan tidak digambar di nol', [radioRuns([1, 2, null, 3, 4], (n, i) => [i, n]).split('M').length - 1, radioRuns([0, 0, 0], (n, i) => [i, n]), radioRuns([1, 0, 0, 0, 2], (n, i) => [i, n]).split('M').length - 1], [2, '', 2]);

        // ---------- lama pemakaian: hitungan ----------
        t('panggilan dibagi di batas jam, lewat tengah malam lanjut ke 00', [radioHourParts('075950', 20), radioHourParts('235955', 10), radioHourParts('065900', 3720), radioHourParts('080000', 0)], [[[7, 10], [8, 10]], [[23, 5], [0, 5]], [[6, 60], [7, 3600], [8, 60]], []]);
        const uRow = (day, t, sec, n = 1) => ({ day, t, sec, n }), use = radioUsage([uRow('2026-01-05', '075950', 20), uRow('2026-01-05', '075955', 30), uRow('2026-01-05', '075957', 2), uRow('2026-01-05', '090000', 10, 3), uRow('2026-01-06', '075950', 5)]);
        t('jumlah durasi per jam (7: 10+5+2+5, 8: 10+25, 9: 3 x 10)', [use.sum[7], use.sum[8], use.sum[9], use.calls[7]], [22, 35, 30, 4]);
        t('yang bersamaan dihitung sekali, tanggal lain tidak dianggap bersamaan', [use.one[7], use.one[8], use.one[9]], [15, 25, 10]);
        t('lama dalam kata', [0, 43.4, 59.6, 163, 3600, 54334].map(radioLama), ['0 detik', '43 detik', '1 menit', '2 menit 43 detik', '1 jam', '15 jam 6 menit']);

        // ---------- grafik Summary: halaman ----------
        const shown = () => ['r', 'd', 'e'].filter(k => !$('rtPanel-' + k).hidden).join('');
        radioView('r'); t('tab Summary; tanpa angka bila semua darurat sudah dicek', [shown(), $('rtNav-r').getAttribute('aria-selected'), $('rtNavBadge').hidden], ['r', 'true', true]);
        radioView('e'); t('pindah tab', [shown(), $('rtNav-e').tabIndex, $('rtNav-r').tabIndex], ['e', 0, -1]);
        $('rtNav-e').dispatchEvent(new KeyboardEvent('keydown', { key: 'ArrowRight', bubbles: true })); t('panah kanan dari tab terakhir ke yang pertama', shown(), 'r');
        const list = k => [...$(k).querySelectorAll('.rt-row')].map(b => [b.querySelector('span').textContent, b.querySelector('b').textContent, b.getAttribute('aria-pressed')]);
        const tipAt = (k, i) => $(k).querySelectorAll('.rt-c-hit')[i].dataset.rtTip.split('\\n');
        t('daftar Talk Group: jumlah panggilan', list('rtTgList'), [['Tim Mawar', '7', 'true'], ['EMERGENCY / SOS', '2', 'true'], ['Tim Melati & Co (TM)', '1', 'true']]);
        t('Hourly: rata-rata per hari (7 panggilan dari 2 tanggal)', tipAt('rtTgPlot', 9), ['Pukul 09.00–09.59', 'Total: 3,5 panggilan per hari', 'Tim Mawar: 3,5']);
        t('contoh membaca ikut angkanya', /jam 09 dengan angka 3,5\\. Artinya, pukul 09\\.00–09\\.59 ada rata-rata 3,5 panggilan per hari ke Tim Mawar, dihitung dari 2 tanggal\\./.test($('rtTgExample').textContent), true);
        t('panggilan bukan Talk Group disebut', /2 panggilan ke perorangan/.test($('rtTgHow').textContent), true);
        radioPeriod('d');
        t('Daily: tanggal tanpa data bukan nol', [0, 1, 2].map(i => tipAt('rtTgPlot', i).slice(0, 2)), [['Senin, 5 Jan 2026', 'Total: 7 panggilan'], ['Selasa, 6 Jan 2026', 'Tidak ada data'], ['Rabu, 7 Jan 2026', 'Total: 3 panggilan']]);
        radioPeriod('w');
        t('Weekly: jumlah, minggu belum lengkap ditandai', [tipAt('rtTgPlot', 0).slice(0, 3), $('rtTgPlot').querySelectorAll('.rt-c-bar--part').length, /5 Jan\\*/.test($('rtTgPlot').textContent)], [['5 Jan sampai 11 Jan 2026', '2 dari 7 tanggal punya data', 'Total: 10 panggilan'], 1, true]);
        radioPeriod('m');
        t('Monthly', [tipAt('rtTgPlot', 0).slice(0, 3), /baru berisi satu bulan/.test($('rtTgHow').textContent)], [['Januari 2026', '2 dari 31 tanggal punya data', 'Total: 10 panggilan'], true]);
        radioPeriod('h');
        const mawar = $('rtTgList').firstElementChild.dataset.s, lines = () => $('rtTgPlot').querySelectorAll('.rt-c-line').length, grey = () => $('rtTgPlot').querySelectorAll('.rt-c-rest').length;
        radioPick('tg', mawar); t('lepas warna: garisnya jadi abu-abu, tidak hilang', [lines(), grey(), list('rtTgList')[0][2]], [2, 1, 'false']);
        radioPick('tg', 'all'); t('warnai semua', [lines(), grey(), $('rtTgAll').disabled], [3, 0, true]);
        radioPick('tg'); t('kembali ke 3 teratas', [lines(), $('rtTgTop').disabled], [3, true]);

        // ---------- lama pemakaian: halaman ----------
        const useOut = () => [...document.querySelectorAll('#rtUseOut [data-use]')].map(x => x.querySelector('b').textContent), hourSec = (a, b) => _rt.rows.reduce((n, r) => n + radioHourParts(r.t, r.sec).reduce((m, [h, s]) => m + (h >= a && h < b ? s * r.n : 0), 0), 0), total = _rt.rows.reduce((n, r) => n + r.sec * r.n, 0);
        radioUnit('d');
        const mine = _rt.rows.filter(r => r.b === mawar).reduce((n, r) => n + r.sec * r.n, 0);
        t('Duration: menit di daftar, jumlah panggilan di bawah nama', [$('rtTgUnit').textContent, list('rtTgList')[0].slice(0, 2), $('rtTgList').querySelector('small').textContent, document.querySelector('#rtTgBy [data-by="d"]').getAttribute('aria-pressed')], ['Menit', ['Tim Mawar', _rt1(mine / 60)], '7 panggilan', 'true']);
        t('Duration: tooltip dan contoh membaca memakai menit', [/^Total: [\\d,]+ menit per hari$/.test(tipAt('rtTgPlot', 9)[1]), /Tim Mawar memakai radio rata-rata [\\d,]+ menit per hari/.test($('rtTgExample').textContent)], [true, true]);
        radioPeriod('w'); t('Duration ikut periode', /^Total: [\\d,]+ menit$/.test(tipAt('rtTgPlot', 0)[2]), true); radioPeriod('h');
        radioUnit('c'); t('kembali ke Calls', [$('rtTgUnit').textContent, $('rtTgList').querySelector('small')], ['Total', null]);
        radioView('d');
        t('awal: jam 07 sampai 08', [$('rtUseFrom').value, $('rtUseTo').value, useOut()[1]], ['7', '8', radioLama(hourSec(7, 8))]);
        $('rtUseFrom').value = '9'; $('rtUseFrom').onchange();
        t('jam awal digeser: lebar rentang tetap', [$('rtUseTo').value, useOut().slice(0, 2)], ['10', [radioLama(hourSec(9, 10) / 2), radioLama(hourSec(9, 10))]]);
        $('rtUseFrom').value = '0'; $('rtUseFrom').onchange(); $('rtUseTo').value = '24'; $('rtUseTo').onchange();
        t('00 sampai 24 = kartu Total pemakaian', [useOut()[1], kpi('use')], [radioLama(total), radioLama(total)]);
        $('rtUseFrom').value = '23'; $('rtUseFrom').onchange(); t('jam akhir tidak lewat 24', [$('rtUseTo').value, $('rtUseTo').options.length], ['24', 1]);
        const bar = h => $('rtUsePlot').querySelector('[data-h="' + h + '"]');
        bar(9).click(); t('tekan batang memilih jamnya', [$('rtUseFrom').value, $('rtUseTo').value, bar(9).getAttribute('aria-pressed'), document.activeElement === bar(9)], ['9', '10', 'true', true]);
        bar(10).dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', bubbles: true })); t('Enter juga', $('rtUseFrom').value, '10');
        radioToggleTable('u', document.querySelector('.rt-use .rt-head button')); t('tabel per jam', [$('rtUsePlot').querySelectorAll('tbody tr').length, $('rtUseBy').hidden], [24, true]);
        radioToggleTable('u', document.querySelector('.rt-use .rt-head button')); radioView('r');

        // ---------- repeater per Talk Group ----------
        t('belum diatur: ajakan, filter Repeater disembunyikan', [$('rtRpChart').hidden, /Atur repeater/.test($('rtRpNone').textContent), $('rtRp').closest('label').hidden], [true, true, true]);
        openRadioRepeaters();
        const rpRow = name => [...document.querySelectorAll('#rtRpRows .rt-rp__row')].find(r => r.textContent.includes(name)), setRp = (name, rp, sl) => { rpRow(name).querySelector('[data-k="rp"]').value = rp; rpRow(name).querySelector('[data-k="sl"]').value = sl; };
        t('dialog: satu baris per Talk Group', document.querySelectorAll('#rtRpRows .rt-rp__row').length, 3);
        setRp('Tim Mawar', 0, 1); await saveRadioRepeaters();
        t('slot tanpa repeater ditolak', /tanpa repeater/.test(toasts.pop()), true);
        setRp('Tim Mawar', 5, 2); setRp('EMERGENCY', 4, 1); await saveRadioRepeaters(); await tick();
        t('tersimpan di dokumen nama, tanpa ID dan tanpa kolom baru', [Object.keys(db.names).filter(k => !['next', 'unnamed', 'list', 'lastUpload'].includes(k)), db.names.list[mawar].rp, db.names.list[mawar].sl, $('radioRpModal').classList.contains('open')], [[], 5, 2, false]);
        // Mawar: 6 + 7 + 4 x 10 + 20 = 73 detik; darurat: 8 + 2 = 10 detik.
        t('menit bicara per repeater, slot terpisah', [list('rtRpList').map(x => x.slice(0, 2)), $('rtRpList').querySelector('small').textContent], [[['Repeater 5', '1,2'], ['Repeater 4', '0,2']], 'Slot 1: 0 · Slot 2: 1,2']);
        t('Talk Group tanpa repeater disebut', /3 panggilan ke Talk Group atau nomor yang belum punya repeater/.test($('rtRpHow').textContent), true);
        $('rtRp').value = '4'; radioFilter();
        t('filter Repeater', [kpi('total'), list('rtRpList').map(x => x[0])], ['2', ['Repeater 4']]);
        radioClearFilter();
        t('hapus filter juga mengosongkan Repeater', [$('rtRp').value, kpi('total')], ['', '12']);
        await upload(file([row('Budi Baru(7001)', 'Tim Mawar(41)', '2026-01-05 09:15:20', '00:00:06')]));
        openRadioDispatchers(); await saveRadioDispatchers(); await tick();
        t('upload dan simpan dispatcher tidak menghapus repeater', radioRepeater(mawar), { rp: 5, sl: 2 });

        // ---------- ekspor ----------
        const out = []; window.exportXlsx = (name, head, rows) => { out.push({ name, head, rows }); return Promise.resolve(true); };
        await exportRadio();
        t('ekspor owner: satu baris per panggilan, ada ID', [out[0].rows.length, out[0].head.includes('ID pemanggil'), out[0].rows.filter(r => r.includes('Ya')).length, /^OT_Radio-Traffic_.*xlsx$/.test(out[0].name)], [12, true, 4, true]);

        // ---------- akun lain ----------
        idsAsked = 0; login(staff); navigateTo('radio'); await tick();
        const text = () => $('viewRadio').innerHTML;
        t('staff: halaman terbuka dengan angka yang sama', [currentView, kpi('total')], ['radio', '12']);
        t('staff: tidak meminta dokumen ID', idsAsked, 0);
        t('staff: tidak ada ID di halaman', ['7001', '7002', '7003', '8001', 'abc1', '65001', '(41)'].filter(x => text().includes(x)), []);
        t('staff: melihat grafik repeater, tidak bisa mengaturnya', [$('rtRpBtn').hidden, list('rtRpList').length, (openRadioRepeaters(), $('radioRpModal').classList.contains('open'))], [true, 2, false]);
        t('staff: tanpa upload, dispatcher, dan ubah status', [$('rtUpBtn').hidden, $('rtDispBtn').hidden, document.querySelectorAll('[data-rt-status], [data-rt-note]').length], [true, true, 0]);
        t('staff: melihat status dan catatan sebagai teks', [/Uji coba/.test($('rtEmBody').textContent), $('rtEmBody').querySelector('b')], [true, null]);
        await exportRadio();
        t('ekspor staff tanpa ID', [out[1].head.some(h => /ID/.test(h)), ['7001', 'abc1', '65001'].filter(x => JSON.stringify(out[1]).includes(x))], [false, []]);
        const names = new Set(out[1].rows.map(r => r[2]));
        t('nama yang sama dengan ID jadi "Tanpa nama"', [names.has('Budi'), names.has('Ruang Kontrol'), [...names].some(n => /^Tanpa nama \\d+$/.test(n))], [true, true, true]);

        // ---------- gagal memuat ----------
        stopRadio(); fail = Object.assign(new Error('x'), { code: 'unavailable' }); renderRadioView(); await tick();
        t('gagal: pesan dan tombol coba lagi', [/gagal dimuat/.test($('rtState').textContent), !!$('rtState').querySelector('button')], [true, true]);
        fail = null; radioRetry(); await tick();
        t('coba lagi berhasil', [$('rtPage').hidden, kpi('total')], [false, '12']);
        stopRadio();
        t('keluar: data dilepas', [_rt.rows.length, _rt.ids, Object.keys(sub).length], [0, null, 0]);
        window.__T = T;
    } catch (e) { window.__T = [{ n: 'ERROR ' + e.message + ' ' + e.stack, pass: false }]; } })();` });
    await page.waitForFunction(() => window.__T, null, { timeout: 30000 });
    const T = await page.evaluate(() => window.__T);
    let pass = 0;
    for (const x of T) {
        if (x.pass) pass++;
        console.log(`${x.pass ? 'PASS' : 'FAIL'}  ${x.n}`);
        if (!x.pass && 'g' in x) console.log(`        dapat=${JSON.stringify(x.g)} harap=${JSON.stringify(x.w)}`);
    }
    console.log(`\n${pass}/${T.length} lulus`);
    console.log('PAGE ERRORS:', errors.length ? errors : 'none');
    await b.close();
    process.exit(pass === T.length && !errors.length ? 0 : 1);
})();
