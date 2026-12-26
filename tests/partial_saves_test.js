// 2.55.3 — Team Members, Master Lists dan approval Daily Report: perangkat
// dengan data lama tidak mengembalikan apa yang sudah diubah orang lain.
const { launch, BASE_URL } = require('./_env');
(async () => {
    const b = await launch();
    const page = await b.newPage({ viewport: { width: 1366, height: 900 } });
    const errors = [];
    page.on('pageerror', e => { if (!/Chart is not defined/.test(e.message)) errors.push(e.message); });
    await page.goto(BASE_URL + '/index.html', { waitUntil: 'load' });
    await page.waitForTimeout(1000);
    const T = await page.evaluate(async () => {
        const T = []; const t = (n, g, w) => T.push({ n, g, w, pass: JSON.stringify(g) === JSON.stringify(w) });
        const tick = ms => new Promise(r => setTimeout(r, ms || 40));
        const copy = x => JSON.parse(JSON.stringify(x));
        const toasts = []; window.showToast = m => toasts.push(String(m));
        window.confirm = () => true; let answer = 'x'; window.prompt = () => answer;
        const ok = () => Promise.resolve();
        const srv = { workLogs: {} }, sent = { member: [], list: [], whole: [] }; let down = false, refuse = '';
        const reply = () => refuse ? Promise.reject(Object.assign(new Error('no'), { code: refuse })) : ok();
        window.cloud = { isReady: true, addHistoryEvents: ok, hasPendingWrites: async () => false,
            updateTeamMembersFields: l => { sent.member.push(copy(l)); return reply(); },
            saveTeamMember: r => { sent.whole.push(['member', copy(r)]); return ok(); },
            changeMasterList: (k, c) => { sent.list.push([k, copy(c)]); return reply(); },
            saveMasterList: (k, v) => { sent.whole.push(['list', k, copy(v)]); return ok(); },
            saveWorkLog: r => { sent.whole.push(['log', copy(r)]); return ok(); },
            mergeRecord: async (kind, id, merge) => {
                if (down) throw Object.assign(new Error('offline'), { code: 'unavailable' });
                if (!srv[kind][id]) throw Object.assign(new Error('none'), { code: 'record-missing' });
                return copy(srv[kind][id] = copy(merge(copy(srv[kind][id]))));
            } };
        currentUser = { uid: 'a', email: 'a@x.id' }; currentUserDoc = { uid: 'a', role: 'owner', status: 'active', displayName: 'A' };
        hideAuthGates(); applyRoleGating(); globalData = []; localStorage.removeItem('ot.pendingEdits');
        const keys = o => Object.keys(o).filter(k => k !== 'updatedAt').sort();

        // ---- Team Members ----
        const seedM = () => applyCloudTeamMembersSnapshot([{ id: 'm1', name: 'Budi', jobTitle: 'Teknisi', company: 'PT A', active: true }, { id: 'm2', name: 'Ani', company: 'PT A', active: true, accountUid: 'u1', accountEmail: 'ani@x.id' }]);
        masterLists = { ...masterLists, company: [] };
        seedM(); toggleTeamMember('m1'); await tick();
        t('Deactivate hanya mengirim status', [keys(sent.member[0][0]), sent.member[0][0].active, memberById('m1').active], [['active', 'id'], false, false]);
        setMemberCompany('m1', 'PT B'); await tick();
        t('ganti company hanya mengirim company', [keys(sent.member[1][0]), sent.member[1][0].company], [['company', 'id'], 'PT B']);
        allUsers = [{ uid: 'u1', email: 'ani@x.id', status: 'active' }]; sent.member = [];
        setMemberAccount('m1', 'u1'); await tick();
        t('pindah akun: dua anggota, hanya kolom akun', sent.member.map(l => [l[0].id, keys(l[0]), l[0].accountUid]),
          [['m1', ['accountEmail', 'accountUid', 'id'], 'u1'], ['m2', ['accountEmail', 'accountUid', 'id'], '']]);
        // ditolak server, sementara perubahan orang lain sudah masuk
        seedM(); refuse = 'permission-denied'; toggleTeamMember('m1');
        teamMembers = teamMembers.map(m => m.id === 'm1' ? { ...m, jobTitle: 'Supervisor' } : m); await tick();
        t('ditolak: hanya perubahan ini yang dibatalkan', [memberById('m1').active, memberById('m1').jobTitle, toasts.pop()], [true, 'Supervisor', 'Failed to change member status']);
        refuse = 'not-found'; toggleTeamMember('m1'); await tick(); refuse = '';
        t('anggota yang sudah dihapus orang lain: pesannya jelas', toasts.pop(), 'Not saved — Budi was deleted meanwhile');
        t('tidak ada anggota yang dikirim utuh', sent.whole.length, 0);

        // ---- Master Lists ----
        const seedL = v => applyMasterListsSnapshot([{ id: 'site', values: v }]);
        _mlKind = 'site'; seedL(['B', 'A']);
        t('daftar dari server diurutkan', masterLists.site, ['A', 'B']);
        addMasterValue('C'); await tick();
        t('tambah: hanya entri baru yang dikirim', [sent.list.pop(), masterLists.site], [['site', { add: ['C'], remove: [] }], ['A', 'B', 'C']]);
        removeMasterValue('A'); await tick();
        t('hapus: hanya entri itu', sent.list.pop(), ['site', { add: [], remove: ['A'] }]);
        answer = 'B1'; renameMasterValue('B'); await tick();
        t('ganti nama: satu keluar, satu masuk', [sent.list.pop(), masterLists.site], [['site', { add: ['B1'], remove: ['B'] }], ['B1', 'C']]);
        seedL(['A']); refuse = 'permission-denied'; addMasterValue('X'); masterLists.site = ['A', 'X', 'Z']; await tick(); refuse = '';
        t('ditolak: entri orang lain yang baru masuk tetap ada', masterLists.site, ['A', 'Z']);
        sent.list = []; window.cloud.subscribeMasterLists = () => () => {}; _loadedParts.delete('masterLists'); addMasterValue('Y'); await tick();
        t('sebelum daftar termuat belum bisa menambah', [sent.list.length, /still loading/.test(toasts.pop())], [0, true]);
        seedL(['A']); await _restoreMasterLists([{ id: 'site', values: ['Q'] }], true); await tick();
        t('restore "tambah yang kurang" hanya mengirim tambahannya', [sent.list.pop(), sent.whole.length], [['site', { add: ['Q'], remove: [] }], 0]);
        await _restoreMasterLists([{ id: 'site', values: ['Q'] }], false); await tick();
        t('restore "ganti" tetap mengganti seluruh daftar', sent.whole.pop(), ['list', 'site', ['Q']]);

        // ---- Approval Daily Report ----
        const LOG = o => ({ id: 'wl_1', date: '2026-12-20', memberId: 'm1', memberName: 'Budi', start: '07:00', end: '15:00', task: 'Ganti antena', jobs: [], units: [], approval: 'pending',
            submittedAt: 1000, createdAt: 1, updatedAt: 1000, createdByUid: 'z', submittedByUid: 'z', ...o });
        const seedW = o => { localStorage.removeItem('ot.pendingEdits'); srv.workLogs = { wl_1: LOG(o) }; applyCloudWorkLogsSnapshot([copy(srv.workLogs.wl_1)]); };
        const S = () => srv.workLogs.wl_1, online = async () => { down = false; await flushPendingEdits(); await tick(); };
        seedW(); approveWorkLog('wl_1'); await tick();
        t('approve biasa', [S().approval, S().approvedByEmail, workLogs[0].approval], ['approved', 'a@x.id', 'approved']);
        const at = S().approvedAt; const rec = copy(S());
        t('dikirim dua kali: tidak berubah', applyPendingEdit('workLogs', { base: LOG(), next: rec }, rec) === rec && S().approvedAt === at, true);
        answer = 'Jam salah'; reviseWorkLog('wl_1'); await tick();
        t('laporan yang sudah disetujui bisa dikembalikan', [S().approval, S().revisionNote, S().approvedByEmail], ['revision', 'Jam salah', '']);
        seedW(); down = true; approveWorkLog('wl_1'); await tick();
        t('offline: tampil Approved dan dihitung menunggu', [workLogs[0].approval, S().approval, [..._queued.workLogs]], ['approved', 'pending', ['wl_1']]);
        await online(); t('terkirim saat ada sinyal', [S().approval, [..._queued.workLogs]], ['approved', []]);
        seedW(); down = true; approveWorkLog('wl_1'); await tick();
        Object.assign(S(), { task: 'Isi baru', submittedAt: 2000, updatedAt: 2000 }); await online();
        t('isi berubah sejak dibaca: tidak disetujui, isi baru utuh', [S().approval, S().task, workLogs[0].approval], ['pending', 'Isi baru', 'pending']);
        t('… dan pesannya jelas', toasts.pop(), 'Not saved — it was changed or checked meanwhile — open it again');
        seedW(); down = true; approveWorkLog('wl_1'); await tick(); Object.assign(S(), { approval: 'revision', revisionNote: 'dari B', reviewedAt: 7 }); await online();
        t('sudah dikembalikan orang lain: catatannya tidak hilang', [S().approval, S().revisionNote], ['revision', 'dari B']);
        seedW(); down = true; approveWorkLog('wl_1'); await tick(); resetPendingEdits(); workLogs = [];
        Object.assign(S(), { task: 'Isi baru' }); applyCloudWorkLogsSnapshot([copy(S())]);
        t('dibuka ulang: laporan yang berubah tampil apa adanya', [workLogs[0].approval, workLogs[0].task], ['pending', 'Isi baru']);
        await online(); t('… ditolak dengan nama laporannya', toasts.pop(), 'Your check of the Daily Report of Budi (2026-12-20) could not be saved — it was changed or checked meanwhile — open it again');
        t('approval tidak pernah menulis laporan utuh', sent.whole.length, 0);
        seedW({ createdByUid: 'a', submittedByUid: 'a' }); withdrawWorkLog('wl_1'); await tick();
        t('Withdraw hanya mengirim statusnya', [sent.whole[0][0], keys(sent.whole[0][1])], ['log', ['approval', 'id']]);
        return T;
    });
    T.push({ n: 'tidak ada error halaman', pass: !errors.length, g: errors, w: [] });
    let bad = 0;
    T.forEach(r => { console.log((r.pass ? 'PASS  ' : 'FAIL  ') + r.n); if (!r.pass) { bad++; console.log('        dapat=' + JSON.stringify(r.g) + ' harap=' + JSON.stringify(r.w)); } });
    console.log(`\n${T.length - bad}/${T.length} lulus`);
    await b.close();
    process.exit(bad ? 1 : 0);
})().catch(e => { console.error(e); process.exit(1); });
