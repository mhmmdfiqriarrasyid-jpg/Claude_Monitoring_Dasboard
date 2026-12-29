// 2.29.0 — Projects & Jobs: project (unit / angka / milestone), progres dan
// kesehatan otomatis, update, job di luar Daily Report (kalibrasi, pasang
// implement → implement unit ikut berubah), job menambah progres project,
// akses own / view, minggu Sabtu–Jumat, dan riwayat di profil unit.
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
        const tick = ms => new Promise(r => setTimeout(r, ms || 20));
        const toasts = []; window.showToast = m => toasts.push(String(m));
        window.confirm = () => true;
        const savedP = [], savedJ = [];
        const ok = () => Promise.resolve();
        window.cloud = { isReady: true, addHistoryEvents: ok, saveProjectPhoto: ok, deleteProjectPhoto: ok, saveUnit: ok, saveUnits: ok, updateUnit: ok, updateUnitsBatch: ok,
            saveProject: r => { savedP.push(JSON.parse(JSON.stringify(r))); return ok(); }, deleteProject: ok,
            saveOtJob: r => { savedJ.push(JSON.parse(JSON.stringify(r))); return ok(); }, deleteOtJob: ok };
        const asOwner = () => { currentUser = { uid: 'o', email: 'o@x.id' }; currentUserDoc = { uid: 'o', role: 'owner', status: 'active', displayName: 'Rasyid' }; applyRoleGating(); };
        asOwner(); hideAuthGates();
        navigateTo('projects');
        globalData = [
            { id: 'h1', name: 'EXC-07', sn: 'S1', site: 'PT. Murni Nusantara Mandiri', status: 'Good', unitGroup: 'heavy' },
            { id: 'h2', name: 'EXC-09', sn: 'S2', site: 'PT. Murni Nusantara Mandiri', status: 'Good', unitGroup: 'heavy' },
            { id: 't1', name: 'GGTR136G', sn: 'S3', site: 'PT. Global Papua Abadi', status: 'Good', implement: 'Offset Harrow — Baldan' }];
        projects = []; otJobs = [];

        t('menu Projects & Jobs tampil untuk owner', document.querySelector('.nav__link[data-view="projects"]').style.display !== 'none', true);
        t('area akses baru dengan level own', ACCESS_AREAS.find(a => a.key === 'projects').levels, ['none', 'own', 'view', 'edit']);

        // ---- kesehatan otomatis ----
        const P = (o) => Object.assign({ status: 'active', start: '2026-10-01', end: '2026-11-30', target: { mode: 'count', count: 10, done: 5 } }, o);
        t('progres angka', projectProgress(P({})).pct, 50);
        t('tepat waktu: 50% di tengah periode', projectRag(P({}), '2026-10-31'), 'green');
        t('tertinggal >15 poin: Watch', projectRag(P({ target: { mode: 'count', count: 10, done: 2 } }), '2026-11-10'), 'amber');
        t('lewat tenggat belum selesai: Action', projectRag(P({}), '2026-12-02'), 'red');
        t('on hold: Watch', projectRag(P({ status: 'hold' }), '2026-10-05'), 'amber');
        t('diatur manual', projectRag(P({ ragOverride: 'red' }), '2026-10-05'), 'red');
        t('done', projectRag(P({ status: 'done' }), '2026-12-30'), 'done');
        t('milestone berbobot', projectProgress({ target: { mode: 'milestones', milestones: [{ label: 'a', weight: 30, done: true }, { label: 'b', weight: 70, done: false }] } }).pct, 30);
        t('minggu Sabtu–Jumat', [jobPeriodRange('week', '2026-11-04'), jobPeriodRange('lastweek', '2026-11-07')], [['2026-10-31', '2026-11-06'], ['2026-10-31', '2026-11-06']]);

        // ---- project per unit ----
        showAddProjectForm();
        t('form: PIC = yang login, mulai hari ini', [document.getElementById('pjPic').value, document.getElementById('pjStart').value], ['Rasyid', toISODate()]);
        saveProject();
        t('nama wajib', toasts.pop(), 'Fill in the project name');
        document.getElementById('pjName').value = 'Camera AI — HE MNM';
        document.getElementById('pjType').value = 'heavy';
        document.getElementById('pjEnd').value = addDaysISO(toISODate(), 30);   // after today's start, whatever the day
        saveProject();
        t('unit wajib untuk target unit', /Add at least one unit/.test(toasts.pop()), true);
        _pjDepts = [{ name: 'Workshop', pic: 'Budi' }, { name: '', pic: '' }];
        document.getElementById('pjUnitAdd').value = 'EXC-07'; addProjectUnit();
        document.getElementById('pjUnitAdd').value = 'S2'; addProjectUnit();
        document.getElementById('pjUnitAdd').value = 'EXC-07'; addProjectUnit();
        t('unit tidak dobel', _pjUnits.map(u => u.id), ['h1', 'h2']);
        document.getElementById('pjUnitWhat').value = 'Camera AI installed';
        saveProject(); await tick();
        const p0 = savedP[savedP.length - 1];
        t('tersimpan: unit, departemen, PT dari unit, pembuat', [p0.target.mode, p0.target.units.length, p0.departments, p0.company, p0.createdByUid], ['units', 2, [{ name: 'Workshop', pic: 'Budi' }], 'PT. Murni Nusantara Mandiri', 'o']);
        t('detail terbuka setelah simpan', document.getElementById('pjDetailModal').classList.contains('open'), true);
        // update dengan satu unit selesai
        document.getElementById('pjUpdText').value = 'Pasang di EXC-07 bersama workshop';
        document.getElementById('pjUpdBlocker').value = 'Bracket kurang 1';
        document.querySelector('#pjDetailBody input[data-pj-done="0"]').checked = true;
        saveProjectUpdate(p0.id); await tick();
        const p1 = projects.find(p => p.id === p0.id);
        t('update: unit selesai, progres 50%, kendala tercatat', [p1.target.units[0].done, projectProgress(p1).pct, p1.updates.length, p1.updates[0].blocker, /0% → 50%/.test(p1.updates[0].progress)], [true, 50, 1, 'Bracket kurang 1', true]);
        t('kartu project tampil dengan progres', /50%/.test(document.querySelector('#pjList .pj-card').textContent), true);
        closeProjectDetail();

        // ---- job: kalibrasi bagian dari project → progres ----
        showAddJobForm(p0.id);
        t('form job: proyek terisi, deskripsi dari target', [document.getElementById('otJobProject').value, document.getElementById('otJobDesc').value], [p0.id, 'Camera AI installed']);
        document.getElementById('otJobCategory').value = 'Calibration'; syncJobCategory();
        t('kolom implement hanya untuk pasang implement', document.getElementById('otJobImplGroup').style.display, 'none');
        document.getElementById('otJobUnitAdd').value = 'EXC-09';
        document.getElementById('otJobRequestedBy').value = 'Workshop';
        document.getElementById('otJobHours').value = '1.5';
        saveJob(); await tick();
        const j0 = savedJ[savedJ.length - 1];
        t('job tersimpan (unit yang diketik ikut)', [j0.category, j0.units.map(u => u.id), j0.hours, j0.requestedBy, j0.company], ['Calibration', ['h2'], 1.5, 'Workshop', 'PT. Murni Nusantara Mandiri']);
        const p2 = projects.find(p => p.id === p0.id);
        t('job selesai menambah progres project (auto update)', [projectProgress(p2).pct, p2.updates.length, p2.updates[1].auto], [100, 2, true]);

        // ---- job: pasang implement → unit ikut berubah ----
        showAddJobForm();
        document.getElementById('otJobCategory').value = 'Implement install'; syncJobCategory();
        t('kolom implement tampil', document.getElementById('otJobImplGroup').style.display, '');
        document.getElementById('otJobDesc').value = 'Pasang lime spreader';
        saveJob();
        t('implement wajib saat selesai', toasts.pop(), 'Fill in the implement that was installed');
        document.getElementById('otJobImpl').value = 'Lime or Dolomite Spreader — Bonel';
        saveJob();
        t('unit wajib untuk pasang implement', toasts.pop(), 'Add the unit the implement was fitted to');
        document.getElementById('otJobUnitAdd').value = 'GGTR136G'; addJobUnit();
        saveJob(); await tick();
        const j1 = savedJ[savedJ.length - 1];
        t('implement unit diganti + dicatat sebelumnya', [globalData.find(u => u.id === 't1').implement, j1.appliedImplement.units[0].before], ['Lime or Dolomite Spreader — Bonel', 'Offset Harrow — Baldan']);
        // diedit lagi: tidak diterapkan dua kali
        const before = globalData.find(u => u.id === 't1');
        globalData.find(u => u.id === 't1').implement = 'Manual change';
        editJob(j1.id); saveJob(); await tick();
        t('simpan ulang tidak menimpa lagi', globalData.find(u => u.id === 't1').implement, 'Manual change');
        void before;

        // ---- 2.29.6: kendala / backlog lapangan ----
        editJob(j0.id);
        document.getElementById('otJobIssue').value = 'Selang hidrolik bocor, tunggu sparepart';
        saveJob(); await tick();
        t('job menyimpan kendala lapangan', savedJ[savedJ.length - 1].issue, 'Selang hidrolik bocor, tunggu sparepart');
        switchProjectsTab('jobs');
        document.getElementById('jobStatusFilter').value = 'issue'; renderJobsList();
        t('filter "With field issues"', [document.querySelectorAll('#jobBody tr').length, /Selang hidrolik/.test(document.getElementById('jobBody').textContent)], [1, true]);
        document.getElementById('jobStatusFilter').value = '';

        // ---- 2.29.8: lampiran PDF ----
        const up = [], del = [];
        window.cloud.uploadProjectFile = (path, file, prog) => { up.push(path); prog(0.5); return Promise.resolve(); };
        window.cloud.deleteProjectFile = path => { del.push(path); return Promise.resolve(); };
        window.cloud.projectFileUrl = () => Promise.resolve('https://example.org/x.pdf');
        const pdf = n => new File(['%PDF-1.4'], n, { type: 'application/pdf' });
        editJob(j0.id);
        await addJobFiles({ target: { files: [pdf('Berita Acara.pdf'), new File(['x'], 'foto.png', { type: 'image/png' })], value: '' } }); await tick();
        t('PDF diunggah ke projectFiles/<job>/, PNG ditolak', [up.length, up[0].startsWith('projectFiles/' + j0.id + '/'), toasts.some(x => /not a PDF/.test(x))], [1, true, true]);
        await addJobFiles({ target: { files: [new File(['v'], 'kalibrasi.MOV', { type: '' })], value: '' } }); await tick();
        t('video MOV diterima (tipe dari nama file)', [up.length, _jobFiles[1].type, /fa-file-video/.test(document.getElementById('otJobFiles').innerHTML)], [2, 'video/quicktime', true]);
        removeJobFile(1);
        t('daftar lampiran tampil dengan nama', /Berita Acara\.pdf/.test(document.getElementById('otJobFiles').textContent), true);
        saveJob(); await tick();
        t('job menyimpan lampiran', savedJ[savedJ.length - 1].files.map(f => f.name), ['Berita Acara.pdf']);
        // dibuka lagi, hapus lampiran, simpan → file dihapus dari Storage
        editJob(j0.id);
        removeJobFile(0);
        t('hapus lampiran lama belum dihapus sebelum simpan', del.length, 1);
        saveJob(); await tick();
        t('setelah simpan: file dihapus dari Storage', [del.length, savedJ[savedJ.length - 1].files.length], [2, 0]);
        // unggah lalu batal: file baru dihapus lagi
        editJob(j0.id);
        await addJobFiles({ target: { files: [pdf('draft.pdf')], value: '' } }); await tick();
        closeJobModal();
        t('batal: PDF yang baru diunggah dihapus lagi', del.length, 3);

        // ---- tabel job & filter periode ----
        switchProjectsTab('jobs');
        t('tabel job: 2 job minggu ini', document.querySelectorAll('#jobBody tr').length, 2);
        otJobs.push({ id: 'old', date: '2026-01-05', category: 'Meeting', description: 'Lama', status: 'done', units: [], createdByUid: 'o' });
        renderJobsList();
        t('job lama tidak di minggu ini', document.querySelectorAll('#jobBody tr').length, 2);
        document.getElementById('jobPeriod').value = ''; renderJobsList();
        t('periode All menampilkan semua', document.querySelectorAll('#jobBody tr').length, 3);
        document.getElementById('jobPeriod').value = 'week';

        // ---- profil unit ----
        const html = unitJobsProfileHtml(globalData.find(u => u.id === 'h2'));
        t('profil unit: job & project', [/Calibration/.test(html), /Camera AI — HE MNM/.test(html), /done/.test(html)], [true, true, true]);

        // ---- 2.60.0: Type tambahan ----
        const keepProjects = projects, keepUser = [currentUser, currentUserDoc];
        const lists = [];
        window.cloud.changeMasterList = (kind, change) => { lists.push([kind, change]); return ok(); };
        projects = [{ id: 'pj_ty', name: 'Tower', type: 'heavy', status: 'active', start: '2026-10-01', end: '2027-01-30', createdByUid: 'o', target: { mode: 'count', count: 2, done: 0 }, updates: [] }];
        const opts = id => [...document.querySelectorAll('#' + id + ' option')].map(o => o.value);
        showAddProjectForm();
        t('Type: tiga bawaan, tombol Add type tampil', [opts('pjType'), document.getElementById('pjTypeAddLink').style.display], [['agri', 'heavy', 'other'], '']);
        toggleProjectTypeAdd(true);
        document.getElementById('pjName').value = 'Repeater GPA'; document.getElementById('pjTypeNew').value = 'Radio & <b>Network</b>';
        let nP = savedP.length; saveProject();
        t('Type belum di-Add: project tidak tersimpan diam-diam', [savedP.length === nP, toasts.pop()], [true, 'Add the new type first, or cancel it']);
        addProjectType(); await tick();
        t('Type baru masuk master list dan langsung terpilih', [lists.pop(), document.getElementById('pjType').value, document.getElementById('pjTypeNewRow').style.display],
            [['projectType', { add: ['Radio & <b>Network</b>'], remove: [] }], 'Radio & <b>Network</b>', 'none']);
        toggleProjectTypeAdd(true); document.getElementById('pjTypeNew').value = 'precision - agriculture'; addProjectType();
        t('nama bawaan tidak ditambah dobel, yang bawaan dipilih', [lists.length, document.getElementById('pjType').value], [0, 'agri']);
        toggleProjectTypeAdd(true); document.getElementById('pjTypeNew').value = 'RADIO & <B>NETWORK</B>'; addProjectType();
        t('sudah ada di daftar: dipilih, tidak dobel', [lists.length, document.getElementById('pjType').value], [0, 'Radio & <b>Network</b>']);
        applyMasterListsSnapshot([{ id: 'projectType', values: ['Radio & <b>Network</b>', 'Drone'] }]);
        t('daftar berubah saat form terbuka: pilihan tetap', [opts('pjType'), document.getElementById('pjType').value], [['agri', 'heavy', 'other', 'Drone', 'Radio & <b>Network</b>'], 'Radio & <b>Network</b>']);
        document.getElementById('pjEnd').value = addDaysISO(toISODate(), 30);
        _setPjMode('count'); document.getElementById('pjCountTarget').value = '3';
        saveProject(); await tick(); closeProjectDetail();
        const pt = projects.find(p => p.name === 'Repeater GPA');
        t('project tersimpan dengan Type baru', [savedP[savedP.length - 1].type, pjTypeLabel(pt.type)], ['Radio & <b>Network</b>', 'Radio & <b>Network</b>']);
        renderProjectsList();
        t('kartu: Type tampil sebagai teks, bukan markup', [document.querySelectorAll('#pjList .pj-type b').length, [...document.querySelectorAll('#pjList .pj-type')].map(e => e.textContent).sort()], [0, ['Precision – Heavy Equipment', 'Radio & <b>Network</b>']]);
        document.getElementById('pjTypeFilter').value = 'Radio & <b>Network</b>'; renderProjectsList();
        t('filter Type tambahan', [document.getElementById('pjTypeFilter').value, [...document.querySelectorAll('#pjList .pj-card__name')].map(e => e.textContent)], ['Radio & <b>Network</b>', ['Repeater GPA']]);
        document.getElementById('pjTypeFilter').value = ''; renderProjectsList();
        // Master Lists: rename ikut ke project, hapus tidak mengubah project
        openMasterLists('projectType');
        t('Master Lists: jumlah pemakaian', /1 project/.test(document.getElementById('mlList').textContent), true);
        const realPrompt = window.prompt;
        window.prompt = () => 'Other'; renameMasterValue('Drone');
        t('rename ke nama bawaan ditolak', masterLists.projectType.includes('Drone'), true);
        window.prompt = () => 'Radio'; renameMasterValue('Radio & <b>Network</b>'); await tick();
        window.prompt = realPrompt;
        t('rename ikut ke project, yang lain tidak berubah', [masterLists.projectType, projects.map(p => p.type).sort()], [['Drone', 'Radio'], ['Radio', 'heavy']]);
        removeMasterValue('Radio'); closeMasterLists();
        editProject(projects.find(p => p.type === 'Radio').id);
        t('Type yang dihapus dari daftar tetap dipegang project lama', [document.getElementById('pjType').value, masterLists.projectType], ['Radio', ['Drone']]);
        closeProjectModal();
        currentUser = { uid: 'k', email: 'k@x.id' };
        currentUserDoc = { uid: 'k', role: 'staff', status: 'active', displayName: 'Kiki', access: { projects: 'own' } };
        applyRoleGating(); showAddProjectForm();
        t('own: memakai Type yang ada, tanpa Add type', [opts('pjType').includes('Drone'), document.getElementById('pjTypeAddLink').style.display], [true, 'none']);
        closeProjectModal();
        [currentUser, currentUserDoc] = keepUser; applyRoleGating();
        projects = keepProjects; masterLists = { ...masterLists, projectType: [] }; toasts.length = 0; renderProjectsView();

        // ---- akses own / view ----
        currentUser = { uid: 'k', email: 'k@x.id' };
        currentUserDoc = { uid: 'k', role: 'staff', status: 'active', displayName: 'Kiki', access: { projects: 'own' } };
        applyRoleGating(); renderProjectsView();
        t('own: boleh menambah', [canAddProjects(), document.getElementById('btnNewProject').style.display], [true, '']);
        t('own: tidak bisa ubah project orang lain', canEditProjectRecord(projects[0]), false);
        editProject(projects[0].id);
        t('own: edit ditolak dengan pesan', /Only the person who added/.test(toasts.pop()), true);
        showProjectDetail(projects[0].id);
        t('own: detail tanpa tombol Edit/Delete', [...document.querySelectorAll('#pjDetailActions button')].map(b => b.textContent.trim()), ['Close']);
        closeProjectDetail();
        currentUserDoc = { uid: 'k', role: 'staff', status: 'active', access: { projects: 'view' } };
        applyRoleGating(); renderProjectsView();
        t('view: tombol tambah disembunyikan', [canAddProjects(), document.getElementById('btnNewProject').style.display], [false, 'none']);
        currentUserDoc = { uid: 'k', role: 'staff', status: 'active', access: {} };
        applyRoleGating();
        t('tanpa akses: menu tersembunyi', document.querySelector('.nav__link[data-view="projects"]').style.display, 'none');
        asOwner();

        // ---- 2.29.1: target angka + unit opsional (lebih dari 1) ----
        showAddProjectForm();
        document.getElementById('pjName').value = 'Depth Sensor - Cartrack (Phase 1)';
        document.getElementById('pjEnd').value = addDaysISO(toISODate(), 60);
        document.querySelector('input[name="pjMode"][value="count"]').checked = true; syncProjectMode();
        t('mode angka: kolom unit tetap ada, opsional', [document.getElementById('pjUnitsHint').style.display, /optional/.test(document.getElementById('pjUnitsLabel').textContent)], ['', true]);
        document.getElementById('pjCountTarget').value = '54';
        document.getElementById('pjCountWhat').value = 'Installed Complete Depth Sensor';
        saveProject(); await tick();
        const c0 = savedP[savedP.length - 1];
        t('angka tanpa unit boleh', [c0.target.mode, c0.target.count, c0.target.units], ['count', 54, []]);
        editProject(c0.id);
        document.getElementById('pjUnitAdd').value = 'EXC-07'; addProjectUnit();
        document.getElementById('pjUnitAdd').value = 'GGTR136G'; addProjectUnit();
        saveProject(); await tick();
        const c1 = projects.find(x => x.id === c0.id);
        t('unit alat berat + traktor ditambahkan', c1.target.units.map(u => u.id), ['h1', 't1']);
        t('detail: daftar unit terkait', /Units involved — 0 of 2 done/.test(document.getElementById('pjDetailBody').textContent), true);
        const box = document.querySelector('#pjDetailBody input[data-pj-unit="0"]');
        box.checked = true; _pjCountFromUnits(box);
        t('centang unit menambah Done so far', document.getElementById('pjUpdCount').value, '1');
        document.getElementById('pjUpdText').value = 'Depth sensor terpasang di EXC-07';
        saveProjectUpdate(c0.id); await tick();
        const c2 = projects.find(x => x.id === c0.id);
        t('update: unit selesai + angka 1/54', [c2.target.units[0].done, c2.target.done, projectProgress(c2).pct], [true, 1, 2]);
        closeProjectDetail();
        showAddJobForm(c0.id);
        t('form job: deskripsi dari target', document.getElementById('otJobDesc').value, 'Installed Complete Depth Sensor');
        document.getElementById('otJobCategory').value = 'Device install'; syncJobCategory();
        document.getElementById('otJobUnitAdd').value = 'GGTR136G';
        saveJob(); await tick();
        const c3 = projects.find(x => x.id === c0.id);
        t('job selesai di unit terkait: unit dicentang, angka +1', [c3.target.units[1].done, c3.target.done], [true, 2]);
        toggleProjectTarget(c0.id, 'unit', 1, false); await tick();
        t('hilangkan centang: angka kembali -1', projects.find(x => x.id === c0.id).target.done, 1);
        t('profil unit traktor: project angka tampil', /Depth Sensor/.test(unitJobsProfileHtml(globalData.find(u => u.id === 't1'))), true);
        closeProjectDetail();
        projects = projects.filter(x => x.id !== c0.id);

        // ---- 2.29.2: job dengan unit di project angka TANPA daftar unit ----
        projects.push({ id: 'pd', name: 'Dept Sensor', status: 'active', start: '2026-09-01', end: '2026-12-31', createdByUid: 'o', updates: [],
            target: { mode: 'count', count: 54, done: 0, what: 'Installed Complete Depth Sensor' } });
        globalData.push({ id: 'b1', name: 'BD018G', site: 'PT. GPA', status: 'Good' }, { id: 'b2', name: 'BD100T', site: 'PT. GPA', status: 'Good' }, { id: 'b3', name: 'BD121T', site: 'PT. GPA', status: 'Good' });
        showAddJobForm('pd');
        document.getElementById('otJobCategory').value = 'Calibration';
        ['BD018G', 'BD100T'].forEach(n => { document.getElementById('otJobUnitAdd').value = n; addJobUnit(); });
        saveJob(); await tick();
        const d1 = projects.find(x => x.id === 'pd');
        t('job Done: unitnya masuk ke project, angka +2', [d1.target.units.map(u => u.name), d1.target.done], [['BD018G', 'BD100T'], 2]);
        // job lama (dicatat sebelum perbaikan) belum terhitung
        otJobs.push({ id: 'oldjob', projectId: 'pd', status: 'done', date: '2026-09-24', category: 'Calibration', units: [{ id: 'b2', name: 'BD100T' }, { id: 'b3', name: 'BD121T' }], createdByUid: 'o' });
        showProjectDetail('pd');
        t('detail: tombol hitung unit dari job (+1)', /Count units from jobs \(\+1\)/.test(document.getElementById('pjDetailBody').textContent), true);
        countProjectJobUnits('pd'); await tick();
        const d2 = projects.find(x => x.id === 'pd');
        t('setelah dihitung: 3 unit, 3/54, tombol hilang', [d2.target.units.length, d2.target.done, /Count units from jobs/.test(document.getElementById('pjDetailBody').textContent)], [3, 3, false]);
        const pdNow = projects.find(x => x.id === 'pd');
        pdNow.target.done = 4; showProjectDetail('pd');
        t('detail: asal angka (unit vs manual)', document.querySelector('#pjDetailBody .pj-count-src').textContent.trim(), '3 from units · 1 entered by hand (no unit)');
        closeProjectDetail();
        projects = projects.filter(x => x.id !== 'pd');

        // ---- hapus ----
        deleteProject(projects[0].id);
        t('project dihapus', projects.length, 0);
        // ---- 2.30.3: selesai 100% dihitung dari tanggal kerja, bukan tanggal input ----
        const fp = { id: 'f1', name: 'Depth Sensor', status: 'progress', start: '2026-09-01', end: '2026-10-06', target: { mode: 'count', count: 52, done: 52, what: 'sensors' },
            updates: [{ date: '2026-09-10', text: 'a', progress: 'x' }, { date: '2026-09-22', text: 'Complete', progress: 'y' }] };
        t('100% sebelum due: on time, bukan late', [pjDueText(fp, '2026-11-06'), projectRag(fp, '2026-11-06')], ['Finished 2026-09-22 · on time (due 2026-10-06)', 'green']);
        const fu = { id: 'f2', status: 'progress', end: '2026-10-06', target: { mode: 'units', units: [{ id: 'a', done: true, doneAt: '2026-10-01' }, { id: 'b', done: true, doneAt: '2026-10-09' }] }, updates: [] };
        t('mode unit: tanggal unit terakhir, telat 3 hari', pjDueText(fu, '2026-11-06'), 'Finished 2026-10-09 · 3 days late (due 2026-10-06)');
        t('belum 100%: tetap late', pjDueText({ ...fp, target: { mode: 'count', count: 52, done: 40 } }, '2026-11-06'), '31 days late (due 2026-10-06)');
        // ---- 2.36.0: materials / goods of a project ----
        const mp = { id: 'mp1', name: 'Radio repeater', status: 'active', start: '2026-11-01', end: '2026-12-31', createdByUid: 'o', prIds: ['prm'],
            target: { mode: 'milestones', milestones: [{ id: 'a', label: 'Instalasi Antenna', weight: 100, done: false }] }, updates: [] };
        projects.push(mp);
        purchaseRequests = [{ id: 'prm', prNo: 'PR/L/GPA1', status: 'partial', items: [{ id: 'i1', spec: 'Hytera HR1068', qty: 2, uom: 'Unit', receivedQty: 2 }, { id: 'i2', spec: 'Dipole Array Antenna', qty: 2, uom: 'Unit', receivedQty: 0 }] }];
        showProjectDetail('mp1');
        t('detail: bagian Materials kosong + tombol Add item & From PR', [/Goods that belong to no single milestone/.test(document.getElementById('pjDetailBody').textContent), [...document.querySelectorAll('.pj-mat__acts button')].map(b => b.textContent.trim())], [true, ['Add item', 'From PR/L/GPA1']]);
        showProjectMaterialForm('mp1');
        saveProjectMaterial();
        t('nama wajib', toasts[toasts.length - 1], 'Fill in the item name');
        document.getElementById('pjMatName').value = 'Kabel RF Feeder 7/8"';
        document.getElementById('pjMatQty').value = '140';
        document.getElementById('pjMatUom').value = prUomChoices()[0];
        document.getElementById('pjMatHave').value = '70';
        document.getElementById('pjMatNote').value = 'tarikan kedua menyusul';
        saveProjectMaterial(); await tick();
        let mp1 = projects.find(x => x.id === 'mp1');
        t('barang tersimpan di project', [mp1.materials.length, mp1.materials[0].name, mp1.materials[0].qty, mp1.materials[0].have], [1, 'Kabel RF Feeder 7/8"', 140, 70]);
        addProjectMaterialsFromPr('mp1', 'prm'); await tick();
        mp1 = projects.find(x => x.id === 'mp1');
        t('dari PR: 2 barang ikut, terhubung ke PR', [mp1.materials.length, mp1.materials.slice(1).map(m => [m.name, m.prItemId])], [3, [['Hytera HR1068', 'i1'], ['Dipole Array Antenna', 'i2']]]);
        addProjectMaterialsFromPr('mp1', 'prm'); await tick();
        t('dari PR lagi: tidak dobel', projects.find(x => x.id === 'mp1').materials.length, 3);
        const rowsM = () => [...document.querySelectorAll('.pj-mat__row')].map(r => [r.cells[0].querySelector('b').textContent, r.cells[2].textContent.trim(), r.cells[3].textContent.trim(), r.cells[4].textContent.trim()]);
        t('tabel: need / have / short / status', rowsM(), [['Kabel RF Feeder 7/8"', '70', '70', 'Partly'], ['Hytera HR1068', '2', '—', 'Complete'], ['Dipole Array Antenna', '0', '2', 'Not yet']]);
        t('ringkasan 1 dari 3 lengkap', [projectMaterialsSummary(mp1), /1 of 3 complete/.test(document.querySelector('.pj-mat__title').textContent)], [{ total: 3, ready: 1, partial: 1 }, true]);
        // The antenna arrives: received in the purchase request, the project follows.
        purchaseRequests[0].items[1].receivedQty = 2;
        showProjectDetail('mp1');
        t('barang dari PR mengikuti penerimaan di PR', rowsM()[2], ['Dipole Array Antenna', '2', '—', 'Complete']);
        showProjectMaterialForm('mp1', mp1.materials[2].id);
        t('barang dari PR: Have dikunci', [document.getElementById('pjMatHave').disabled, document.getElementById('pjMatHaveHint').hidden], [true, false]);
        closeProjectMaterialForm();
        removeProjectMaterial('mp1', mp1.materials[0].id); await tick();
        t('hapus barang', projects.find(x => x.id === 'mp1').materials.length, 2);
        // ---- 2.36.1: goods per milestone ----
        showProjectDetail('mp1');
        t('tiap milestone punya tombol + Item', document.querySelectorAll('.pj-ms__item .pj-ms__head button').length, 1);
        showProjectMaterialForm('mp1', '', 'a');
        // 2.36.2: the form opens ON TOP of the project detail (it used to open behind it).
        { const r = document.getElementById('pjMatName').getBoundingClientRect();
          const top = document.elementFromPoint(r.left + r.width / 2, r.top + r.height / 2);
          t('form Add item tampil di atas detail project', [document.getElementById('pjDetailModal').classList.contains('open'), !!top && top.id], [true, 'pjMatName']); }
        t('form: milestone terpilih', [document.getElementById('pjMatMilestoneGroup').style.display, document.getElementById('pjMatMilestone').value, [...document.getElementById('pjMatMilestone').options].map(o => o.textContent)],
            ['', 'a', ['— No single milestone (other goods) —', 'Instalasi Antenna']]);
        document.getElementById('pjMatName').value = 'Mounting Antenna';
        document.getElementById('pjMatQty').value = '2';
        document.getElementById('pjMatHave').value = '1';
        saveProjectMaterial(); await tick();
        mp1 = projects.find(x => x.id === 'mp1');
        t('barang tersimpan untuk milestone itu', mp1.materials.filter(m => m.milestoneId === 'a').map(m => m.name), ['Mounting Antenna']);
        t('tampil di bawah milestone, bukan di Other goods', [[...document.querySelectorAll('.pj-ms__item .pj-mat__row td[data-label="Item"] b')].map(x => x.textContent), document.querySelector('.pj-ms__goods').textContent.trim(),
            [...document.querySelectorAll('.pj-ms ~ .pj-mat .pj-mat__row b, .pj-mat__title ~ .pj-mat .pj-mat__row b')].map(x => x.textContent).includes('Mounting Antenna')], [['Mounting Antenna'], '0/1', false]);
        // Move an item taken from the PR to the milestone.
        showProjectMaterialForm('mp1', mp1.materials.find(m => m.name === 'Dipole Array Antenna').id);
        document.getElementById('pjMatMilestone').value = 'a';
        saveProjectMaterial(); await tick();
        t('barang dari PR dipindah ke milestone', [...document.querySelectorAll('.pj-ms__item .pj-mat__row td[data-label="Item"] b')].map(x => x.textContent), ['Dipole Array Antenna', 'Mounting Antenna']);
        // Marking the milestone done while goods are short asks first.
        let askedMs = ''; window.confirm = m => { askedMs = m; return false; };
        toggleProjectTarget('mp1', 'milestone', 0, true); await tick();
        t('barang belum lengkap: ditanya dulu, dibatalkan', [/still waits for 1 item/.test(askedMs), /Mounting Antenna — have 1 of 2/.test(askedMs), projects.find(x => x.id === 'mp1').target.milestones[0].done], [true, true, false]);
        window.confirm = () => true;
        toggleProjectTarget('mp1', 'milestone', 0, true); await tick();
        // 2.41.1: marking done asks for the day it was really finished (today by default).
        const dIn = document.getElementById('pjDoneDate'), yday = addDaysISO(toISODate(), -1);
        t('selesai: ditanya tanggal selesai (default hari ini), belum tersimpan', [document.getElementById('pjDoneModal').classList.contains('open'), dIn.value, projects.find(x => x.id === 'mp1').target.milestones[0].done], [true, toISODate(), false]);
        dIn.value = addDaysISO(toISODate(), 1); const tw = []; const st = window.showToast; window.showToast = m => tw.push(m);
        saveProjectDoneDate(); window.showToast = st;
        t('tanggal di masa depan ditolak', [tw[0], document.getElementById('pjDoneModal').classList.contains('open')], ['The finish date cannot be in the future', true]);
        dIn.value = yday; saveProjectDoneDate(); await tick();
        const ms0 = () => projects.find(x => x.id === 'mp1').target.milestones[0], lastUp = () => projects.find(x => x.id === 'mp1').updates.slice(-1)[0];
        t('tetap ditandai selesai bila dijawab ya — pada tanggal yang dipilih (kemarin)', [ms0().done, ms0().doneAt, lastUp().date, lastUp().text], [true, yday, yday, 'Marked done: ' + ms0().label]);
        // The day can be corrected afterwards; the "Marked done" update moves with it.
        const dFix = addDaysISO(toISODate(), -3);
        editProjectDoneDate('mp1', 'milestone', 0);
        t('ubah tanggal: form terisi tanggal tersimpan', [document.getElementById('pjDoneTitle').textContent, dIn.value], ['Change the finish date', yday]);
        dIn.value = dFix; saveProjectDoneDate(); await tick();
        t('tanggal selesai diubah; update ikut pindah tanggal', [ms0().doneAt, lastUp().date, !!document.querySelector('.pj-donedate')], [dFix, dFix, true]);
        // Cancelling a tick leaves the box unticked.
        toggleProjectTarget('mp1', 'milestone', 0, false); await tick();
        t('hapus centang: langsung, tanpa tanggal', [ms0().done, ms0().doneAt], [false, '']);
        toggleProjectTarget('mp1', 'milestone', 0, true); await tick(); closeProjectDoneDate(true); await tick();
        t('batal: tidak ditandai selesai', ms0().done, false);
        toggleProjectTarget('mp1', 'milestone', 0, true); await tick(); saveProjectDoneDate(); await tick();
        t('centang lagi: hari ini', [ms0().done, ms0().doneAt], [true, toISODate()]);
        switchProjectsTab('projects'); document.getElementById('pjStatusFilter') && (document.getElementById('pjStatusFilter').value = ''); renderProjectsList();
        t('kartu project: ringkasan semua barang', [...document.querySelectorAll('.pj-card__mat')].map(x => x.textContent.trim()), ['Goods 2/3 ready']);
        // 2.41.2: deleting updates — the case from the field: BD070 finished by a job on 11-09,
        // then ticked off and on again twice on 11-11 (the ticks themselves end as "done").
        const U = (id, date, at, text, progress, extra) => Object.assign({ id, date, at, by: 'Jefri', auto: true, text, progress }, extra || {});
        projects.push({ id: 'dl1', name: 'Depth Sensor - Cartrack (Phase 2)', type: 'heavy', status: 'active', company: 'PT. Murni Nusantara Mandiri', createdByUid: 'o',
            target: { mode: 'count', count: 14, done: 9, what: 'sensors', units: [{ id: 'b70', name: 'MNMT-BD070', done: true, doneAt: '2026-11-09' }, { id: 'b63', name: 'MNMT-BD063', done: true, doneAt: '2026-11-10' }] },
            updates: [U('u1', '2026-11-09', 1, 'Other: Pemasangan 4 Unit Bulldozer', 'Finished: MNMT-BD070 · progress 0% → 29%'),
                U('u2', '2026-11-10', 2, 'Other: Instalation Depth Sensor - Complete', 'Finished: MNMT-BD063 · progress 29% → 64%', { photoIds: ['ph9'] }),
                U('u3', '2026-11-11', 3, 'Marked not done: MNMT-BD070', 'progress 64% → 57%'), U('u4', '2026-11-11', 4, 'Marked done: MNMT-BD070', 'progress 57% → 64%'),
                U('u5', '2026-11-11', 5, 'Marked not done: MNMT-BD070', 'progress 64% → 57%'), U('u6', '2026-11-11', 6, 'Marked done: MNMT-BD070', 'progress 57% → 64%')] });
        const dl = () => projects.find(x => x.id === 'dl1');
        showProjectDetail('dl1'); await tick();
        t('hapus update: tombol per update + tombol bersihkan centang yang saling membatalkan', [document.querySelectorAll('.pj-upd-del').length, /Remove 4 ticks that cancel out/.test(document.querySelector('.pj-upd-title').textContent)], [6, true]);
        const dlBefore = { pct: projectProgress(dl()).pct, ticks: dl().target.units.map(u => u.done) };
        let asked = ''; window.confirm = m => { asked = m; return true; };
        cleanProjectUpdates('dl1'); await tick();
        t('bersihkan: 4 centang bolak-balik hilang, 2 update job tetap', dl().updates.map(u => u.id), ['u1', 'u2']);
        t('bersihkan: centang & progress tidak berubah', [projectProgress(dl()).pct, dl().target.units.map(u => u.done)], [dlBefore.pct, dlBefore.ticks]);
        t('report hari 11-11: tidak ada perubahan yang dilaporkan', DailyCore.summarizeUpdates(dl(), '2026-11-11', '2026-11-11'), null);
        t('tombol bersihkan hilang setelah dibersihkan', !!document.querySelector('.pj-upd-title button'), false);
        // Deleting a job's "Finished" update: the units stay ticked, and the confirm says so; its photo goes too.
        const delPh = []; const dw = window.deleteWhPhotos; window.deleteWhPhotos = (ids, st) => delPh.push([ids, st]);
        deleteProjectUpdate('dl1', 'u2'); await tick(); window.deleteWhPhotos = dw;
        t('hapus update job: dikonfirmasi dengan peringatan, fotonya ikut dihapus, centang tetap', [/stay ticked/.test(asked), dl().updates.map(u => u.id), delPh, dl().target.units[1].done], [true, ['u1'], [[['ph9'], 'pj']], true]);
        // A "Marked done" record of a tick that still stands: warned, and the tick stays.
        dl().updates.push(U('u7', '2026-11-12', 7, 'Marked done: MNMT-BD063', 'progress 57% → 64%'));
        window.confirm = m => { asked = m; return false; };
        deleteProjectUpdate('dl1', 'u7'); await tick();
        t('batal hapus: update tetap ada', dl().updates.map(u => u.id), ['u1', 'u7']);
        t('peringatan: centang tidak ikut berubah', /"MNMT-BD063" stays ticked done — deleting the update does not change the ticks/.test(asked), true);
        window.confirm = () => true;
        deleteProjectUpdate('dl1', 'u7'); await tick();
        t('hapus: hanya update-nya, centang & progress tetap', [dl().updates.map(u => u.id), dl().target.units[1].done, projectProgress(dl()).pct], [["u1"], true, dlBefore.pct]);
        t('tersimpan ke cloud & tercatat di History', [savedP[savedP.length - 1].id, savedP[savedP.length - 1].updates.length], ['dl1', 1]);
        // Without edit access there is nothing to delete.
        const pjAcc = currentUserDoc; currentUserDoc = { uid: 'v', role: 'staff', status: 'active', access: { projects: 'view' } };
        showProjectDetail('dl1'); await tick();
        t('hanya lihat: tidak ada tombol hapus', document.querySelectorAll('.pj-upd-del').length, 0);
        deleteProjectUpdate('dl1', 'u1'); t('hanya lihat: hapus ditolak', dl().updates.length, 1);
        currentUserDoc = pjAcc;
        closeProjectDetail();
        // 2.45.0: documents as users can write them (the rules check only the name / category): the
        // Projects & Jobs page, the cards and the detail keep working for everyone.
        let thrown = '';
        try {
            applyProjectsSnapshot([{ id: 'bad1', name: 'No updates', status: 'active', createdByUid: 'x' },
                { id: 'bad2', name: 'Odd', status: 'active', company: 5, target: { mode: 'units', units: 'x' }, updates: [null, { date: '2026-11-10', text: 7 }], departments: [null, { name: 'IT' }], materials: [null], prIds: 'x' },
                { id: 'bad3', name: 'Milestones', status: 'active', target: { mode: 'milestones', milestones: [null, { label: 'A', weight: 1, done: true }] }, updates: 'x' }, null]);
            applyOtJobsSnapshot([{ id: 'job_b1', category: 'Calibration', date: '2026-11-10', issue: 5, units: 'GGTR', files: [null], photoIds: 'abc', description: { a: 1 } }, 7]);
            document.getElementById('pjStatusFilter').value = 'open'; document.getElementById('pjSearch').value = ''; document.getElementById('jobPeriod').value = '';
            switchProjectsTab('projects');
            showProjectDetail('bad2'); await tick(); closeProjectDetail();
            showProjectDetail('bad1'); await tick(); closeProjectDetail();
            showProjectDetail('bad3'); await tick(); closeProjectDetail();
            switchProjectsTab('jobs');
        } catch (e) { thrown = e.message; }
        t('2.45.0: project tanpa updates / units bukan daftar / data aneh: halaman Projects & Jobs tetap jalan',
            [thrown, [...document.querySelectorAll('#pjList .pj-card__name')].map(e => e.textContent).sort(), document.querySelectorAll('#jobBody tr').length, /Calibration/.test(document.getElementById('jobBody').textContent)],
            ['', ['Milestones', 'No updates', 'Odd'], 1, true]);
        const b2 = projects.find(p => p.id === 'bad2');
        t('2.45.0: dibaca rapi: daftar jadi daftar, teks jadi teks', [b2.company, b2.updates.length, b2.target.units, b2.prIds, projectProgress(projects.find(p => p.id === 'bad3')).pct, otJobs.length, otJobs[0].issue, otJobs[0].units, otJobs[0].photoIds, otJobs[0].description],
            ['5', 1, [], [], 100, 1, '5', [], [], '']);
        t('2.45.0: progress tanpa lewat snapshot: units / milestones bukan daftar', [projectProgress({ target: { units: 'x' } }).pct, projectProgress({ target: { mode: 'milestones', milestones: [null] } }).pct], [0, 0]);
        switchProjectsTab('projects');
        return T;
    });
    let pass = 0;
    for (const x of T) {
        if (x.pass) pass++;
        console.log(`${x.pass ? 'PASS' : 'FAIL'}  ${x.n}`);
        if (!x.pass) console.log(`        dapat=${JSON.stringify(x.g)} harap=${JSON.stringify(x.w)}`);
    }
    console.log(`\n${pass}/${T.length} lulus`);
    console.log('PAGE ERRORS:', errors.length ? errors : 'none');
    await b.close();
    process.exit(pass === T.length && !errors.length ? 0 : 1);
})();
