// 2.52.0 — every table export is a real Excel file (.xlsx): typed cells
// (dates are dates, numbers are numbers, text is never a formula), a header
// filter, and the unit / implement / license importers read .xlsx back.
const { launch, BASE_URL } = require('./_env');

(async () => {
    const b = await launch();
    const page = await b.newPage({ viewport: { width: 1280, height: 900 } });
    const errors = [];
    page.on('pageerror', e => { if (!/Chart is not defined/.test(e.message)) errors.push(e.message); });
    await page.goto(BASE_URL + '/index.html', { waitUntil: 'load' });
    await page.waitForTimeout(1000);

    await page.addScriptTag({ content: `(async () => { try {
        const T = []; const t = (n, g, w) => T.push({ n, g, w, pass: JSON.stringify(g) === JSON.stringify(w) });
        const until = async (f, ms = 3000) => { const end = Date.now() + ms; while (!f() && Date.now() < end) await new Promise(r => setTimeout(r, 20)); };
        const toasts = []; window.showToast = (m, k) => toasts.push(String(m) + '|' + (k || ''));
        window.confirm = () => true;
        const blobs = [], names = [];
        URL.createObjectURL = bl => { blobs.push(bl); return 'blob:x'; }; URL.revokeObjectURL = () => {};
        HTMLAnchorElement.prototype.click = function () { names.push(this.download || ''); };
        const ok = () => Promise.resolve();
        window.cloud = { isReady: true, addHistoryEvents: ok, saveUnits: ok, updateUnitsFields: ok, saveImplement: ok, saveImplements: ok,
            saveLicenseStock: ok, saveLicenseTxn: ok, saveDamage: ok, subscribeUsers: () => () => {} };
        currentUser = { uid: 'o', email: 'o@x.id' };
        currentUserDoc = { uid: 'o', role: 'owner', status: 'active', email: 'o@x.id' };
        hideAuthGates(); applyRoleGating();
        const X = await loadSheetJs();
        const book = async bl => X.read(await bl.arrayBuffer(), { type: 'array', cellNF: true, cellFormula: true });
        const last = () => blobs[blobs.length - 1];

        // ---- the cell rules ----
        t('number stays a number', xlsxCell(12.5), { t: 'n', v: 12.5 });
        t('ISO day is a date (Excel serial, yyyy-mm-dd)', xlsxCell('2026-12-09'), { t: 'n', v: 46365, z: 'yyyy-mm-dd' });
        t('date and time', xlsxCell('2026-12-09 12:00'), { t: 'n', v: 46365.5, z: 'yyyy-mm-dd hh:mm' });
        t('impossible date stays text', xlsxCell('2026-02-30'), { t: 's', v: '2026-02-30' });
        t('serial number with leading zeros stays text', xlsxCell('00123'), { t: 's', v: '00123' });
        t('formula-looking text is text', xlsxCell('=1+1'), { t: 's', v: '=1+1' });
        t('empty is no cell', [xlsxCell(''), xlsxCell(null)], [null, null]);
        t('sheet names: Excel rules, unique', (() => { const u = new Set(); return [xlsxSheetName('a/b:c', u), xlsxSheetName('A/B:C', u)]; })(), ['a-b-c', 'A-B-C 2']);

        // ---- units export: .xlsx, typed, filter on the header ----
        globalData = [{ id: 'u_1', name: 'TR-01', model: '6110B', sn: '00SN7', status: 'Good', display: 'Good', gps: 'Good', steering: 'Good', jdlink: 'Good',
            site: 'PT. GPA', yearReceived: 2021, gpsLicenseEndDate: '2027-01-31', remarks: '=HYPERLINK("x")' }];
        saveToStorage(globalData);
        blobs.length = 0; names.length = 0; toasts.length = 0;
        await exportCSV(globalData);
        t('file name and type', [names[0] && names[0].replace(/\\d{4}-\\d{2}-\\d{2}_\\d{4}/, 'D'), last() && last().type],
            ['OT_Units_Tractor_D.xlsx', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet']);
        t('toast says Excel', toasts.pop(), '1 unit(s) exported to Excel|success');
        let wb = await book(last()), ws = wb.Sheets[wb.SheetNames[0]];
        const hdr = X.utils.sheet_to_json(ws, { header: 1 })[0];
        const col = name => X.utils.encode_col(hdr.indexOf(name));
        t('sheet names: data first, Export Info last', wb.SheetNames, ['Units', 'Export Info']);
        t('No is a number', [ws[col('No') + '2'].t, ws[col('No') + '2'].v], ['n', 1]);
        t('expiry date is a real date', [ws[col('GPS License Expiration Date') + '2'].t, X.SSF.is_date(ws[col('GPS License Expiration Date') + '2'].z || '')], ['n', true]);
        t('serial number kept as text', [ws[col('Serial Number') + '2'].t, ws[col('Serial Number') + '2'].v], ['s', '00SN7']);
        t('remark is text, not a formula', [ws[col('Remarks') + '2'].t, !!ws[col('Remarks') + '2'].f], ['s', false]);
        t('header has a filter', !!(ws['!autofilter'] && ws['!autofilter'].ref), true);

        // ---- and it imports back, dates included ----
        globalData = []; saveToStorage(globalData);
        handleEditCSVImport(new File([last()], 'tractor_monitoring.xlsx'));
        await until(() => globalData.length >= 1);
        const u = globalData[0] || {};
        t('xlsx → import: values and date back', [u.sn, u.remarks, u.gpsLicenseEndDate || u.licenseEndDate], ['00SN7', '=HYPERLINK("x")', '2027-01-31']);

        // ---- templates are Excel too ----
        blobs.length = 0; names.length = 0;
        await downloadLicenseTemplate();
        wb = await book(last()); ws = wb.Sheets[wb.SheetNames[0]];
        t('license template: .xlsx, quantity is a number, date is a date', [names[0], ws.D2.t, ws.D2.v, X.SSF.is_date(ws.A2.z || '')],
            ['OT_Template_Licenses-Stock-Import.xlsx', 'n', 50, true]);
        globalLicenseStock = [];
        handleLicenseCSVImport(new File([last()], 'license_stock_template.xlsx'));
        await until(() => globalLicenseStock.length >= 2);
        t('license template imports as-is', globalLicenseStock.map(r => [r.date, r.licenseType, Number(r.qty)]).sort(),
            [['2026-04-06', 'SF-RTK', 50], ['2026-05-11', 'G5 Advance', 1]]);
        blobs.length = 0; names.length = 0;
        await downloadImplementTemplate();
        t('implement template is .xlsx', names[0], 'OT_Template_Implements-Import.xlsx');

        // ---- a CSV still imports (old files keep working) ----
        globalImplements = [];
        handleImplementCSVImport(new File(['"No","Profile Name","Brand","Code"\\n"1","Bajak","Deere","C-9"'], 'i.csv', { type: 'text/csv' }));
        await until(() => globalImplements.length >= 1);
        t('CSV import unchanged', (globalImplements[0] || {}).code, 'C-9');

        // ---- the Excel library cannot load: say so, download nothing ----
        const realLoad = window.loadSheetJs;
        window.loadSheetJs = () => Promise.reject(Object.assign(new Error('No connection — the Excel reader did not load. Try again.'), { code: 'xlsx/load' }));
        blobs.length = 0; toasts.length = 0;
        await exportCSV(globalData);
        t('no library: clear error, no file', [blobs.length, toasts.pop()], [0, 'No connection — the Excel reader did not load. Try again.|error']);
        window.loadSheetJs = realLoad;

        // ---- who exported: Export Info sheet, Author, and the server log ----
        currentUserDoc = { uid: 'o', role: 'owner', status: 'active', email: 'o@x.id', displayName: 'Budi Santoso' };
        const logged = [], errs = [];
        window.cloud.newExportLogId = () => 'EXP123';
        window.cloud.logExport = (id, rec) => { logged.push({ id, ...rec }); return Promise.resolve(); };
        const realReport = window.reportClientError;
        window.reportClientError = (k, m) => errs.push(m);
        blobs.length = 0; names.length = 0;
        globalData = [{ id: 'u_1', name: 'TR-01', model: '6110B', sn: 'SN1', status: 'Good', site: 'PT. GPA' },
                      { id: 'u_2', name: 'TR-02', model: '6110B', sn: 'SN2', status: 'Good', site: 'PT. GPA' }];
        await exportCSV(globalData);
        wb = await book(last());
        const info = X.utils.sheet_to_json(wb.Sheets['Export Info'], { header: 1, raw: false });
        const val = k => (info.find(r => r[0] === k) || [])[1];
        t('Export Info: who, page, rows, ID', [val('Exported by'), val('Email'), val('Role'), val('Page'), val('Rows'), val('Export ID'), val('File')],
            ['Budi Santoso', 'o@x.id', 'owner', 'Units', '2', 'EXP123', names[0]]);
        const raw = X.read(await last().arrayBuffer(), { type: 'array', bookFiles: true });
        const sheetXml = n => { const f = raw.files['xl/worksheets/sheet' + n + '.xml']; const c = f && f.content; return c ? (typeof c === 'string' ? c : new TextDecoder().decode(c)) : ''; };
        t('Export Info sheet is protected, the data sheet is not', [/<sheetProtection /.test(sheetXml(2)), /<sheetProtection /.test(sheetXml(1))], [true, false]);
        t('workbook Author is the exporter', wb.Props && wb.Props.Author, 'Budi Santoso');
        t('server log: same ID and details', logged.map(r => [r.id, r.uid, r.email, r.name, r.area, r.file, r.rows, r.filtered]),
            [['EXP123', 'o', 'o@x.id', 'Budi Santoso', 'Units', names[0], 2, false]]);
        t('server log: only the allowed fields (rules)', Object.keys(logged[0] || {}).filter(k => k !== 'id').sort(),
            ['area', 'clientAt', 'email', 'file', 'filtered', 'name', 'role', 'rows', 'uid', 'version']);

        // A filter on screen: the name and the log say so.
        navigateTo('editUnits');
        const es = document.getElementById('editSearch'); es.value = 'TR-01';
        logged.length = 0; names.length = 0;
        await exportEditCSV();
        es.value = '';
        t('filtered export: name and log', [/^OT_Units_Tractor_Filtered_\\d{4}-\\d{2}-\\d{2}_\\d{4}\\.xlsx$/.test(names[0] || ''), (logged[0] || {}).filtered], [true, true]);

        // The log refuses (rules not published): the export still happens, the Error log hears of it.
        window.cloud.logExport = () => Promise.reject(Object.assign(new Error('x'), { code: 'permission-denied' }));
        blobs.length = 0; errs.length = 0;
        await exportImplementsCSV().catch(() => {});
        globalImplements = [{ id: 'i1', profileName: 'Bajak', brand: 'Deere', code: 'C-1' }];
        await exportImplementsCSV();
        await new Promise(r => setTimeout(r, 20));
        t('log refused: file still downloaded, error reported', [blobs.length >= 1, errs.some(m => /Export log not saved \\(permission-denied\\)/.test(m))], [true, true]);

        // Offline when the app started (cloud not ready): local ID, error noted.
        window.cloud.isReady = false; errs.length = 0; blobs.length = 0;
        await exportImplementsCSV();
        wb = await book(last());
        const info2 = X.utils.sheet_to_json(wb.Sheets['Export Info'], { header: 1, raw: false });
        t('offline: file stamped with a local ID, error noted', [/^local_/.test((info2.find(r => r[0] === 'Export ID') || [])[1] || ''), errs.some(m => /Export not logged/.test(m))], [true, true]);
        window.cloud.isReady = true;
        window.reportClientError = realReport;

        // The owner's Export log view.
        window.cloud.listExportLog = () => Promise.resolve([{ id: 'EXP123', name: 'Budi <b>', email: 'o@x.id', area: 'Units', file: 'OT_Units_Tractor_x.xlsx', rows: 2, filtered: true, at: 1765262400000, role: 'owner', version: 'v2.52.0' }]);
        await openExportLog();
        const txt = document.getElementById('errorLogList').textContent;
        t('Export log view: entry shown, HTML escaped, no Clear button', [/Budi <b>/.test(txt), /EXP123/.test(txt), /filtered/.test(txt), document.getElementById('errorLogClearBtn').hidden],
            [true, true, true, true]);
        closeErrorLog();

        window.__T = T;
    } catch (e) { window.__T = [{ n: 'CRASH ' + e.message + ' ' + (e.stack || '').split('\\n')[1], pass: false }]; } })()` });

    await page.waitForFunction(() => window.__T, null, { timeout: 60000 });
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
