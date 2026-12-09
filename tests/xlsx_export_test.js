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
        t('file name and type', [names[0] && names[0].replace(/\\d{4}-\\d{2}-\\d{2}/, 'D'), last() && last().type],
            ['tractor_monitoring_D.xlsx', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet']);
        t('toast says Excel', toasts.pop(), '1 unit(s) exported to Excel|success');
        let wb = await book(last()), ws = wb.Sheets[wb.SheetNames[0]];
        const hdr = X.utils.sheet_to_json(ws, { header: 1 })[0];
        const col = name => X.utils.encode_col(hdr.indexOf(name));
        t('sheet name', wb.SheetNames, ['Units']);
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
            ['license_stock_template.xlsx', 'n', 50, true]);
        globalLicenseStock = [];
        handleLicenseCSVImport(new File([last()], 'license_stock_template.xlsx'));
        await until(() => globalLicenseStock.length >= 2);
        t('license template imports as-is', globalLicenseStock.map(r => [r.date, r.licenseType, Number(r.qty)]).sort(),
            [['2026-04-06', 'SF-RTK', 50], ['2026-05-11', 'G5 Advance', 1]]);
        blobs.length = 0; names.length = 0;
        await downloadImplementTemplate();
        t('implement template is .xlsx', names[0], 'template_implements.xlsx');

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
