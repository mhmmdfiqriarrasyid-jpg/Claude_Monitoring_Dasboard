// 2.53.0 — PDF Tools (js/pdf-tools.js): merge, rotate, compress and sign, all
// in the browser. The PDFs are made in the page with pdf-lib itself, then read
// back to check what the tool wrote.
const { launch, BASE_URL } = require('./_env');

(async () => {
    const b = await launch();
    const page = await b.newPage({ viewport: { width: 1366, height: 900 } });
    const errors = [];
    page.on('pageerror', e => { if (!/Chart is not defined/.test(e.message)) errors.push(e.message); });
    page.on('dialog', d => d.accept());
    await page.goto(BASE_URL + '/index.html', { waitUntil: 'load' });
    await page.waitForTimeout(900);

    const T = await page.evaluate(async () => {
        const T = []; const t = (n, g, w) => T.push({ n, g, w, pass: JSON.stringify(g) === JSON.stringify(w) });
        const tick = ms => new Promise(r => setTimeout(r, ms || 40));
        const exports = [];
        window.cloud = { isReady: true, addHistoryEvents: () => Promise.resolve(), subscribeUsers: () => () => {},
            newExportLogId: () => 'exp' + exports.length, logExport: (id, rec) => { exports.push(rec); return Promise.resolve(); } };
        currentUser = { uid: 'u1', email: 'u@x.id' };
        currentUserDoc = { uid: 'u1', role: 'staff', status: 'active', displayName: 'Field User' };
        applyRoleGating(); hideAuthGates();
        const downloads = [];
        const realClick = HTMLAnchorElement.prototype.click;
        HTMLAnchorElement.prototype.click = function () { if (this.download) downloads.push(this.download); else realClick.call(this); };

        // ---- page and gating ----
        const link = document.querySelector('.nav__link[data-view="tools"]');
        t('menu: PDF Tools is there for an account without any access area', !!link && link.style.display !== 'none', true);
        navigateTo('tools'); await tick();
        t('page: opens', [currentView, document.getElementById('viewTools').style.display], ['tools', 'block']);
        t('page: pdf-lib is not loaded until it is needed', typeof window.PDFLib, 'undefined');
        t('page: merge button off with no files', document.getElementById('ptMergeBtn').disabled, true);

        const { PDFDocument, degrees, rgb, StandardFonts } = await loadPdfLib();
        t('library: pdf-lib loads from vendor/', typeof PDFDocument.create, 'function');
        const makePdf = async (n, opts = {}) => {
            const d = await PDFDocument.create();
            const font = await d.embedFont(StandardFonts.Helvetica);
            for (let i = 0; i < n; i++) {
                const p = d.addPage(opts.size || [595, 842]);
                p.drawText(`${opts.label || 'Doc'} page ${i + 1}`, { x: 50, y: 700, size: 24, font, color: rgb(0, 0, 0) });
                if (opts.rot) p.setRotation(degrees(opts.rot));
            }
            if (opts.photo) {
                // A photo-like picture (gradient + grain): heavy as PNG, light as JPEG, so Strong mode has something to win.
                const c = document.createElement('canvas'); c.width = 1600; c.height = 1200;
                const x = c.getContext('2d'), g = x.createLinearGradient(0, 0, 1600, 1200);
                g.addColorStop(0, '#2a6'); g.addColorStop(1, '#a62'); x.fillStyle = g; x.fillRect(0, 0, 1600, 1200);
                const img = x.getImageData(0, 0, 1600, 1200);
                for (let i = 0; i < img.data.length; i += 4) { const n = (i * 7919 >>> 3) % 24; img.data[i] += n; img.data[i + 1] += n; img.data[i + 2] += n; }
                x.putImageData(img, 0, 0);
                const png = new Uint8Array(await (await new Promise(r => c.toBlob(r, 'image/png'))).arrayBuffer());
                const emb = await d.embedPng(png);
                d.getPages().forEach(p => p.drawImage(emb, { x: 0, y: 0, width: 595, height: 842 }));
            }
            return d.save();
        };
        const asFile = (bytes, name, type) => new File([bytes], name, { type: type || 'application/pdf' });
        const photo = async (w, h) => {
            const c = document.createElement('canvas'); c.width = w; c.height = h;
            const x = c.getContext('2d'); x.fillStyle = '#c33'; x.fillRect(0, 0, w, h);
            return new Uint8Array(await (await new Promise(r => c.toBlob(r, 'image/jpeg', 0.9))).arrayBuffer());
        };

        // ---- merge & rotate ----
        const a = await makePdf(2, { label: 'A' }), bb = await makePdf(3, { label: 'B', rot: 90 });
        await ptAddFiles([asFile(a, 'a.pdf'), asFile(bb, 'b.pdf'), asFile(await photo(800, 600), 'wide.jpg', 'image/jpeg'), asFile(new Uint8Array([1, 2]), 'notes.txt', 'text/plain')]);
        await tick(300);
        t('merge: pages of every file, in order', _ptPages.map(p => p.key), ['f1:0', 'f1:1', 'f2:0', 'f2:1', 'f2:2', 'f3:0']);
        t('merge: a text file is refused', _ptFiles.map(f => f.name), ['a.pdf', 'b.pdf', 'wide.jpg']);
        t('merge: page cards drawn', document.querySelectorAll('#ptPages .pt-page').length, 6);
        ptMovePage('f2:0', -1);
        t('merge: move a page earlier', _ptPages.map(p => p.key).slice(0, 3), ['f1:0', 'f2:0', 'f1:1']);
        ptRemovePage('f2:2');
        ptRotatePage('f1:0');
        ptRotatePage('f2:0'); ptRotatePage('f2:0'); ptRotatePage('f2:0');
        let r = await ptBuildMergedPdf();
        let out = await PDFDocument.load(r.bytes);
        t('merge: page count', [r.pages, out.getPageCount()], [5, 5]);
        t('merge: rotations added to the page\'s own (B was 90°)', out.getPages().map(p => p.getRotation().angle), [90, 0, 0, 90, 0]);
        const last = out.getPage(4).getSize();
        t('merge: a wide photo gets a landscape A4 page', [Math.round(last.width), Math.round(last.height)], [842, 595]);
        await ptMerge(); await tick(100);
        t('merge: downloads OT_PDF-Merge_<when>.pdf', /^OT_PDF-Merge_\d{4}-\d\d-\d\d_\d{4}\.pdf$/.test(downloads[0] || ''), true);
        t('merge: recorded in the Export log (pages, not content)', exports[0] && [exports[0].area, exports[0].rows, exports[0].uid], ['PDF Tools - Merge', 5, 'u1']);

        ptClear();
        t('rotate: clear empties the list', [_ptFiles.length, _ptPages.length], [0, 0]);
        await ptAddFiles([asFile(a, 'one.pdf')]); await tick(200);
        ptRotateAll(); ptRotateAll();
        r = await ptBuildMergedPdf();
        out = await PDFDocument.load(r.bytes);
        t('rotate: Rotate all turns every page', out.getPages().map(p => p.getRotation().angle), [180, 180]);
        await ptMerge(); await tick(100);
        t('rotate: one source file is named and logged as Rotate', [/^OT_PDF-Rotate_/.test(downloads[1] || ''), exports[1] && exports[1].area], [true, 'PDF Tools - Rotate']);
        ptClear();

        // limits
        const big = { name: 'big.pdf', type: 'application/pdf', size: 60 * 1024 * 1024, arrayBuffer: () => Promise.resolve(new ArrayBuffer(4)) };
        await ptAddFiles([big]);
        t('limit: over 50 MB is refused', _ptFiles.length, 0);

        // ---- compress ----
        ptShowTool('compress');
        t('tabs: compress panel shows', [document.getElementById('ptPanel-compress').hidden, document.getElementById('ptPanel-merge').hidden], [false, true]);
        const heavy = await makePdf(2, { photo: true });
        const light = await ptCompressBytes(heavy, 'light');
        t('compress light: same pages, text kept', [light.pages, (await PDFDocument.load(light.bytes)).getPageCount()], [2, 2]);
        const strong = await ptCompressBytes(heavy, 'strong', 100);
        const sDoc = await PDFDocument.load(strong.bytes);
        t('compress strong: much smaller', strong.bytes.length < heavy.length / 2, true);
        t('compress strong: page size kept', sDoc.getPages().map(p => [Math.round(p.getWidth()), Math.round(p.getHeight())]), [[595, 842], [595, 842]]);
        _ptCmp = { name: 'h.pdf', size: heavy.length, bytes: heavy };
        document.querySelector('input[name="ptCompressMode"][value="strong"]').checked = true;
        document.getElementById('ptCompressDpi').value = '100';
        await ptCompress();
        t('compress: offers the smaller file', [!!_ptCmpOut, document.getElementById('ptCompressDl').hidden], [true, false]);
        ptCompressDownload();
        t('compress: downloads and logs', [/^OT_PDF-Compress_/.test(downloads[2] || ''), exports[2] && exports[2].area], [true, 'PDF Tools - Compress']);
        const tiny = await makePdf(1);
        _ptCmp = { name: 't.pdf', size: tiny.length, bytes: tiny };
        await ptCompress();
        t('compress: a result that is not smaller is not offered', [!!_ptCmpOut, /not smaller/.test(document.getElementById('ptCompressInfo').textContent)], [false, true]);

        // ---- sign ----
        t('sign: placement, upright page', ptSignPlacement(0, 600, 800, 100, 50, 200, 80), { x: 100, y: 670, angle: 0 });
        t('sign: placement, page shown turned 90°', ptSignPlacement(90, 600, 800, 100, 50, 200, 80), { x: 130, y: 100, angle: 90 });
        t('sign: placement, 180°', ptSignPlacement(180, 600, 800, 100, 50, 200, 80), { x: 500, y: 130, angle: 180 });
        t('sign: placement, 270°', ptSignPlacement(270, 600, 800, 100, 50, 200, 80), { x: 470, y: 700, angle: 270 });
        ptShowTool('sign');
        await ptSignPick([asFile(await makePdf(2, { rot: 90 }), 's.pdf')]); await tick(300);
        t('sign: work area shows with the first page', [document.getElementById('ptSignWork').hidden, !!document.querySelector('#ptSignPreview canvas'), document.getElementById('ptSignPageNo').textContent], [false, true, 'Page 1 of 2']);
        const fonts = (d, i) => { const x = d.getPage(i).node.Resources().lookup(window.PDFLib.PDFName.of('Font')); return x ? x.keys().length : 0; };
        const xobjects = (d, i) => { const x = d.getPage(i).node.Resources().lookup(window.PDFLib.PDFName.of('XObject')); return x ? x.keys().length : 0; };
        await ptSignPlace(0.5, 0.5);
        t('sign: nothing placed before a signature is drawn', _ptEdMarks.length, 0);
        const pad = document.getElementById('ptSignPad'), pc = pad.getContext('2d');
        pc.strokeStyle = '#0b2a6f'; pc.lineWidth = 4; pc.beginPath(); pc.moveTo(100, 150); pc.lineTo(300, 60); pc.lineTo(450, 160); pc.stroke();
        _ptPadInk = true; _ptSigUrlCache = null;
        const sc = ptSignatureCanvas();
        t('sign: trimmed to the ink, name and date added under it', [sc.width / 2 < 600, sc.height / 2 > 100], [true, true]);
        await ptSignPlace(0.5, 0.8);
        ptSignGo(1); await tick(300);
        await ptSignPlace(0.2, 0.2);
        t('sign: one mark per tap, on its page', _ptEdMarks.map(m => m.page), [1, 2]);
        t('sign: marks drawn on the shown page only', document.querySelectorAll('#ptSignPreview .pt-mark').length, 1);
        ptSignUndo(); await tick(300);
        t('sign: Remove last', _ptEdMarks.length, 1);
        await ptSignSave(); await tick(100);
        t('sign: downloads and logs as Sign', [/^OT_PDF-Sign_/.test(downloads[3] || ''), exports[3] && [exports[3].area, exports[3].rows]], [true, ['PDF Tools - Sign', 1]]);
        let signed = await PDFDocument.load((await ptSignBuild()).bytes);
        t('sign: drawn on page 1 as an image, page 2 untouched', [xobjects(signed, 0), xobjects(signed, 1)], [1, 0]);

        // text, picture, white-out
        ptEditMode('text');
        t('edit: text mode shows its fields only', [document.querySelector('[data-for-mode="text"]').hidden, document.querySelector('[data-for-mode="sig"]').hidden], [false, true]);
        ptSignGo(-1); await tick(300);
        document.getElementById('ptEditText').value = 'Received in good condition';
        await ptSignPlace(0.5, 0.3);
        const tm = _ptEdMarks[_ptEdMarks.length - 1];
        t('edit: text is placed at its point size (12 pt on 842 pt wide page ≈ 0.2 of the width)', [tm.what, tm.fw > 0.1 && tm.fw < 0.4], ['text', true]);
        ptEditMode('white');
        _ptEdMarks.push({ page: 1, type: 'white', fx: 0.1, fy: 0.1, fw: 0.5, fh: 0.1 });
        _ptSignUi();
        t('edit: a white box shows the Remove-for-good choice', document.getElementById('ptEditBurnRow').hidden, false);
        signed = await PDFDocument.load((await ptSignBuild()).bytes);
        t('edit: cover only — page 1 keeps its text font and gets the items', [fonts(signed, 0), xobjects(signed, 0)], [1, 2]);
        const burnt = await ptSignBuild({ burn: true });
        signed = await PDFDocument.load(burnt.bytes);
        t('edit: remove for good — page 1 becomes a picture without fonts, page 2 keeps its text', [burnt.burnt, fonts(signed, 0), fonts(signed, 1), signed.getPageCount()], [[1], 0, 1, 2]);
        const p1 = signed.getPage(0);
        t('edit: the picture page keeps the page as shown (was turned 90°: now landscape, upright)', [Math.round(p1.getWidth()), Math.round(p1.getHeight()), p1.getRotation().angle], [842, 595, 0]);
        _ptEdMarks = _ptEdMarks.filter(m => m.what !== 'signature');
        await ptSignSave(); await tick(100);
        t('edit: without a signature it is named and logged as Edit', [/^OT_PDF-Edit_/.test(downloads[4] || ''), exports[4] && exports[4].area], [true, 'PDF Tools - Edit']);

        // 2.53.1: black ink by default, Blue recolours what is drawn
        t('ink: black by default', [document.getElementById('ptSignInk').value, _ptInk], ['#000000', '#000000']);
        ptSignInk('#0b2a6f');
        const inkPx = (() => { const c = document.getElementById('ptSignPad'), d = c.getContext('2d').getImageData(0, 0, c.width, c.height).data; for (let i = 0; i < d.length; i += 4) if (d[i + 3] > 200) return [d[i], d[i + 1], d[i + 2]]; return null; })();
        t('ink: Blue recolours the drawn signature', inkPx, [11, 42, 111]);
        ptSignInk('#000000');
        // 2.53.1: Size acts on the selected item, not only the last one placed
        ptEditMode('sig');
        _ptEdMarks = []; _ptEdSel = -1; _ptSignDrawMarks();
        await ptSignPlace(0.3, 0.3); await ptSignPlace(0.7, 0.7);
        _ptEdSelect(0); ptSignResize(40);
        t('size: the slider resizes the selected item', _ptEdMarks.map(m => Math.round(m.fw * 100)), [40, 25]);
        t('size: selecting an item sets the slider to its size', (_ptEdSelect(1), document.getElementById('ptSignSize').value), '25');
        _ptSignDrawMarks();
        t('size: every item has a corner grip', document.querySelectorAll('#ptSignPreview .pt-mark .pt-mark__grip').length, 2);

        HTMLAnchorElement.prototype.click = realClick;
        return T;
    });

    // Real pointer: drag the corner grip of the second item to make it bigger.
    await page.locator('#ptSignPreview').scrollIntoViewIfNeeded();
    const grip = await page.locator('#ptSignPreview .pt-mark[data-i="1"] .pt-mark__grip').boundingBox();
    const before = await page.evaluate(() => _ptEdMarks[1].fw);
    await page.mouse.move(grip.x + grip.width / 2, grip.y + grip.height / 2);
    await page.mouse.down(); await page.mouse.move(grip.x - 60, grip.y + 10, { steps: 5 }); await page.mouse.up();
    const after = await page.evaluate(() => [_ptEdMarks[1].fw, _ptEdSel, _ptEdMarks[1].fx]);
    T.push({ n: 'grip: dragging the corner resizes that item (smaller) and selects it', g: [after[0] < before, after[1]], w: [true, 1], pass: after[0] < before && after[1] === 1 });
    const fx0 = after[2];
    const mk = await page.locator('#ptSignPreview .pt-mark[data-i="1"] img').boundingBox();
    await page.mouse.move(mk.x + 5, mk.y + 5); await page.mouse.down(); await page.mouse.move(mk.x - 40, mk.y + 5, { steps: 4 }); await page.mouse.up();
    const fx1 = await page.evaluate(() => _ptEdMarks[1].fx);
    T.push({ n: 'grip: dragging the item itself still moves it', g: fx1 < fx0, w: true, pass: fx1 < fx0 });

    let pass = 0;
    T.forEach(x => { if (x.pass) pass++; else console.log('FAIL', x.n, '\n  got   :', JSON.stringify(x.g), '\n  wanted:', JSON.stringify(x.w)); });
    if (errors.length) console.log('PAGE ERRORS:', errors);
    console.log(`${pass}/${T.length} lulus`);
    await b.close();
    process.exit(pass === T.length && !errors.length ? 0 : 1);
})();
