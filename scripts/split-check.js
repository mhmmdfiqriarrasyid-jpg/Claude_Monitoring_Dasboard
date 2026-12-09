#!/usr/bin/env node
// Guards for script.js being split into several classic scripts (2.51.3).
//
// The app has no build step: index.html loads script.js, the files in js/ and
// the feature files (projects.js, tickets.js…) as plain <script> tags that all
// share one global scope. Splitting a file that way is safe only if:
//
//   1. no two files declare the same top-level name (a second `let`/`const`
//      of the same name is a SyntaxError and the whole later file never runs);
//   2. nothing that runs WHILE a file loads uses a name declared in a file that
//      loads later (inside one file, function declarations are hoisted; across
//      files they are not, so that call becomes a ReferenceError). Code inside
//      DOMContentLoaded handlers, event handlers and other callbacks runs after
//      every script has loaded and is fine;
//   3. no import() with a relative path: in a classic script it resolves against
//      the script's own URL, so './vendor/x.js' from js/part.js means
//      js/vendor/x.js. Anchor it to the page instead:
//      import(new URL('vendor/x.js', document.baseURI).href);
//   4. a move changed nothing: script.js plus its parts in js/, joined in load
//      order, is exactly the script.js it was cut from.
//
// 1 to 3 run in the test suite (tests/split_test.js). 4 is run by hand on the
// commit that moves code:
//
//   node scripts/split-check.js --against <git-ref> [--allow-reorder]
//
// which compares script.js + its js/ parts now with the same at <git-ref>.
const fs = require('fs');
const path = require('path');
const { execFileSync } = require('child_process');
const acorn = require('acorn');

const ROOT = path.join(__dirname, '..');

// Classic scripts of the app, in the order index.html loads them. Vendor
// libraries and the ES module (firebase-init.js) are left out.
function classicScripts(html) {
    return [...html.matchAll(/<script\b([^>]*)>\s*<\/script>/g)]
        .map(m => m[1])
        .filter(a => !/type="module"/.test(a))
        .map(a => ({ src: (a.match(/\bsrc="([^"]+)"/) || [])[1], part: (a.match(/\bdata-part="([^"]+)"/) || [])[1] || '' }))
        .filter(s => s.src && !/^https?:/.test(s.src) && !s.src.startsWith('vendor/'));
}

// Lines that only exist because a file is a part: its first-line label and its
// closing "loaded" marker. Left out when proving a move changed nothing.
const PART_LINE = /^(\/\/ @part .*|__otPartLoaded\('[^']*'\);)$/;
function stripPartLines(text) {
    return text.split('\n').filter(l => !PART_LINE.test(l)).join('\n');
}

// ---- Names ----------------------------------------------------------------

function bindingNames(pattern, out = []) {
    if (!pattern) return out;
    switch (pattern.type) {
        case 'Identifier': out.push(pattern.name); break;
        case 'ObjectPattern': pattern.properties.forEach(p => bindingNames(p.type === 'RestElement' ? p.argument : p.value, out)); break;
        case 'ArrayPattern': pattern.elements.forEach(e => bindingNames(e, out)); break;
        case 'RestElement': bindingNames(pattern.argument, out); break;
        case 'AssignmentPattern': bindingNames(pattern.left, out); break;
    }
    return out;
}

function topLevelDecls(ast) {
    const out = [];
    for (const st of ast.body) {
        if (st.type === 'FunctionDeclaration') out.push({ name: st.id.name, kind: 'function', node: st });
        else if (st.type === 'ClassDeclaration') out.push({ name: st.id.name, kind: 'class', node: st });
        else if (st.type === 'VariableDeclaration') st.declarations.forEach(d => bindingNames(d.id).forEach(name => out.push({ name, kind: st.kind, node: d })));
    }
    return out;
}

// ---- What runs while a file loads -------------------------------------------

const isFn = n => n && (n.type === 'FunctionExpression' || n.type === 'ArrowFunctionExpression');

// Identifiers read by `node` when it is evaluated, without entering function
// bodies (those run later), except functions called on the spot (IIFEs).
// Calls to plain identifiers are returned too, so their bodies can be followed.
function loadTimeRefs(node) {
    const refs = [];     // { name, pos }
    const calls = [];    // names called directly
    const local = new Set();
    (function visit(n, parent, key) {
        if (!n || typeof n.type !== 'string') return;
        switch (n.type) {
            case 'FunctionDeclaration':
            case 'FunctionExpression':
            case 'ArrowFunctionExpression':
                if (!(parent && parent.type === 'CallExpression' && key === 'callee')) return;   // runs later
                n.params.forEach(p => bindingNames(p).forEach(x => local.add(x)));
                visit(n.body, n, 'body');
                return;
            case 'ClassBody':
                n.body.forEach(m => { if (m.type === 'StaticBlock' || (m.static && m.type === 'PropertyDefinition')) visit(m, n, 'body'); });
                return;
            case 'VariableDeclarator':
                bindingNames(n.id).forEach(x => local.add(x));
                visit(n.init, n, 'init');
                return;
            case 'CatchClause':
                bindingNames(n.param).forEach(x => local.add(x));
                visit(n.body, n, 'body');
                return;
            case 'UnaryExpression':
                if (n.operator === 'typeof' && n.argument.type === 'Identifier') return;   // typeof X is a safe check
                break;
            case 'MemberExpression':
                visit(n.object, n, 'object');
                if (n.computed) visit(n.property, n, 'property');
                return;
            case 'Property':
            case 'PropertyDefinition':
            case 'MethodDefinition':
                if (n.computed) visit(n.key, n, 'key');
                visit(n.value, n, 'value');
                return;
            case 'LabeledStatement': visit(n.body, n, 'body'); return;
            case 'BreakStatement': case 'ContinueStatement': return;
            case 'CallExpression':
                if (n.callee.type === 'Identifier') calls.push(n.callee.name);
                break;
            case 'Identifier':
                refs.push({ name: n.name, pos: n.start });
                return;
        }
        for (const k of Object.keys(n)) {
            if (k === 'type' || k === 'start' || k === 'end' || k === 'loc') continue;
            const v = n[k];
            if (Array.isArray(v)) v.forEach(c => visit(c, n, k));
            else if (v && typeof v.type === 'string') visit(v, n, k);
        }
    })(node, null, '');
    return { refs: refs.filter(r => !local.has(r.name)), calls: calls.filter(c => !local.has(c)) };
}

// ---- The checks ---------------------------------------------------------------

function lineOf(text, pos) { return text.slice(0, pos).split('\n').length; }

function analyse(root = ROOT) {
    const html = fs.readFileSync(path.join(root, 'index.html'), 'utf8');
    const files = classicScripts(html).map((s, i) => {
        const text = fs.readFileSync(path.join(root, s.src), 'utf8');
        const ast = acorn.parse(text, { ecmaVersion: 'latest', sourceType: 'script' });
        return { ...s, index: i, text, ast, decls: topLevelDecls(ast) };
    });

    // Where each top-level name is first declared.
    const firstAt = new Map();
    const duplicates = [];
    for (const f of files) {
        for (const d of f.decls) {
            const prev = firstAt.get(d.name);
            if (!prev) firstAt.set(d.name, { file: f, decl: d });
            else if (prev.file !== f) duplicates.push(`${d.name}: ${prev.file.src} (${prev.decl.kind}) dan ${f.src} (${d.kind})`);
        }
    }

    // Load-time references to names that only appear in a later file.
    const tooEarly = new Set();
    const followed = new Set();
    function check(f, node, loadIndex, via) {
        const { refs, calls } = loadTimeRefs(node);
        for (const r of refs) {
            const at = firstAt.get(r.name);
            if (at && at.file.index > loadIndex) {
                tooEarly.add(`${files[loadIndex].src}: ${via ? `${via}() → ` : ''}${r.name} (${f.src}:${lineOf(f.text, r.pos)}) dideklarasikan di ${at.file.src}, yang dimuat belakangan`);
            }
        }
        for (const c of calls) {
            const at = firstAt.get(c);
            if (!at || at.decl.kind !== 'function' || at.file.index > loadIndex) continue;
            const key = `${c}@${loadIndex}`;
            if (followed.has(key)) continue;
            followed.add(key);
            check(at.file, at.decl.node.body, loadIndex, c);
        }
    }
    for (const f of files) {
        for (const st of f.ast.body) {
            if (st.type === 'FunctionDeclaration') continue;     // runs only when called
            check(f, st, f.index, '');
        }
    }
    // import('./x.js') / import('../x.js'): relative to the script, not the page.
    const relativeImports = [];
    for (const f of files) {
        (function walk(n) {
            if (!n || typeof n.type !== 'string') return;
            if (n.type === 'ImportExpression' && n.source.type === 'Literal' && /^\.\.?\//.test(String(n.source.value))) {
                relativeImports.push(`${f.src}:${lineOf(f.text, n.start)} import('${n.source.value}')`);
            }
            for (const k of Object.keys(n)) {
                const v = n[k];
                if (Array.isArray(v)) v.forEach(walk);
                else if (v && typeof v.type === 'string') walk(v);
            }
        })(f.ast);
    }
    return { files, duplicates, tooEarly: [...tooEarly], relativeImports };
}

// script.js + its parts (index.html order), the lines a part adds left out.
// read(file) gives a file's text: from disk by default, or from a git ref.
function joinedParts(root = ROOT, read = f => fs.readFileSync(path.join(root, f), 'utf8')) {
    const srcs = classicScripts(read('index.html')).filter(s => s.src === 'script.js' || s.part).map(s => s.src);
    return srcs.map(src => stripPartLines(read(src))).join('');
}

// Same blocks (cut at every `// =====` banner line), in any order: proves a
// move that changed only the order of whole sections left the code as it was.
function sameBlocks(a, b) {
    const blocks = t => t.split(/^(?=\/\/ ={10,}$)/m).sort();
    const x = blocks(a), y = blocks(b);
    return x.length === y.length && x.every((v, i) => v === y[i]);
}

module.exports = { classicScripts, analyse, joinedParts, stripPartLines, loadTimeRefs, sameBlocks };

if (require.main === module) {
    const i = process.argv.indexOf('--against');
    if (i > 0) {
        const ref = process.argv[i + 1];
        const before = joinedParts(ROOT, f => execFileSync('git', ['show', `${ref}:${f}`], { cwd: ROOT, encoding: 'utf8', maxBuffer: 64 << 20 }));
        const now = joinedParts();
        if (before === now) console.log(`OK  script.js + bagian di js/ identik dengan isinya di ${ref}`);
        else if (process.argv.includes('--allow-reorder') && sameBlocks(before, now)) {
            console.log(`OK  isi identik dengan ${ref}; hanya urutan bagian (blok // =====) yang berubah`);
        } else {
            const a = before.split('\n'), b = now.split('\n');
            let n = 0; while (n < a.length && a[n] === b[n]) n++;
            console.log(`BEDA  mulai baris ${n + 1} (gabungan):\n  dulu: ${a[n]}\n  kini: ${b[n]}`);
            process.exitCode = 1;
        }
    }
    const r = analyse();
    console.log(`${r.files.length} file: ${r.files.map(f => f.src).join(', ')}`);
    console.log(r.duplicates.length ? `Nama ganda:\n  ${r.duplicates.join('\n  ')}` : 'Nama ganda: tidak ada');
    console.log(r.tooEarly.length ? `Dipakai sebelum dimuat:\n  ${r.tooEarly.join('\n  ')}` : 'Dipakai sebelum dimuat: tidak ada');
    console.log(r.relativeImports.length ? `import() relatif (pakai document.baseURI):\n  ${r.relativeImports.join('\n  ')}` : 'import() relatif: tidak ada');
    if (r.duplicates.length || r.tooEarly.length || r.relativeImports.length) process.exitCode = 1;
}
