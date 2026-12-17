# Third-party files, served from this site

Copied unchanged from the official npm packages, pinned versions. Kept here
instead of a CDN so a compromised or changed CDN file can never run in the
app (2.11.1). To update one, take the file from the new npm package (`npm
pack <name>@<version>`) and bump CACHE_NAME in service-worker.js.

| File | Package |
|---|---|
| chart.umd.js | chart.js@4.4.1 (dist/chart.umd.js) |
| papaparse.min.js | papaparse@5.4.1 |
| xlsx.full.min.js | xlsx@0.20.3 (cdn.sheetjs.com/xlsx-0.20.3/package/dist/xlsx.full.min.js — SheetJS stopped publishing to npm after 0.18.5; sha256 cc015130…6f41), loaded only when importing Excel |
| fontawesome/ | @fortawesome/fontawesome-free@6.5.1 (css/all.min.css, webfonts/*.woff2) |
| pdfjs/ | pdfjs-dist@3.11.174 (legacy/build/pdf.min.js + pdf.worker.min.js), loaded only when a PDF is opened in the Learning Center |
| foliate/ | foliate-js@1.0.1 (view, paginator, fixed-layout, epub, epubcfi, mobi, fb2, comic-book, progress, overlayer, text-walker, search + vendor/zip.js, vendor/fflate.js), loaded only when an EPUB/MOBI is opened. Five local changes, each marked "OT Dashboard": the book iframes are sandboxed without allow-scripts, view.js opens only http(s) links from a book (2.43.0), fixed-layout.js no longer imports the construct-style-sheets polyfill, and paginator.js skips the background, column and after-scroll steps while a section is not loaded (or already closed), and mobi.js gives MOBI sections a doctype (standards mode) |
| pptxgen.bundle.js | pptxgenjs@3.12.0 (dist/pptxgen.bundle.js, includes JSZip), loaded only when a weekly report is downloaded as PowerPoint |
| three/ | three@0.147.0 (build/three.min.js, examples/js/loaders/GLTFLoader.js, examples/js/controls/OrbitControls.js), loaded only when a GLB model is opened in 3D Models (2.44.0) |
| pdf-lib.min.js | @cantoo/pdf-lib@2.11.1 (dist/pdf-lib.min.js; MIT; maintained fork of pdf-lib 1.17.1, same API; sha256 2294a0bb…9ba9), loaded only when PDF Tools makes a file (2.53.0) |
| fonts/ + fonts.css | @fontsource/poppins@5.0.8, @fontsource/open-sans@5.0.28 (Latin) |

Licences are in `licenses/`. Firebase is still loaded from www.gstatic.com,
Google's official host for the Firebase JS SDK without a bundler.
