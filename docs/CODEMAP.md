# Peta kode — OT Dashboard

Untuk menemukan file yang tepat **tanpa menjelajah ulang**. Baca ini dulu sebelum mengubah kode.
Nomor baris di script.js hanya perkiraan (per 2.51.13) dan bergeser; cari judul bagiannya
(`// ---- Judul ----` atau blok `// ====`) dengan grep.

**Wajib diperbarui** setiap ada file/modul baru, file dipindah/dihapus, potongan script.js pindah ke
`js/`, atau koleksi Firestore / path Storage / kunci localStorage baru. `tests/split_test.js` gagal
kalau ada script di `index.html` yang tidak disebut di sini.

---

## 1. Urutan muat (index.html, akhir `<body>`)

1. `vendor/chart.umd.js`, `vendor/papaparse.min.js` (di `<head>`)
2. `js/version.js` — `APP_VERSION` + penanda bagian termuat (`__otPartLoaded`)
3. `script.js` — inti
4. `js/*.js` (classic script, `data-part`, satu scope global) dalam urutan:
   units-edit, implements, coa, radio, radio-charts, damage-log, damage-photos, unit-profile, license-stock, team, shifts,
   team-members, work-logs, report-calendar, leave, warehouse, learning, purchase, devices, vehicles,
   stock, decisions, recap, inspections, data-quality, master-lists, datacheck, paddocks,
   license-plan, offline-queue, pending-edits, pdf-tools, **boot** (harus terakhir dari parts)
5. `projects.js`, `tickets.js`, `bast.js`, `functions/dailyCore.js`, `weeklyreport.js`,
   `calendar.js`, `models3d.js`, `tables.js`
6. `firebase-init.js` (`type="module"`, paling akhir) → mengisi `window.cloud`

Lainnya: `models3d-viewer.js` (di-`import()` oleh models3d.js), `models3d-frame.html`,
`service-worker.js` (PWA; `CORE` + `NETWORK_FIRST_PATHS` harus memuat setiap script app),
`style.css` (semua gaya, satu file), `manifest.webmanifest`.

## 2. Fitur → file

| Fitur / halaman (`data-view`) | File utama | Catatan |
|---|---|---|
| Dashboard (`dashboard`): KPI, chart, alert lisensi, sugarcane knowledge, statistik kerusakan | script.js "DASHBOARD RENDERING" (~4753–6190) | fakta tebu: `data/agri-facts.json` + koleksi `agriFacts` |
| Fleet units (`editUnits`): tabel unit, inline edit, bulk edit, import CSV, column views | `js/units-edit.js` | grup unit (Pertanian/Alat Berat): script.js "UNIT GROUPS" (~428) |
| Profil unit + cari unit global | `js/unit-profile.js` | |
| Implements (`implements`): kolom Group › Implement › detail (2.55.0), Actual per PT | `js/implements.js` | gaya kolom dipakai bersama halaman COA (`.coa-col`, `.coa-picks`) |
| COA (`coa`): master kode 9 digit, impor Excel, riwayat revisi; pilihan COA di form Implements | `js/coa.js` | revisi hanya Super Admin; kolom implement tetap `chartOfAccounts` (teks lama = "old format", tidak dikonversi) |
| Kerusakan / damage (`damage`) + foto before/after | `js/damage-log.js`, `js/damage-photos.js` (termasuk ekspor ZIP) | |
| Stok lisensi (`licenseStock`) | `js/license-stock.js` | rencana beli: `js/license-plan.js` |
| Tim (`team`): anggota, shift, log kerja harian, kalender laporan, izin/sakit | `js/team.js`, `js/team-members.js`, `js/shifts.js`, `js/work-logs.js`, `js/report-calendar.js`, `js/leave.js` | |
| Daily Report (input = work logs; tampilan harian) | `js/work-logs.js` (input), `weeklyreport.js` (`renderDailyReportView`), `functions/dailyCore.js` (angka & slide, dipakai browser **dan** server) | kirim email: `functions/dailySend.js`, `dailyDeck.js` |
| Weekly Report (`weeklyReport`) | `weeklyreport.js` | Sabtu–Jumat; versi tim & manajemen |
| Leader / Periksa data (`leader`) | `js/datacheck.js` (`renderLeaderView`), `js/decisions.js` (kotak keputusan), `js/recap.js`, `js/data-quality.js` | |
| Gudang (`warehouse`): device ber-serial + stok jumlah | `js/warehouse.js`, `js/devices.js`, `js/stock.js` | kendaraan & BBM: `js/vehicles.js` |
| BAST (`bast`) + PDF BAST & surat pengembalian | `bast.js` | PDF = `window.print()` dengan `body.bast-printing`; layout di `bastPageHtml()` / `returnLetterHtml()`, gaya `.bast-*` di style.css; template impor `templates/Format_Import_BAST.xlsx` |
| Purchase request (`purchase`) | `js/purchase.js` | |
| Inspeksi alat berat (`inspection`) | `js/inspections.js` | |
| Learning Center (`learning`) | `js/learning.js` | viewer PDF: `vendor/pdfjs`, EPUB: `vendor/foliate` |
| Projects & Jobs (`projects`) | `projects.js` | jobs = koleksi `otJobs`; edit project & ticket disimpan sebagai selisih lewat `js/pending-edits.js` |
| Tickets (`tickets`) | `tickets.js` | notifikasi: `functions/ticketNotices.js` |
| Kalender (`calendar`) | `calendar.js` | tidak menyimpan apa pun, hanya membaca |
| PDF Tools (`tools`): merge & rotate, compress, edit & sign — all in the browser, nothing uploaded or stored | `js/pdf-tools.js` | pdf-lib (`vendor/pdf-lib.min.js`, lazy) writes, PDF.js (`loadPdfJs`, js/learning.js) draws; open to every active account; only `exportLog` entries (area `PDF Tools - …`) |
| Radio Traffic, dulu "Trafik Radio HT" (`radio`, 2.56.0, teks Indonesia): upload CSV panggilan, grafik per jam/harian, heatmap, peringkat Talk Group, tindak lanjut darurat, dispatcher. Tab Summary / Details / Emergency, grafik Talk Group Traffic dan Repeater Traffic (Hourly–Monthly), repeater per Talk Group, pilihan Calls / Duration, "Lama pemakaian per jam" di Details (`radio-charts`, 2.58.0–2.59.0) | `js/radio.js`, `js/radio-charts.js` | semua akun aktif membaca; upload, status darurat dan ID hanya owner; dibaca saat halaman dibuka, bukan saat login |
| 3D Models | `models3d.js`, `models3d-viewer.js` (three.js di `vendor/three`) | |
| Users & roles (`users`) | script.js "USER MANAGEMENT" (~8710), "PER-USER ACCESS" (~8397) | |
| Master lists (Site/Brand/Company), paddock | `js/master-lists.js`, `js/paddocks.js` | |
| Tabel panjang tanpa scroll ganda | `tables.js` | |

## 3. Lapisan inti (masih di script.js)

| Bagian | Perkiraan baris |
|---|---|
| State global, kunci localStorage, error log | 1–425 |
| Init, form guard, tombol Back Android, menu ponsel, install PWA | 795–1955 |
| Navigasi (`navigateTo`), sidebar | ~1956 |
| LOCAL STORAGE, INDEXEDDB attachment | ~2262, ~2323 |
| OFFLINE-SAFE WRITES (`cloudWrite`) | ~2791 |
| AUDIT LOG, PHANTOM HISTORY | ~3023, ~3376 |
| BACKUP & RESTORE (`BACKUP_PARTS` = daftar koleksi yang dibackup) | ~3600 |
| Change alert, downtime, data processing | ~4339–4752 |
| Filter, export, chart utils | ~6193–6357 |
| CLOUD SYNC (subscribe semua koleksi) | ~6358 |
| User categories, damage components | ~6658, ~6838 |
| AUTH & role gating, satu sesi per akun, sesi harian | ~7302–8396 |
| CLOUD-READY HOOK | ~9584 |

Fase 5 (Units/Implements/Damage/Profile/License stock) sudah pindah ke `js/` di 2.51.12 (PR 17).
Fase 6 (auth/roles) sengaja tidak dijalankan kecuali Rasyid memutuskan lain. Setelah sebuah bagian
pindah ke `js/`, pindahkan barisnya dari tabel ini ke tabel §2.

## 4. Firebase

- **Jembatan**: `firebase-init.js` → `window.cloud.*` (save/subscribe/delete per koleksi). Konstanta
  nama koleksi ada di blok `const *_COL = …` (~baris 742). Tulis dari UI lewat `cloudWrite()` (script.js).
- **Koleksi Firestore**: `units`, `implements`, `damageRecords`, `licenseStock`, `licenseRequirements`,
  `users`, `roles`, `history`, `userCategories`, `masterLists`, `coaRevisions` (2.54.0, append-only: id = nomor revisi, isi = daftar lengkap), `paddocks`, `damageComponents`,
  `radioDays` (2.56.0: id = tanggal, panggilan dipadatkan dengan referensi c1, c2 …), `radioContacts/names` (referensi → nama; `rp`/`sl` = repeater dan slot Talk Group, 2.58.0), `radioIds/ids` (referensi → ID asli, **hanya owner**), `radioFollowups` (status + catatan panggilan darurat),
  `devices`, `stockItems`, `vehicles`, `fuelLogs`, `bast` (+ `bastKeys`, `bastSeq`), `purchaseRequests`,
  `learningItems`, `learningFiles`, `learningViews`, `projects`, `otJobs`, `tickets`, `ticketStaff`,
  `teamMembers`, `shifts`, `workLogs`, `leaveRequests`, `inspectionPlans`, `inspections`, `agriFacts`,
  `settings/agri`, `clientErrors`, `exportLog` (2.52.0, append-only: siapa mengekspor apa), `pushTokens`,
  `mailState`, `mailLog`.
- **Koleksi foto (tidak pernah di-subscribe, ambil per dokumen)**: `damagePhotos` (`<id>` = before,
  `<id>__after`), `workLogPhotos`, `inspectionPhotos`, `purchasePhotos`, `projectPhotos`,
  `ticketPhotos`, `warehousePhotos`, `fuelPhotos`. Isinya `sp:<path>` ke Storage (atau base64 inline
  kalau offline). Lapisan: `_savePhotoDoc` / `_getPhotoDoc` di firebase-init.js.
- **Cloud Storage** (`storage.rules`): `photos/<koleksi>/<record>/<file>` (+ thumbnail `<file>_t`),
  `learning/`, `projectFiles/`, `models3d/`, `archives/history/`, `backups/`, `b/`.
- **Aturan keamanan**: `firestore.rules`, `storage.rules`; dideploy Rasyid via CLI
  (`node scripts/rules-diff.js`). Tes: `tests/rules_test.js`, `storage_rules_test.js`, `bast_rules_test.js`.
- **Cloud Functions** (`functions/`, Blaze, dideploy Rasyid): `index.js` (notificationTick,
  dailyMaintenance, sendLicenseAlert, sendNotificationNow, serverBackups, deleteSignInAccount),
  `backup.js`, `housekeeping.js`, `thumbs.js`, `schedule.js`, `pushNotices.js`, `teamNotices.js`,
  `ticketNotices.js`, `licenseReport.js`, `monthlyReport.js`, `dailyCore.js`/`dailyDeck.js`/`dailySend.js`.

## 5. localStorage (per browser — jangan jadikan penanda migrasi)

Kunci di awal script.js (~254–300): `tractorUnits`, `tractorImplements`, `tractorDamageRecords`,
`tractorLicenseStock`, `tractorPendingChanges`, `tractorAuditLog`, `tractorUnits_autobackup`, dll.
Sesi: `tractorSessionStart`, `tractorSessionId`, `tractorDeviceScope`. UI: `otNavFolded`, `ot.dashTab`,
`unitsColView`, `editTableCompact`, `rcCollapsed`, `ot.calOff`, `ot.wrSnap.*`. BAST: `otBastLastParties`.
Edit yang belum terkirim (ticket, project, job, purchase request, paddock, jadwal inspeksi, dan approval): `ot.pendingEdits` (`js/pending-edits.js`).
Firebase: `ot_firestore_long_polling`, `ot_push_token`. Attachment besar: IndexedDB (script.js ~2322).

## 6. Tes, deploy, alat

- `npm test` → `tests/run.js` (daftar `SUITES`); suite baru harus ditambahkan ke sana.
- `scripts/split-check.js` (aturan parts), `scripts/rules-diff.js`, `scripts/build-site.sh` (isi situs Pages/Firebase Hosting: allowlist `SITE_PATHS`, dicek `tests/site_build_test.js`).
- `.github/workflows/tests.yml`: job `browser` + `rules` lulus → `deploy` ke GitHub Pages (~6–8 menit).
- Versi: `APP_VERSION` (`js/version.js`) + `CACHE_NAME` (`service-worker.js`) naik bersama.
- Fakta tebu harian: `data/agri-facts.json` (lihat CLAUDE.md).
- Backlog: `docs/BACKLOG.md`. Agen Claude: `.claude/agents/`, skill: `.claude/skills/`.
