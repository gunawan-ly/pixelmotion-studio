// AbsentMotion GPU worker generik Luminar.
// Jalan di mesin Linux x86_64 ber-GPU mana pun (Kaggle, Lightning, VPS GPU,
// mesin sendiri): claim job target eksklusif "gpu-absent" dari antrean VPS,
// unduh arsip preset, ganti slot foto/video, ganti teks, pasang audio
// kiriman, ekspor utuh AbsentMotion, unggah hasil ke loket bot, complete.
//
// Env wajib: QUEUE_URL, QUEUE_SECRET_WORKER (nilai secret peran
// worker-gpu), ABSENT_HOME (folder AbsentMotion hasil ekstrak
// tar.gz, berisi lib/app/*.jar).
// Worker tidak memegang token bot utama (audit 17 Des 2026
// temuan 14): media diunduh dan hasil diunggah lewat URL bertanda
// loket bot, bot yang mengirim hasil final ke pengguna.
// Env opsional: WORKER_ID (default gpu-absent-1),
// WORKER_LABEL (default "Worker GPU"),
// JAVA_BIN, POLL_SECONDS (default 10), MAX_RUNTIME_MINUTES (default 0 =
// tanpa batas; Kaggle pakai di bawah batas sesi), IDLE_EXIT_MINUTES
// (default 0 = polling terus; isi supaya kuota GPU tidak habis menunggu),
// RESULT_MODE=loket|queue-only (telegram diterima sebagai alias loket), DATA_DIR, EXPORT_QUALITY
// (faktor kualitas ekspor AbsentMotion 0,1-1,0, default 0,8; 1,0
// menghasilkan bitrate sangat besar, terukur 36,56 Mbps di 1080p60).
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import zlib from 'node:zlib';
import { execFile, spawn } from 'node:child_process';
import { promisify } from 'node:util';
const execFileP = promisify(execFile);

const QUEUE = (process.env.QUEUE_URL || '').replace(/\/$/, '');
const SECRET = process.env.QUEUE_SECRET_WORKER;
const WORKER_ID = process.env.WORKER_ID || 'gpu-absent-1';
const LABEL = process.env.WORKER_LABEL || 'Worker GPU';
const ABSENT_HOME = process.env.ABSENT_HOME;
const JAVA = process.env.JAVA_BIN || 'java';
const RESULT_MODE = process.env.RESULT_MODE === 'queue-only' ? 'queue-only' : 'loket';
const POLL_MS = Math.max(2, Number(process.env.POLL_SECONDS) || 10) * 1000;
const MAX_RUNTIME_MS = (Number(process.env.MAX_RUNTIME_MINUTES) || 0) * 60_000;
const IDLE_EXIT_MS = (Number(process.env.IDLE_EXIT_MINUTES) || 0) * 60_000;
const DATA = path.resolve(process.env.DATA_DIR || 'data');
const sleep = ms => new Promise(r => setTimeout(r, ms));

// === TAHAP2-MULAI ===
// Blok Tahap 2 worker, identik di worker CPU dan GPU: unduhan
// streaming berbatas ukuran, ekstrak tar preset tersaring, hash
// berkas, dan retensi font hash. Tanpa dependensi baru, hanya
// modul bawaan Node (fs, path, crypto, zlib).
const MB_BYTES = 1048576;
// Batas unduhan per jenis. Media dan audio kiriman user dibatasi
// bot 20 MB saat masuk, batas worker diberi ruang di atasnya tapi
// tetap tegas supaya URL loket yang salah atau berkas raksasa
// tidak memenuhi RAM/disk mesin render. Arsip preset sejalan
// batas total hasil ekstrak tar di bawah.
const BATAS_UNDUH_BYTES = {
  media: 64 * MB_BYTES,
  audio: 32 * MB_BYTES,
  arsip: 512 * MB_BYTES,
  hasil: 1024 * MB_BYTES,
};
const BATAS_TAR = { entri: 2000, totalBytes: 512 * MB_BYTES, header: 10000 };

function galatBatasUkuran(pesan) {
  const err = new Error(pesan);
  err.batasUkuran = true;
  return err;
}

function catatDegradasi(daftar, item) {
  const bersih = { jenis: String(item.jenis || 'degradasi') };
  if (item.nama != null) bersih.nama = String(item.nama).slice(0, 200);
  if (item.pesan != null) bersih.pesan = String(item.pesan).slice(0, 200);
  daftar.push(bersih);
  console.log('degradasi', JSON.stringify(bersih));
  return bersih;
}

// Unduh streaming ke berkas, tidak pernah menampung seluruh isi
// di RAM. Melewati batas (content-length maupun isi nyata saat
// streaming) langsung gagal dengan pesan jelas dan berkas
// sebagian dibuang. Mengembalikan ukuran dan sha256 isi.
async function unduhStreaming(url, dest, opsi = {}) {
  const jenis = opsi.jenis || 'media';
  const batasBytes = opsi.batasBytes || BATAS_UNDUH_BYTES[jenis];
  if (!batasBytes) throw new Error(`jenis unduhan tidak dikenal: ${jenis}`);
  const label = opsi.label || jenis;
  const res = await fetch(url, { signal: AbortSignal.timeout(opsi.timeoutMs || 120_000) });
  if (!res.ok) throw new Error(`unduh ${label} gagal: HTTP ${res.status}`);
  const dinyatakan = Number(res.headers.get('content-length'));
  if (Number.isFinite(dinyatakan) && dinyatakan > batasBytes) {
    try { await res.body?.cancel(); } catch {}
    throw galatBatasUkuran(
      `unduhan ${label} ${(dinyatakan / MB_BYTES).toFixed(1)} MB melewati batas ${(batasBytes / MB_BYTES).toFixed(0)} MB`);
  }
  if (!res.body) throw new Error(`unduh ${label} gagal: badan respons kosong`);
  const sementara = `${dest}.unduh-${process.pid}-${crypto.randomBytes(4).toString('hex')}`;
  const hash = crypto.createHash('sha256');
  let sizeBytes = 0;
  const ws = fs.createWriteStream(sementara, { flags: 'wx' });
  // Error tulis (disk penuh, folder hilang) wajib tertangkap di
  // sini; tanpa pendengar, event error WriteStream menjatuhkan
  // seluruh proses worker.
  let galatTulis = null;
  ws.on('error', (err) => { galatTulis = err; });
  try {
    for await (const potong of res.body) {
      const buf = Buffer.isBuffer(potong) ? potong : Buffer.from(potong);
      sizeBytes += buf.length;
      if (sizeBytes > batasBytes) {
        throw galatBatasUkuran(
          `unduhan ${label} melewati batas ${(batasBytes / MB_BYTES).toFixed(0)} MB saat streaming`);
      }
      hash.update(buf);
      if (!ws.write(buf)) {
        await new Promise(r => { ws.once('drain', r); ws.once('error', r); });
      }
      if (galatTulis) throw galatTulis;
    }
    await new Promise((resolve) => { ws.end(resolve); });
    if (galatTulis) throw galatTulis;
    fs.renameSync(sementara, dest);
  } catch (err) {
    ws.destroy();
    fs.rmSync(sementara, { force: true });
    throw err;
  }
  return { sizeBytes, sha256: hash.digest('hex') };
}

async function sha256Berkas(berkas) {
  const hash = crypto.createHash('sha256');
  for await (const potong of fs.createReadStream(berkas)) hash.update(potong);
  return hash.digest('hex');
}

// Saring satu path entri tar. Menolak path absolut, drive letter
// bertitik dua, backslash, dan komponen .. supaya hasil ekstrak
// tidak pernah keluar folder tujuan. Mengembalikan komponen
// bersih tanpa '.' dan segmen kosong.
function saringPathTar(namaMentah) {
  const nama = String(namaMentah ?? '');
  if (!nama || nama.includes('\0')) throw new Error('entri tar tanpa nama sah');
  if (nama.startsWith('/') || nama.startsWith('\\')) {
    throw new Error(`entri tar path absolut ditolak: ${nama.slice(0, 120)}`);
  }
  if (/^[A-Za-z]:/.test(nama)) {
    throw new Error(`entri tar drive letter ditolak: ${nama.slice(0, 120)}`);
  }
  if (nama.includes('\\')) {
    throw new Error(`entri tar backslash ditolak: ${nama.slice(0, 120)}`);
  }
  const komponen = [];
  for (const segmen of nama.split('/')) {
    if (segmen === '' || segmen === '.') continue;
    if (segmen === '..') {
      throw new Error(`entri tar komponen .. ditolak: ${nama.slice(0, 120)}`);
    }
    komponen.push(segmen);
  }
  if (!komponen.length) throw new Error(`entri tar path kosong ditolak: ${nama.slice(0, 120)}`);
  return komponen;
}

function bacaTeksTar(blok, mulai, panjang) {
  const mentah = blok.subarray(mulai, mulai + panjang);
  const akhir = mentah.indexOf(0);
  return mentah.subarray(0, akhir === -1 ? panjang : akhir).toString('utf8');
}

function bacaUkuranTar(blok) {
  const mentah = blok.subarray(124, 136);
  if (mentah[0] & 0x80) {
    // Ukuran base-256 gaya GNU untuk berkas sangat besar.
    let nilai = 0n;
    mentah.forEach((byte, i) => { nilai = (nilai << 8n) | BigInt(i === 0 ? byte & 0x7f : byte); });
    if (nilai > BigInt(Number.MAX_SAFE_INTEGER)) throw new Error('entri tar ukuran tidak masuk akal');
    return Number(nilai);
  }
  const teks = mentah.toString('ascii').replace(/\0.*$/, '').trim();
  if (!/^[0-7]+$/.test(teks)) throw new Error('entri tar ukuran rusak');
  return parseInt(teks, 8);
}

function cekChecksumTar(blok) {
  const teks = blok.subarray(148, 156).toString('ascii').replace(/\0.*$/, '').trim();
  if (!/^[0-7]+$/.test(teks)) throw new Error('header tar checksum rusak');
  const dinyatakan = parseInt(teks, 8);
  let takBertanda = 0;
  let bertanda = 0;
  for (let i = 0; i < 512; i++) {
    const byte = i >= 148 && i < 156 ? 0x20 : blok[i];
    takBertanda += byte;
    bertanda += byte > 127 ? byte - 256 : byte;
  }
  if (dinyatakan !== takBertanda && dinyatakan !== bertanda) {
    throw new Error('header tar checksum tidak cocok, arsip rusak');
  }
}

// Ekstrak tar.gz preset secara manual dan streaming. Hanya
// berkas reguler dan folder yang ditulis, mode tar diabaikan.
// Symlink, hardlink, device, fifo, sparse, dan tipe lain
// ditolak. Jumlah entri dan total ukuran hasil ekstrak dibatasi
// sebelum isi ditulis, jadi arsip jahat atau zip-bomb berhenti
// di header, bukan sesudah disk penuh.
async function ekstrakTarGzAman(tgz, dest, opsi = {}) {
  const batasEntri = opsi.batasEntri || BATAS_TAR.entri;
  const batasTotal = opsi.batasTotalBytes || BATAS_TAR.totalBytes;
  const batasHeader = opsi.batasHeader || BATAS_TAR.header;
  fs.mkdirSync(dest, { recursive: true });
  if (fs.lstatSync(dest).isSymbolicLink()) throw new Error('folder tujuan ekstrak adalah symlink');
  const akar = path.resolve(dest);
  let jumlahEntri = 0;
  let jumlahHeader = 0;
  let totalBytes = 0;
  const sudahAda = new Set();
  let namaPanjang = null;
  let pathPax = null;
  let sisa = Buffer.alloc(0);
  let aktif = null;

  const siapkanFolder = (komponen) => {
    let kini = akar;
    for (const segmen of komponen) {
      kini = path.join(kini, segmen);
      let st = null;
      try { st = fs.lstatSync(kini); } catch {}
      if (st) {
        if (st.isSymbolicLink() || !st.isDirectory()) {
          throw new Error(`jalur ekstrak terhalang bukan folder: ${komponen.join('/')}`);
        }
      } else {
        fs.mkdirSync(kini, { mode: 0o755 });
      }
    }
    return kini;
  };

  const mulaiEntri = (blok) => {
    jumlahHeader++;
    if (jumlahHeader > batasHeader) {
      throw galatBatasUkuran(`arsip tar melewati batas ${batasHeader} header`);
    }
    cekChecksumTar(blok);
    const tipe = String.fromCharCode(blok[156] || 0x30);
    const ukuran = bacaUkuranTar(blok);
    let nama = bacaTeksTar(blok, 0, 100);
    const prefix = bacaTeksTar(blok, 345, 155);
    if (prefix) nama = `${prefix}/${nama}`;
    if (namaPanjang != null) { nama = namaPanjang; namaPanjang = null; }
    if (pathPax != null) { nama = pathPax; pathPax = null; }
    const data = { tipe, ukuran, tersisa: ukuran,
      bantalan: (512 - (ukuran % 512)) % 512, ws: null, kumpul: null, nama };
    if (tipe === 'L' || tipe === 'x' || tipe === 'g') {
      if (ukuran > MB_BYTES) throw new Error('header tar panjang/pax terlalu besar');
      data.kumpul = [];
      return data;
    }
    if (tipe === '1') throw new Error(`entri tar hardlink ditolak: ${nama.slice(0, 120)}`);
    if (tipe === '2') throw new Error(`entri tar symlink ditolak: ${nama.slice(0, 120)}`);
    if (tipe !== '0' && tipe !== '\0' && tipe !== '5') {
      throw new Error(`entri tar tipe ${JSON.stringify(tipe)} ditolak: ${nama.slice(0, 120)}`);
    }
    const komponen = saringPathTar(nama);
    jumlahEntri++;
    if (jumlahEntri > batasEntri) {
      throw galatBatasUkuran(`arsip tar melewati batas ${batasEntri} entri`);
    }
    const kunci = komponen.join('/');
    if (tipe === '5') {
      siapkanFolder(komponen);
      sudahAda.add(kunci);
      return data;
    }
    totalBytes += ukuran;
    if (totalBytes > batasTotal) {
      throw galatBatasUkuran(
        `total hasil ekstrak tar melewati batas ${(batasTotal / MB_BYTES).toFixed(0)} MB`);
    }
    if (sudahAda.has(kunci)) throw new Error(`entri tar duplikat ditolak: ${kunci.slice(0, 120)}`);
    sudahAda.add(kunci);
    siapkanFolder(komponen.slice(0, -1));
    const target = path.resolve(akar, ...komponen);
    if (target !== akar && !target.startsWith(akar + path.sep)) {
      throw new Error(`entri tar keluar folder tujuan: ${nama.slice(0, 120)}`);
    }
    let st = null;
    try { st = fs.lstatSync(target); } catch {}
    if (st) throw new Error(`entri tar menimpa berkas yang sudah ada ditolak: ${kunci.slice(0, 120)}`);
    data.ws = fs.createWriteStream(target, { flags: 'wx', mode: 0o644 });
    data.galatTulis = null;
    data.ws.on('error', (err) => { data.galatTulis = err; });
    return data;
  };

  const selesaiEntri = async (data) => {
    if (data.ws) {
      await new Promise((resolve) => { data.ws.end(resolve); });
      if (data.galatTulis) throw data.galatTulis;
    }
    if (data.kumpul) {
      const isi = Buffer.concat(data.kumpul);
      if (data.tipe === 'L') {
        namaPanjang = isi.toString('utf8').replace(/\0.*$/, '');
      } else if (data.tipe === 'x') {
        // Rekaman pax: "<panjang> kunci=nilai\n" berurutan.
        let pos = 0;
        const teks = isi.toString('utf8');
        while (pos < teks.length) {
          const spasi = teks.indexOf(' ', pos);
          if (spasi === -1) break;
          const panjang = Number(teks.slice(pos, spasi));
          if (!Number.isInteger(panjang) || panjang <= 0) break;
          const rekaman = teks.slice(spasi + 1, pos + panjang - 1);
          const sama = rekaman.indexOf('=');
          if (sama > 0) {
            const kunci = rekaman.slice(0, sama);
            const nilai = rekaman.slice(sama + 1);
            if (kunci.startsWith('GNU.sparse')) {
              throw new Error('entri tar sparse ditolak');
            }
            if (kunci === 'path') pathPax = nilai;
            if (kunci === 'linkpath') throw new Error('entri tar link pax ditolak');
          }
          pos += panjang;
        }
      }
    }
  };

  const sumber = fs.createReadStream(tgz).pipe(zlib.createGunzip());
  try {
    for await (const potong of sumber) {
      sisa = sisa.length ? Buffer.concat([sisa, potong]) : potong;
      for (;;) {
        if (aktif) {
          if (aktif.tersisa > 0) {
            if (!sisa.length) break;
            const ambil = Math.min(aktif.tersisa, sisa.length);
            const bagian = sisa.subarray(0, ambil);
            sisa = sisa.subarray(ambil);
            aktif.tersisa -= ambil;
            if (aktif.ws) {
              if (!aktif.ws.write(bagian)) {
                await new Promise(r => { aktif.ws.once('drain', r); aktif.ws.once('error', r); });
              }
              if (aktif.galatTulis) throw aktif.galatTulis;
            } else if (aktif.kumpul) {
              aktif.kumpul.push(Buffer.from(bagian));
            }
            continue;
          }
          if (aktif.bantalan > 0) {
            if (!sisa.length) break;
            const ambil = Math.min(aktif.bantalan, sisa.length);
            sisa = sisa.subarray(ambil);
            aktif.bantalan -= ambil;
            continue;
          }
          const beres = aktif;
          aktif = null;
          await selesaiEntri(beres);
          continue;
        }
        if (sisa.length < 512) break;
        const blok = sisa.subarray(0, 512);
        sisa = sisa.subarray(512);
        if (blok.every(b => b === 0)) continue;
        aktif = mulaiEntri(blok);
      }
    }
  } catch (err) {
    if (aktif?.ws) aktif.ws.destroy();
    throw err;
  }
  if (aktif && (aktif.tersisa > 0 || aktif.bantalan > 0)) {
    if (aktif.ws) aktif.ws.destroy();
    throw new Error('arsip tar terpotong di tengah entri');
  }
  if (aktif) await selesaiEntri(aktif);
  if (sisa.length && !sisa.every(b => b === 0)) {
    throw new Error('arsip tar terpotong di header terakhir');
  }
  return { entri: jumlahEntri, totalBytes };
}

// Retensi folder font: hanya berkas pola nama kita sendiri
// (lumina-<sha256>.ttf/otf) yang umurnya lewat batas yang
// dihapus. Berkas lain, termasuk symlink berpola sama, tidak
// disentuh.
function bersihFontHash(folder, opsi = {}) {
  const umurMs = opsi.umurMs ?? 7 * 24 * 3600_000;
  const sekarang = opsi.sekarang ?? Date.now();
  const pola = opsi.pola || /^lumina-[a-f0-9]{64}\.(ttf|otf)$/i;
  let terhapus = 0;
  let daftar = [];
  try { daftar = fs.readdirSync(folder); } catch { return 0; }
  for (const nama of daftar) {
    if (!pola.test(nama)) continue;
    const berkas = path.join(folder, nama);
    try {
      const st = fs.lstatSync(berkas);
      if (!st.isFile() || st.isSymbolicLink()) continue;
      if (sekarang - st.mtimeMs > umurMs) {
        fs.rmSync(berkas, { force: true });
        terhapus++;
      }
    } catch {}
  }
  return terhapus;
}
// === TAHAP2-SELESAI ===


// Ukur disk Vast per job (16 Des 2026, permintaan Awan hemat):
// sampel filesystem sebelum unduh, puncak tiap 2 detik selama job,
// dan sesudah hasil jadi. Ukuran folder job, arsip, slot, hasil,
// AbsentMotion, sisa folder worker, cache root, dan /tmp ikut dicatat
// supaya disk sewa minimum dihitung dari puncak nyata + ruang aman,
// bukan tebakan. Pengukuran tidak boleh menggagalkan render.
function ukuranFolder(akar, lewati = new Set()) {
  let total = 0;
  const jalan = (d) => {
    let entri;
    try { entri = fs.readdirSync(d, { withFileTypes: true }); } catch { return; }
    for (const e of entri) {
      if (lewati.has(e.name)) continue;
      const f = path.join(d, e.name);
      try {
        if (e.isDirectory()) jalan(f);
        else if (e.isFile()) total += fs.statSync(f).size;
      } catch {}
    }
  };
  try { if (fs.existsSync(akar)) jalan(akar); } catch {}
  return total;
}
let ukuranAbsentCache = null;
function mulaiUkurDisk(job, dir) {
  const mulai = Date.now();
  const sampel = () => {
    try {
      const st = fs.statfsSync(fs.existsSync(DATA) ? DATA : process.cwd());
      const totalBytes = Number(st.blocks) * Number(st.bsize);
      const freeBytes = Number(st.bavail) * Number(st.bsize);
      return { totalBytes, freeBytes, usedBytes: totalBytes - freeBytes };
    } catch { return null; }
  };
  const awal = sampel();
  let puncak = awal;
  let sampelCount = awal ? 1 : 0;
  let jobDirPuncakBytes = 0;
  let putaran = 0;
  const timer = setInterval(() => {
    const x = sampel();
    if (x) {
      sampelCount++;
      if (!puncak || x.usedBytes > puncak.usedBytes) puncak = x;
    }
    if (++putaran % 3 === 0) {
      jobDirPuncakBytes = Math.max(jobDirPuncakBytes, ukuranFolder(dir));
    }
  }, 2000);
  timer.unref?.();
  const ukur = {
    archiveBytes: 0, slotBytes: 0, outputBytes: 0,
    jobDirSebelumExportBytes: 0,
    tandaiSebelumExport() {
      this.jobDirSebelumExportBytes = ukuranFolder(dir);
      jobDirPuncakBytes = Math.max(jobDirPuncakBytes, this.jobDirSebelumExportBytes);
      const x = sampel();
      if (x && (!puncak || x.usedBytes > puncak.usedBytes)) puncak = x;
    },
    selesai() {
      if (this._selesai) return this._selesai;
      clearInterval(timer);
      const akhir = sampel();
      if (akhir && (!puncak || akhir.usedBytes > puncak.usedBytes)) puncak = akhir;
      const jobDirAkhirBytes = ukuranFolder(dir);
      jobDirPuncakBytes = Math.max(jobDirPuncakBytes, jobDirAkhirBytes);
      if (ukuranAbsentCache === null) ukuranAbsentCache = ukuranFolder(ABSENT_HOME);
      const ruangAmanBytes = puncak
        ? Math.max(2 * 1024 ** 3, Math.round(puncak.usedBytes * 0.2)) : null;
      const rekomendasiBytes = puncak ? puncak.usedBytes + ruangAmanBytes : null;
      // Cadangan bila puncak teramati baru satu job, padahal mesin
      // punya 2 worker: tambah satu folder job terbesar lagi.
      const rekomendasiDuaWorkerBytes = rekomendasiBytes
        ? rekomendasiBytes + jobDirPuncakBytes : null;
      this._selesai = {
        workerId: WORKER_ID, quality: job.quality,
        ukurMs: Date.now() - mulai, sampelCount,
        totalBytes: awal?.totalBytes || akhir?.totalBytes || null,
        sebelumUsedBytes: awal?.usedBytes ?? null,
        sebelumFreeBytes: awal?.freeBytes ?? null,
        puncakUsedBytes: puncak?.usedBytes ?? null,
        puncakFreeBytes: puncak?.freeBytes ?? null,
        sesudahUsedBytes: akhir?.usedBytes ?? null,
        sesudahFreeBytes: akhir?.freeBytes ?? null,
        archiveBytes: this.archiveBytes, slotBytes: this.slotBytes,
        outputBytes: this.outputBytes,
        jobDirSebelumExportBytes: this.jobDirSebelumExportBytes,
        jobDirPuncakBytes, jobDirAkhirBytes,
        absentMotionBytes: ukuranAbsentCache,
        workerLainBytes: ukuranFolder(process.cwd(), new Set([path.basename(DATA), 'AbsentMotion'])),
        rootCacheBytes: ukuranFolder('/root/.cache'),
        tmpBytes: ukuranFolder('/tmp'),
        ruangAmanBytes, rekomendasiBytes,
        rekomendasiDiskGB: rekomendasiBytes ? Math.ceil(rekomendasiBytes / 1e9) : null,
        rekomendasiDuaWorkerBytes,
        rekomendasiDuaWorkerDiskGB: rekomendasiDuaWorkerBytes
          ? Math.ceil(rekomendasiDuaWorkerBytes / 1e9) : null,
      };
      console.log('ukur disk', JSON.stringify(this._selesai));
      return this._selesai;
    },
  };
  return ukur;
}

for (const [name, value] of Object.entries({ QUEUE_URL: QUEUE, QUEUE_SECRET_WORKER: SECRET, ABSENT_HOME })) {
  if (!value) { console.error(`env ${name} wajib ada`); process.exit(2); }
}

async function queue(method, p, body) {
  const r = await fetch(QUEUE + p, { method, headers: { 'content-type': 'application/json', authorization: `Bearer ${SECRET}` }, body: body ? JSON.stringify(body) : undefined, signal: AbortSignal.timeout(30_000) });
  const j = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(`queue ${p}: ${j.error || r.status}`);
  return j;
}
// Media pengguna dan audio kiriman diunduh dari loket bot lewat
// URL bertanda HMAC per berkas. Job lama tanpa URL dinyatakan
// gagal supaya antrean mencoba ulang dengan job baru dari bot.
async function download(url, dest, jenis = 'media') {
  if (!url) throw new Error('URL media loket tidak ada di job');
  let lastErr;
  for (let attempt = 0; attempt < 4; attempt++) {
    try {
      return await unduhStreaming(url, dest, {
        jenis, label: jenis === 'audio' ? 'audio kiriman' : 'media slot',
        timeoutMs: 120_000,
      });
    } catch (err) {
      lastErr = err;
      // Melewati batas ukuran tidak akan sembuh dengan coba ulang.
      if (err.batasUkuran) break;
      console.log('download retry', attempt + 1, err.message);
      if (attempt < 3) await sleep(3000 * (attempt + 1));
    }
  }
  throw lastErr;
}

// Folder font impor AbsentMotion. Berkas font kita dinamai hash
// isi (lumina-<sha256>.ttf/otf) supaya font bernama sama tapi isi
// beda tidak saling menimpa dan retensi bisa membedakan berkas
// kita dari berkas lain. Pembersihan berkala hanya menghapus
// pola kita yang umurnya lewat 7 hari.
const FOLDER_FONT_GPU = path.join(DATA, 'files', 'fonts', 'imported');
function bersihFontGpuBerkala() {
  try {
    const terhapus = bersihFontHash(FOLDER_FONT_GPU);
    if (terhapus) console.log('retensi font GPU: terhapus', terhapus, 'berkas hash lewat 7 hari');
  } catch (err) {
    console.log('retensi font GPU gagal:', String(err.message).slice(0, 120));
  }
}
bersihFontGpuBerkala();
setInterval(bersihFontGpuBerkala, 6 * 3600_000).unref?.();
const escXml = s => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
// Nama media slot di project.xml bisa tertulis sebagai numeric
// character reference untuk karakter unicode di luar BMP, contoh
// nama watermark fancy Member 107 pada 19 Des 2026: bot membaca
// slotId ter-decode, XML mentahnya berisi &#119830; dan seterusnya,
// pencarian teks mentah gagal dan job mati "slot media not found".
// Pencocokan nama slot wajib mencoba semua varian penulisan XML.
function varianXmlNama(nama) {
  const mentah = String(nama);
  const numerik = [...mentah].map(c => {
    const cp = c.codePointAt(0);
    return cp > 127 ? `&#${cp};` : escXml(c);
  }).join('');
  return [...new Set([mentah, escXml(mentah), numerik])];
}
function namaXmlDiProject(xml, nama) {
  return varianXmlNama(nama).find(v => xml.includes(v)) || null;
}

// Ganti teks layer di project.xml. Kunci dari am-render berbentuk
// sintetis @33/1 (grup bersarang), TIDAK ada sebagai id di XML, id
// aslinya angka. Isi teks ada di elemen <content> di dalam <text>,
// berdampingan transform. Pencocokan: isi asli persis (loket mengirim
// original), cadangan urutan dari akhiran kunci @33/1 = teks pertama.
// Hanya isi <content> yang diganti, struktur layer utuh. Layer tidak
// ketemu dicatat sebagai gagal dan pemanggil menggagalkan job:
// teks eksplisit user tidak boleh sukses diam dengan teks bawaan
// preset (Tahap 2, menggantikan perilaku lama bug trial sjana
// belle 16 Des 2026 yang hanya mencatat di log).
const unescXml = s => String(s).replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&amp;/g, '&');
function applyTexts(xmlPath, texts) {
  const gagal = [];
  if (!texts?.length) return { gagal };
  let xml = fs.readFileSync(xmlPath, 'utf8');
  const elemen = [...xml.matchAll(/<text\b[^>]*>[\s\S]*?<\/text>/g)];
  const terpakai = new Set();
  const isiDari = el => {
    const c = el.match(/<content\b[^>]*>([\s\S]*?)<\/content>/);
    return c ? unescXml(c[1]) : null;
  };
  for (const t of texts) {
    const key = String(t.key);
    let indeks = -1;
    if (t.original != null) {
      indeks = elemen.findIndex((el, i) => !terpakai.has(i) && isiDari(el[0]) === String(t.original));
    }
    if (indeks === -1) {
      const urut = Number(key.split('/').pop());
      if (Number.isInteger(urut) && urut >= 1 && elemen[urut - 1] && !terpakai.has(urut - 1)) {
        indeks = urut - 1;
      }
    }
    if (indeks === -1) {
      console.log('text', key, 'tidak ketemu');
      gagal.push(key);
      continue;
    }
    terpakai.add(indeks);
    const lama = elemen[indeks][0];
    if (!/<content\b[^>]*>[\s\S]*?<\/content>/.test(lama)) {
      console.log('text', key, 'tanpa elemen content');
      gagal.push(key);
      continue;
    }
    let baru = lama.replace(/(<content\b[^>]*>)[\s\S]*?(<\/content>)/, `$1${escXml(t.text)}$2`);
    // Ganti font teks (20 Des 2026): atribut font layer diganti
    // font Google Fonts pilihan user, berkasnya ikut arsip preset
    // dan AbsentMotion juga mengunduh Google Fonts sendiri.
    // Format di luar pola ditolak sebagai gagal, bukan dipasang
    // mentah ke XML.
    if (t.font) {
      if (!(/^googlefonts\?name=[^"&]+&weight=\d+(&italic=1)?$/.test(String(t.font)) || /^imported\?name=lumina-custom-[a-f0-9]{32}\.(ttf|otf)$/.test(String(t.font)))) {
        console.log('text', key, 'font pilihan tidak sah');
        gagal.push(key);
        continue;
      }
      const attrFont = `font="${String(t.font).replace(/&/g, '&amp;')}"`;
      baru = /\bfont="[^"]*"/.test(baru)
        ? baru.replace(/\bfont="[^"]*"/, attrFont)
        : baru.replace(/^(<text\b)/, `$1 ${attrFont}`);
    }
    xml = xml.replace(lama, baru);
    console.log('text', key, t.font ? 'diganti + font diganti' : 'diganti');
  }
  fs.writeFileSync(xmlPath, xml);
  return { gagal };
}

// Buang efek Replace Color dari layer penyesuaian (16 Des 2026,
// preset meo8BzaFsM): konversi AbsentMotion meleset, hitam diganti
// putih dengan threshold 0,28 membuat hampir semua piksel jadi putih
// (luma frame 233/255, am-render 182). Layer penyesuaian di AM
// berbentuk <shape> layar penuh dengan effect locallyApplied=false.
// Bila isi layer cuma Replace Color plus lift dan satvib, layer-nya
// dibuang sekalian (terbukti luma 187, dekat aslinya); layer dengan
// efek lain hanya efek Replace Color-nya yang dicabut.
function buangReplaceColor(xmlPath) {
  let xml = fs.readFileSync(xmlPath, 'utf8');
  if (!xml.includes('com.alightcreative.replacecolor')) return;
  let layerDibuang = 0, efekDibuang = 0;
  xml = xml.replace(/<shape\b[^>]*>[\s\S]*?<\/shape>/g, shape => {
    if (!shape.includes('com.alightcreative.replacecolor')) return shape;
    const efek = [...shape.matchAll(/<effect id="([^"]+)"/g)].map(m => m[1]);
    const penyesuaian = /locallyApplied="false"/.test(shape);
    const ringan = efek.every(id => [
      'com.alightcreative.replacecolor',
      'com.alightcreative.effects.lift',
      'com.alightcreative.effects.satvib',
    ].includes(id));
    if (penyesuaian && ringan) { layerDibuang++; return ''; }
    efekDibuang++;
    return shape.replace(/\s*<effect id="com\.alightcreative\.replacecolor"[^>]*>[\s\S]*?<\/effect>/g, '');
  });
  // Replace Color di luar shape (mis. grup) tetap dicabut efeknya.
  if (xml.includes('com.alightcreative.replacecolor')) {
    xml = xml.replace(/\s*<effect id="com\.alightcreative\.replacecolor"[^>]*>[\s\S]*?<\/effect>/g, () => { efekDibuang++; return ''; });
  }
  fs.writeFileSync(xmlPath, xml);
  console.log('replacecolor dibuang: layer', layerDibuang, 'efek', efekDibuang);
}

// Unhide layer audio preset sebelum ekspor (16 Des 2026, preset
// Ma moon @jeongleeais): layer audionya hidden="true" di
// project.xml, bot mendeteksi ada audio karena berkas mp3-nya ada,
// tapi AbsentMotion menghormati hidden sehingga hasil Premium
// sunyi. Jalur Free tidak kena karena loket memasang audio utuh
// dari cache tanpa peduli hidden. Tidak ada pilihan buang audio
// preset di bot, audio kiriman user tetap menimpa sesudah ekspor,
// jadi semua layer audio di-unhide biar Premium sama dengan Free.
function unhideAudio(xmlPath, projDir) {
  let xml = fs.readFileSync(xmlPath, 'utf8');
  let jumlah = 0;
  let dibuang = 0;
  // Elemen audio bisa punya anak <gain>, jadi yang dicocokkan
  // elemen utuhnya, bukan tag pembuka saja. Membuang tag pembuka
  // saja menyisakan </audio> yatim, XML rusak, importer
  // AbsentMotion menolak seluruh preset (ImportFailed, kasus
  // preset #Ruzenzkidss: Melody Unknow 18-19 Des 2026: audio mp3
  // tidak ikut paket preset, render GPU gagal dua member).
  xml = xml.replace(/<audio\b[^>]*\/>|<audio\b[^>]*>[\s\S]*?<\/audio>/g, elemen => {
    const tag = elemen.match(/^<audio\b[^>]*>/)?.[0] || elemen;
    // Layer audio XML ekspor HP merujuk galeri kreator
    // (content://...) atau berkas amproj yang tidak ikut paket:
    // berkasnya tidak ada, buang layernya supaya renderer tidak
    // mencari media kosong. Audio kiriman user dipasang sesudah
    // ekspor, tidak lewat layer ini.
    const src = tag.match(/\bsrc="([^"]+)"/)?.[1] || '';
    const berkasAda = src.startsWith('amproj:')
      && projDir && fs.existsSync(path.join(projDir, path.basename(src.slice(7))));
    if (src && !berkasAda) { dibuang++; return ''; }
    if (!/\bhidden="true"/.test(tag)) return elemen;
    jumlah++;
    return elemen.replace(tag, tag.replace(/\s*\bhidden="true"/, ''));
  });
  if (!jumlah && !dibuang) return;
  fs.writeFileSync(xmlPath, xml);
  if (jumlah) console.log('audio hidden di-unhide:', jumlah, 'layer');
  if (dibuang) console.log('audio tanpa berkas dibuang:', dibuang, 'layer');
}

function absentClasspath() {
  const jars = [];
  const walk = d => { for (const e of fs.readdirSync(d, { withFileTypes: true })) { const p = path.join(d, e.name); if (e.isDirectory()) walk(p); else if (e.name.endsWith('.jar')) jars.push(p); } };
  walk(ABSENT_HOME);
  if (!jars.length) throw new Error('tidak ada jar AbsentMotion di ABSENT_HOME');
  const resDir = (() => {
    const hit = [];
    const find = d => { for (const e of fs.readdirSync(d, { withFileTypes: true })) { const p = path.join(d, e.name); if (e.isDirectory()) find(p); else if (e.name === 'foreign.json') hit.push(path.dirname(path.dirname(path.dirname(p)))); } };
    find(ABSENT_HOME);
    return hit[0] || ABSENT_HOME;
  })();
  return { cp: [path.resolve('src'), ...jars].join(':'), resDir, jarCount: jars.length };
}


// Upload hasil per potongan 32 MB lewat antrean (18 Des 2026):
// tunnel cepat menolak request besar sekitar 50 MB (loket upload
// 400 tanpa JSON), potongan 64 MB ikut tertolak, jadi 32 MB.
// tidak bisa satu POST ke loket lewat domain tetap. Potongan dikirim
// berurutan ke antrean dengan kredensial worker, antrean menggabung
// dan meneruskan utuh ke loket lewat localhost. Retry per potongan,
// potongan yang sudah diterima dijawab duplicate oleh antrean.
const POTONGAN_UPLOAD = 32 * 1048576;
const AMBANG_CHUNK_UPLOAD = 50 * 1048576;
async function sha256Rentang(berkas, mulai, akhir) {
  const hash = crypto.createHash('sha256');
  for await (const d of fs.createReadStream(berkas, { start: mulai, end: akhir })) hash.update(d);
  return hash.digest('hex');
}
async function bacaResponsUpload(up) {
  const teks = await up.text().catch(() => '');
  let uj = {}; try { uj = JSON.parse(teks); } catch {}
  const pesan = uj.error || teks.replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim().slice(0, 200);
  return { uj, pesan };
}
async function unggahHasilPotongan(job, outFile, ukuran, sha256) {
  const u = new URL(job.chunkUploadUrl);
  const exp = u.searchParams.get('exp') || '';
  const token = u.searchParams.get('token') || '';
  const jumlah = Math.ceil(ukuran / POTONGAN_UPLOAD);
  for (let i = 0; i < jumlah; i++) {
    const mulai = i * POTONGAN_UPLOAD;
    const akhir = Math.min(ukuran, mulai + POTONGAN_UPLOAD) - 1;
    const shaPotongan = await sha256Rentang(outFile, mulai, akhir);
    let lastErr;
    for (let coba = 1; coba <= 4; coba++) {
      try {
        const up = await fetch(`${QUEUE}/jobs/${job.id}/upload-potongan/${i}`, {
          method: 'POST',
          headers: { authorization: `Bearer ${SECRET}`,
            'content-type': 'video/mp4', 'content-length': String(akhir - mulai + 1),
            'x-lumina-sha256': sha256, 'x-lumina-size': String(ukuran),
            'x-lumina-worker-id': String(WORKER_ID).replace(/[^\x21-\x7e]/g, '-'),
            'x-lumina-chunk-count': String(jumlah),
            'x-lumina-chunk-size': String(POTONGAN_UPLOAD),
            'x-lumina-chunk-sha256': shaPotongan,
            'x-lumina-loket-exp': exp, 'x-lumina-loket-token': token },
          body: fs.createReadStream(outFile, { start: mulai, end: akhir }),
          duplex: 'half', signal: AbortSignal.timeout(600_000) });
        const { uj, pesan } = await bacaResponsUpload(up);
        if (!up.ok || !uj.ok) throw new Error(`unggah potongan ${i} HTTP ${up.status}${pesan ? ' ' + pesan : ''}`);
        if (i === jumlah - 1 && !uj.lengkap) throw new Error('potongan terakhir belum lengkap di antrean');
        lastErr = null;
        break;
      } catch (err) {
        lastErr = err;
        if (/HTTP 4\d\d/.test(err.message) && !/HTTP 408|HTTP 409|HTTP 429/.test(err.message)) break;
        if (coba < 4) await new Promise(r => setTimeout(r, coba * 5000));
      }
    }
    if (lastErr) throw lastErr;
  }
  return { sizeBytes: ukuran, sha256, uploaded: true };
}

async function processJob(job) {
  const dir = path.join(DATA, job.id); fs.mkdirSync(dir, { recursive: true });
  const started = Date.now();
  const degradasi = [];
  const ukurDisk = mulaiUkurDisk(job, dir);
  // Kemajuan ekspor buat estimasi berjalan (16 Des 2026, arahan
  // Awan): Export.java mencetak "progress <0..1>" tiap frame dari
  // callback AbsentMotion, etaDetik dihitung dari kecepatan nyata
  // ekspor ini dan dikirim lewat heartbeat ke antrean.
  let kemajuan = null;
  let dibatalkan = false;
  let anakEkspor = null;
  const hb = setInterval(async () => {
    try {
      const r = await queue('POST', `/jobs/${job.id}/heartbeat`,
        { workerId: WORKER_ID, ...(kemajuan ? { progress: kemajuan } : {}) });
      if (r.job?.chunkUploadUrl) job.chunkUploadUrl = r.job.chunkUploadUrl;
      if (r.job?.presetArchive?.url && job.presetArchive) job.presetArchive.url = r.job.presetArchive.url;
      if (r.job?.status === 'cancelled') {
        dibatalkan = true;
        if (anakEkspor) anakEkspor.kill('SIGKILL');
      }
    } catch {}
  }, 3000);
  try {
    if (!job.presetArchive?.url) throw new Error('preset archive missing');
    // Unduh arsip dicoba ulang beberapa kali (bug trial 16 Des 2026:
    // fetch failed sesaat pas instance baru resume langsung menggagalkan
    // pesanan member). Jeda naik, checksum tetap diverifikasi di bawah.
    const tgz = path.join(dir, 'preset.tgz');
    let unduhanArsip = null, lastArchiveErr = null;
    for (let attempt = 0; attempt < 4 && !unduhanArsip; attempt++) {
      try {
        unduhanArsip = await unduhStreaming(job.presetArchive.url, tgz, {
          jenis: 'arsip', label: 'arsip preset', timeoutMs: 180_000,
        });
      } catch (err) {
        lastArchiveErr = err;
        if (err.batasUkuran) break;
        console.log('unduh arsip retry', attempt + 1, err.message);
        if (attempt < 3) await sleep(3000 * (attempt + 1));
      }
    }
    if (!unduhanArsip) throw lastArchiveErr;
    ukurDisk.archiveBytes = unduhanArsip.sizeBytes;
    if (job.presetArchive.sha256 && unduhanArsip.sha256 !== job.presetArchive.sha256) throw new Error('checksum mismatch');
    const preset = path.join(dir, 'preset'); fs.mkdirSync(preset, { recursive: true });
    await ekstrakTarGzAman(tgz, preset);
    // Media arsip memakai nama hash; project.xml merujuk nama asli.
    // project.json "files" memetakan nama asli -> path hash, kembalikan
    // ke nama asli atau importer tidak menemukan media dan hasil hitam.
    const proj = path.join(dir, 'proj'); fs.mkdirSync(proj, { recursive: true });
    let mapping = [];
    try { mapping = JSON.parse(fs.readFileSync(path.join(preset, 'project.json'), 'utf8')).files || []; } catch {}
    const mapped = new Set();
    for (const [orig, abs] of mapping) {
      const src = path.join(preset, 'media', path.basename(String(abs)));
      if (fs.existsSync(src)) { fs.copyFileSync(src, path.join(proj, path.basename(String(orig)))); mapped.add(path.basename(String(abs))); }
      else console.log('media missing in archive', orig);
    }
    const walk2 = d => { for (const e of fs.readdirSync(d, { withFileTypes: true })) { const p = path.join(d, e.name); if (e.isDirectory()) { if (e.name !== 'fonts') walk2(p); } else if (e.name !== 'project.json' && !mapped.has(e.name)) fs.copyFileSync(p, path.join(proj, e.name)); } };
    walk2(preset);
    // Font preset dari arsip loket folder fonts/: salin font impor
    // ke folder font impor AbsentMotion sebelum ekspor, tanpa itu
    // teks lirik jatuh ke font bawaan (kasus Awan 18 Des 2026,
    // Heavitas dan Taken by Vultures hilang, laporan impor
    // AbsentMotion menyebut ketiganya). Google Fonts diunduh
    // AbsentMotion sendiri, berkas google- tidak disalin.
    try {
      const folderFont = path.join(preset, 'fonts');
      const berkasFont = fs.existsSync(folderFont) ? fs.readdirSync(folderFont) : [];
      // Font impor yang dirujuk project.xml tapi berkasnya tidak
      // ikut arsip berarti teks jatuh ke font bawaan: degradasi
      // tercatat, bukan sukses diam. Google Fonts tidak dihitung
      // hilang karena AbsentMotion mengunduhnya sendiri.
      try {
        const xmlPreset = fs.readFileSync(path.join(preset, 'project.xml'), 'utf8');
        const diminta = new Set();
        for (const m of xmlPreset.matchAll(/font="imported\?name=([^"]+)"/g)) {
          diminta.add(path.basename(decodeURIComponent(m[1])));
        }
        for (const nama of diminta) {
          const ada = berkasFont.some(b => b.toLowerCase() === nama.toLowerCase());
          if (!ada) {
            console.log('font impor tidak ada di arsip:', nama);
            catatDegradasi(degradasi, { jenis: 'font-hilang', nama });
          }
        }
      } catch (err) {
        console.log('cek font impor project.xml gagal:', String(err.message).slice(0, 120));
      }
      fs.mkdirSync(FOLDER_FONT_GPU, { recursive: true });
      for (const berkas of berkasFont) {
        if (/^google-/i.test(berkas) || !/\.(ttf|otf)$/i.test(berkas)) continue;
        try {
          const isi = fs.readFileSync(path.join(folderFont, berkas));
          const hash = crypto.createHash('sha256').update(isi).digest('hex');
          const namaHash = `lumina-${hash}${path.extname(berkas).toLowerCase()}`;
          const tujuan = path.join(FOLDER_FONT_GPU, namaHash);
          if (!fs.existsSync(tujuan) || fs.statSync(tujuan).size !== isi.length) {
            const sementara = `${tujuan}.${process.pid}.tmp`;
            fs.writeFileSync(sementara, isi);
            fs.renameSync(sementara, tujuan);
          }
          // Sentuh mtime supaya retensi 7 hari tidak menghapus
          // font yang baru dipakai job ini.
          const kini = new Date();
          fs.utimesSync(tujuan, kini, kini);
          console.log('font preset dipasang:', berkas, '->', namaHash);
        } catch (err) {
          console.log('pasang font preset gagal:', berkas, String(err.message).slice(0, 120));
          catatDegradasi(degradasi, { jenis: 'font-gagal-pasang', nama: berkas, pesan: err.message });
        }
      }
    } catch (err) {
      console.log('pasang font preset gagal:', String(err.message).slice(0, 120));
      catatDegradasi(degradasi, { jenis: 'font-gagal-pasang', pesan: err.message });
    }
    // Ganti media slot dengan media pengguna menurut nama berkas asli persis.
    // ID slot dari pembaca preset berbentuk "amproj:<nama berkas asli>".
    // Jangan fallback ke gambar sembarang: paket multi-project berisi media
    // project lain, menimpa itu membuat slot project terpilih tetap bawaan.
    const projectXmlPath = path.join(proj, 'project.xml');
    let projectXml = fs.readFileSync(projectXmlPath, 'utf8');
    const escRe = s => String(s).replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
    for (const [i, photo] of (job.photos || []).entries()) {
      const raw = String(photo.slotId || '');
      if (photo.hapus) {
        // Hapus media slot (/amset n hapus): shape pemakai slot
        // di-hidden di project.xml, efek chromakey dan shadow
        // layer itu ikut hilang, struktur preset utuh. Shape
        // tidak ketemu, cadangan berkasnya ditimpa PNG transparan.
        const uriVarian = raw.startsWith('amproj:')
          ? varianXmlNama(path.basename(raw.replace(/^amproj:/, '')))
            .map(v => `amproj:${v}`)
          : [raw.replace(/&/g, '&amp;')];
        let disembunyikan = 0;
        projectXml = projectXml.replace(/<shape\b[^>]*>/g, tag => {
          if (!uriVarian.some(uri =>
            tag.includes(`fillImage="${uri}"`) || tag.includes(`fillVideo="${uri}"`))) return tag;
          if (/\bhidden="true"/.test(tag)) return tag;
          disembunyikan++;
          return tag.replace(/>$/, ' hidden="true">');
        });
        if (!disembunyikan && !raw.startsWith('sample:')) {
          const target = path.join(proj, path.basename(raw.replace(/^amproj:/, '')));
          if (fs.existsSync(target) && /\.(png|jpe?g|webp)$/i.test(target)) {
            fs.writeFileSync(target, Buffer.from(
              'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8DwHwAFAAH/q842iQAAAABJRU5ErkJggg==',
              'base64'));
            disembunyikan = -1;
          }
        }
        fs.writeFileSync(projectXmlPath, projectXml);
        console.log('slot', i, raw, 'dihapus, shape disembunyikan', disembunyikan);
        continue;
      }
      // Slot degenerat amproj:. atau amproj:.. dari preset rusak
      // (job 570b56d5, 18 Des 2026): basename-nya folder project
      // sendiri, copyfile ke sana EISDIR. Perlakukan seperti slot
      // eksternal, media kiriman ditulis berkas amproj baru dan
      // referensi XML diganti ke berkas itu.
      const namaSlotDegenerat = raw.startsWith('amproj:')
        && ['', '.', '..'].includes(path.basename(raw.replace(/^amproj:/, '')));
      if (!raw.startsWith('amproj:') || namaSlotDegenerat) {
        // Slot tanpa berkas di arsip: bawaan AM
        // fillImage="sample:cat2?w=1080&amp;h=1920" (render 4K
        // Awan 17 Des 2026) dan XML ekspor HP
        // fillImage="content://media/external/images/media/..."
        // (render XML pertama Awan 18 Des 2026, semua slot terisi
        // tapi hasil hitam karena alamat galeri tidak bisa dibuka
        // server). Media kiriman ditulis sebagai berkas amproj
        // baru, entri media ditambah, semua referensi eksternal
        // diganti ke berkas itu.
        const xmlUri = raw.replace(/&/g, '&amp;');
        if (!projectXml.includes(xmlUri)) {
          throw new Error(`slot media not found in selected project: ${raw}`);
        }
        const incoming = path.join(dir, `slot-${i}-incoming`);
        ukurDisk.slotBytes += (await download(photo.url, incoming)).sizeBytes;
        const shapeRe = new RegExp(`<shape\\b[^>]*(?:fillImage|fillVideo)="${escRe(xmlUri)}"[^>]*>`, 'g');
        const shapes = [...projectXml.matchAll(shapeRe)].map(m => m[0]);
        let mediaName, mediaType, mediaDur = '';
        if (photo.kind === 'video' && shapes.length) {
          const layerDurMs = Math.max(...shapes.map(s => {
            const st = Number(s.match(/startTime="(\d+)"/)?.[1] || 0);
            const en = Number(s.match(/endTime="(\d+)"/)?.[1] || 0);
            return Math.max(0, en - st);
          }), 1000);
          mediaName = `slot-${i}-video.mp4`;
          mediaType = 'video/mp4';
          mediaDur = ` duration="${layerDurMs * 1000}"`;
          const converted = path.join(dir, mediaName);
          await execFileP('ffmpeg', ['-v', 'error', '-y', '-stream_loop', '-1', '-i', incoming, '-t', String(layerDurMs / 1000), '-an', '-r', '30', '-pix_fmt', 'yuv420p', '-vf', 'scale=trunc(iw/2)*2:trunc(ih/2)*2', '-c:v', 'libx264', '-preset', 'veryfast', converted], { timeout: 300_000, killSignal: 'SIGKILL' });
          fs.copyFileSync(converted, path.join(proj, mediaName));
          projectXml = projectXml.replace(shapeRe, tag => {
            const st = Number(tag.match(/startTime="(\d+)"/)?.[1] || 0);
            const en = Number(tag.match(/endTime="(\d+)"/)?.[1] || 0);
            const d = Math.max(1, en - st);
            let t = tag.replace(new RegExp(`(?:fillImage|fillVideo)="${escRe(xmlUri)}"`),
              `fillVideo="amproj:${mediaName}"`);
            if (!/\binTime="/.test(t)) t = t.replace(/>$/, ` inTime="0">`);
            if (!/\boutTime="/.test(t)) t = t.replace(/>$/, ` outTime="${d}">`);
            return t;
          });
        } else {
          mediaName = `slot-${i}.png`;
          mediaType = 'image/png';
          const converted = path.join(dir, mediaName);
          await execFileP('ffmpeg', ['-v', 'error', '-y', '-i', incoming, '-frames:v', '1', '-update', '1', converted], { timeout: 120_000, killSignal: 'SIGKILL' });
          fs.copyFileSync(converted, path.join(proj, mediaName));
          projectXml = projectXml.replace(shapeRe, tag => tag.replace(
            new RegExp(`(?:fillImage|fillVideo)="${escRe(xmlUri)}"`),
            `fillImage="amproj:${mediaName}"`));
          projectXml = projectXml.split(`"${xmlUri}"`).join(`"amproj:${mediaName}"`);
        }
        const size = fs.statSync(path.join(proj, mediaName)).size;
        const entry = `  <media uri="amproj:${mediaName}" filename="${mediaName}" title="${mediaName}" type="${mediaType}" size="${size}"${mediaDur} />\n`;
        projectXml = projectXml.replace(/(<scene\b[^>]*>\n)/, `$1${entry}`);
        fs.writeFileSync(projectXmlPath, projectXml);
        console.log('slot', i, raw, 'eksternal diganti', mediaName);
        continue;
      }
      const base = path.basename(raw.replace(/^amproj:/, ''));
      const target = path.join(proj, base);
      // Media bisa dirujuk shape di project.xml tapi berkasnya
      // tidak ikut arsip dan tanpa entri <media> (kejadian member
      // @preciouslq 17 Des 2026, slot watermark B425...png).
      // Selama XML merujuknya, berkas target dibuat dari kiriman
      // pengguna di bawah, jangan gagalkan pesanan.
      const baseXml = base ? namaXmlDiProject(projectXml, base) : null;
      if (!base || !baseXml) {
        throw new Error(`slot media not found in selected project: ${base || raw}`);
      }
      const incoming = path.join(dir, `slot-${i}-incoming`);
      ukurDisk.slotBytes += (await download(photo.url, incoming)).sizeBytes;
      if (/\.(jpe?g|png|webp)$/i.test(base) && photo.kind === 'video') {
        // Video masuk slot foto tetap bergerak (permintaan Awan
        // 16 Des 2026): layer shape fillImage diubah jadi fillVideo
        // seperti layer video asli AM, media diganti mp4 sepanjang
        // durasi layer terpanjang yang memakai slot ini. Terbukti
        // lokal frame hasil berubah antar waktu. Gagal konversi
        // jatuh ke frame pertama di bawah.
        try {
          const shapeRe = new RegExp(`<shape\\b[^>]*fillImage="amproj:${escRe(baseXml)}"[^>]*>`, 'g');
          const shapes = [...projectXml.matchAll(shapeRe)].map(m => m[0]);
          if (!shapes.length) throw new Error('shape fillImage tidak ketemu');
          const layerDurMs = Math.max(...shapes.map(s => {
            const st = Number(s.match(/startTime="(\d+)"/)?.[1] || 0);
            const en = Number(s.match(/endTime="(\d+)"/)?.[1] || 0);
            return Math.max(0, en - st);
          }), 1000);
          const durSec = layerDurMs / 1000;
          const videoName = `slot-${i}-video.mp4`;
          const converted = path.join(dir, videoName);
          await execFileP('ffmpeg', ['-v', 'error', '-y', '-stream_loop', '-1', '-i', incoming, '-t', String(durSec), '-an', '-r', '30', '-pix_fmt', 'yuv420p', '-vf', 'scale=trunc(iw/2)*2:trunc(ih/2)*2', '-c:v', 'libx264', '-preset', 'veryfast', converted], { timeout: 300_000, killSignal: 'SIGKILL' });
          fs.copyFileSync(converted, path.join(proj, videoName));
          // Entri media: ganti uri/nama/tipe/durasi ke video baru.
          const mediaRe = new RegExp(`<media\\b[^>]*uri="amproj:${escRe(baseXml)}"[^>]*/>`);
          if (!mediaRe.test(projectXml)) throw new Error('entri media tidak ketemu');
          projectXml = projectXml.replace(mediaRe, tag => tag
            .replace(`uri="amproj:${baseXml}"`, `uri="amproj:${videoName}"`)
            .replace(/filename="[^"]*"/, `filename="${videoName}"`)
            .replace(/title="[^"]*"/, `title="${videoName}"`)
            .replace(/type="[^"]*"/, 'type="video/mp4"')
            .replace(/duration="\d+"/, `duration="${layerDurMs * 1000}"`)
            .replace(/size="\d+"/, `size="${fs.statSync(converted).size}"`));
          if (!/duration="\d+"/.test(projectXml.match(new RegExp(`<media\\b[^>]*uri="amproj:${escRe(videoName)}"[^>]*/>`))?.[0] || '')) {
            projectXml = projectXml.replace(`uri="amproj:${videoName}"`, `uri="amproj:${videoName}" duration="${layerDurMs * 1000}"`);
          }
          // Semua shape pemakai slot: fillImage jadi fillVideo +
          // inTime/outTime sepanjang durasi layer masing-masing.
          projectXml = projectXml.replace(shapeRe, tag => {
            const st = Number(tag.match(/startTime="(\d+)"/)?.[1] || 0);
            const en = Number(tag.match(/endTime="(\d+)"/)?.[1] || 0);
            const d = Math.max(1, en - st);
            let t = tag.replace(`fillImage="amproj:${baseXml}"`, `fillVideo="amproj:${videoName}"`);
            if (!/\binTime="/.test(t)) t = t.replace(/>$/, ` inTime="0">`);
            if (!/\boutTime="/.test(t)) t = t.replace(/>$/, ` outTime="${d}">`);
            return t;
          });
          fs.writeFileSync(projectXmlPath, projectXml);
          console.log('slot', i, base, 'jadi video bergerak', videoName, layerDurMs, 'ms');
        } catch (err) {
          console.log('slot video bergerak gagal, frame pertama:', err.message);
          const converted = path.join(dir, `slot-${i}${path.extname(base)}`);
          await execFileP('ffmpeg', ['-v', 'error', '-y', '-i', incoming, '-frames:v', '1', '-update', '1', converted], { timeout: 120_000, killSignal: 'SIGKILL' });
          fs.copyFileSync(converted, target);
        }
      } else if (/\.(jpe?g|png|webp)$/i.test(base)) {
        // Foto masuk slot foto: normalisasi format saja. Tanpa
        // -frames:v 1 ffmpeg gagal menulis banyak frame ke satu
        // berkas gambar bila kiriman ternyata video.
        const converted = path.join(dir, `slot-${i}${path.extname(base)}`);
        await execFileP('ffmpeg', ['-v', 'error', '-y', '-i', incoming, '-frames:v', '1', '-update', '1', converted], { timeout: 120_000, killSignal: 'SIGKILL' });
        fs.copyFileSync(converted, target);
      } else if (/\.(mp4|mov|webm)$/i.test(base) && photo.kind === 'photo') {
        // Kebalikannya: foto masuk slot video, buat video diam
        // sepanjang durasi preset supaya importer tetap membaca media.
        const converted = path.join(dir, `slot-${i}.mp4`);
        const dur = Math.max(1, Math.ceil((job.durationMs || 10000) / 1000));
        await execFileP('ffmpeg', ['-v', 'error', '-y', '-loop', '1', '-i', incoming, '-t', String(dur), '-r', '30', '-pix_fmt', 'yuv420p', '-vf', 'scale=trunc(iw/2)*2:trunc(ih/2)*2', converted], { timeout: 300_000, killSignal: 'SIGKILL' });
        fs.copyFileSync(converted, target);
      } else {
        fs.copyFileSync(incoming, target);
      }
      // Entri <media> yang hilang ditambah supaya importer
      // menemukan berkas slot yang baru dibuat di atas.
      if (projectXml.includes(`fillImage="amproj:${baseXml}"`)
        && !new RegExp(`<media\\b[^>]*uri="amproj:${escRe(baseXml)}"`).test(projectXml)
        && fs.existsSync(target)) {
        const ext = path.extname(base).toLowerCase();
        const type = ext === '.png' ? 'image/png' : ext === '.webp' ? 'image/webp' : 'image/jpeg';
        const entry = `  <media uri="amproj:${baseXml}" filename="${baseXml}" title="${baseXml}" type="${type}" size="${fs.statSync(target).size}" />\n`;
        projectXml = projectXml.replace(/(<scene\b[^>]*>\n)/, `$1${entry}`);
        fs.writeFileSync(projectXmlPath, projectXml);
        console.log('slot', i, base, 'entri media ditambah');
      }
      console.log('slot', i, base, 'diganti');
    }
    const hasilTeks = applyTexts(projectXmlPath, job.texts);
    if (hasilTeks.gagal.length) {
      for (const key of hasilTeks.gagal) {
        catatDegradasi(degradasi, { jenis: 'teks-gagal', nama: key });
      }
      throw new Error(`teks user gagal diterapkan: ${hasilTeks.gagal.join(', ')}`);
    }
    buangReplaceColor(projectXmlPath);
    unhideAudio(projectXmlPath, proj);
    const amproj = path.join(dir, 'input.amproj');
    await execFileP('zip', ['-qr', amproj, '.'], { cwd: proj, timeout: 120_000, killSignal: 'SIGKILL' });
    const res = Number(String(job.quality).split('-')[0]) || 720;
    const fps = String(job.quality).endsWith('-120') ? 120 : String(job.quality).endsWith('-60') ? 60 : (job.fps || 30);
    const outDir = path.join(dir, 'out'); fs.mkdirSync(outDir, { recursive: true });
    const { cp, resDir, jarCount } = absentClasspath();
    const exportQuality = Math.min(1, Math.max(0.1, Number(process.env.EXPORT_QUALITY) || 1.0));
    ukurDisk.tandaiSebelumExport();
    console.log('export start', job.quality, res, fps, 'exportQuality', exportQuality, 'jars', jarCount);
    // Ekspor dijalankan streaming, bukan execFile yang menunggu
    // selesai: baris "progress <0..1>" dari Export.java dibaca
    // langsung buat kemajuan dan etaDetik kecepatan nyata, campuran
    // rata-rata sejak ekspor mulai dan kecepatan 30 detik terakhir.
    const eksporMulaiAt = Date.now();
    let sampelPersen = [];
    kemajuan = { persen: 0, frameSelesai: 0, frameTotal: job.frameCount || 0, etaDetik: null, fase: 'export' };
    const catatProgress = (nilai) => {
      const persen = Math.min(100, Math.max(0, nilai <= 1 ? nilai * 100 : nilai));
      const sekarang = Date.now();
      const jalanDetik = (sekarang - eksporMulaiAt) / 1000;
      let etaDetik = null;
      if (persen >= 2 && persen < 100 && jalanDetik >= 5) {
        if (!sampelPersen.length || sekarang - sampelPersen[sampelPersen.length - 1].t >= 5000) {
          sampelPersen.push({ t: sekarang, persen });
          sampelPersen = sampelPersen.filter(s => sekarang - s.t <= 90_000);
        }
        const persenPerDetikRata = persen / jalanDetik;
        const lama = sampelPersen.find(s => sekarang - s.t >= 20_000 && persen > s.persen);
        const persenPerDetikBaru = lama ? (persen - lama.persen) / ((sekarang - lama.t) / 1000) : null;
        const laju = persenPerDetikBaru
          ? (persenPerDetikRata + persenPerDetikBaru) / 2 : persenPerDetikRata;
        if (laju > 0) etaDetik = Math.round((100 - persen) / laju);
      }
      kemajuan = { persen: Math.round(persen * 10) / 10,
        frameSelesai: Math.round(persen / 100 * (job.frameCount || 0)),
        frameTotal: job.frameCount || 0, etaDetik, fase: 'export' };
    };
    let stdout = '', stderr = '';
    try {
      ({ stdout, stderr } = await new Promise((resolve, reject) => {
      // -Dam.data mengunci folder data AbsentMotion ke DATA worker,
      // bawaan ~/.local/share/absentmotion. Font impor yang disalin
      // ke DATA/files/fonts/imported di atas hanya terbaca bila
      // folder datanya sama (terverifikasi probe Desk 18 Des 2026).
      const anak = spawn(JAVA, ['-Djava.awt.headless=true', `-Dam.data=${path.resolve(DATA)}`, `-Dcompose.application.resources.dir=${resDir}`, '-Dcompose.application.configure.swing.globals=true', '-XX:+UseZGC', '-XX:+ZGenerational', '-XX:MaxRAMPercentage=60', `-Dskiko.library.path=${resDir}`, '-cp', cp, 'Export', amproj, outDir, String(res), String(fps), String(exportQuality)]);
      anakEkspor = anak;
      let outTail = '', errTail = '', sisaBaris = '', selesai = false;
      const batas = setTimeout(() => {
        if (!selesai) { anak.kill('SIGKILL'); reject(new Error('export timeout')); }
      }, Math.max(30 * 60_000, job.timeoutMs || 0));
      anak.stdout.on('data', (potong) => {
        const teks = sisaBaris + potong.toString();
        const baris = teks.split('\n');
        sisaBaris = baris.pop();
        for (const b of baris) {
          const m = b.match(/^progress\s+([0-9]*\.?[0-9]+)/);
          if (m) catatProgress(Number(m[1]));
          else outTail = (outTail + b + '\n').slice(-8000);
        }
      });
      anak.stderr.on('data', (potong) => { errTail = (errTail + potong.toString()).slice(-8000); });
      anak.on('error', (e) => { selesai = true; anakEkspor = null; clearTimeout(batas); reject(e); });
      anak.on('close', (kode) => {
        selesai = true; anakEkspor = null; clearTimeout(batas);
        if (kode === 0) resolve({ stdout: outTail, stderr: errTail });
        else {
          console.log(outTail); console.error(errTail);
          // Ringkasan crash wajib ikut ke antrean: antrean memotong
          // error 500 karakter dari depan, jadi perintah java yang
          // panjang tidak boleh jadi isi error (kasus @dolleiyys
          // 16 Des 2026, SIGSEGV libamdesktop sesudah progress 1.0
          // tidak terbaca sama sekali dari antrean).
          const penting = (errTail + '\n' + outTail).split('\n')
            .map(b => b.replace(/^#\s*/, '').trim())
            // Baris "Caused by:" wajib ikut: penyebab asli crash
            // Java ada di sana dan namanya bisa tidak mengandung
            // Exception/Error (mis. ImportFailed 19 Des 2026,
            // yang terbaca di antrean cuma wrapper-nya).
            .filter(b => /SIGSEGV|SIGABRT|Problematic frame|libamdesktop|fatal error|Exception|Error|Caused by:/i.test(b))
            .slice(0, 3).join(' | ');
          const ekor = (errTail || outTail).trim().replace(/\s+/g, ' ').slice(-220);
          reject(new Error(`export gagal kode ${kode}: ${(penting || ekor).slice(0, 420)}`));
        }
      });
      }));
    } catch (errEkspor) {
      if (dibatalkan) throw new Error('job dibatalkan');
      // Ekspor bisa crash di tahap penutup sesudah hasil jadi utuh
      // (SIGSEGV libamdesktop @dolleiyys 16 Des 2026: progress 1.0,
      // ours.mp4 1440x1080 195 frame audio lengkap decode bersih,
      // tapi job dinyatakan gagal). Kalau mp4 hasil terbukti utuh
      // menurut ffprobe, selamatkan, jangan gagalkan pesanan.
      const calon = fs.existsSync(outDir)
        ? fs.readdirSync(outDir).filter(f => f.endsWith('.mp4'))
          .map(f => path.join(outDir, f))
          .filter(f => fs.statSync(f).size > 0) : [];
      let selamat = false;
      if (calon.length) {
        const cek = await execFileP('ffprobe', ['-v', 'error', '-select_streams', 'v:0',
          '-show_entries', 'stream=nb_frames,duration', '-show_entries', 'format=duration',
          '-of', 'json', calon[0]], { timeout: 60_000, killSignal: 'SIGKILL' }).then(x => JSON.parse(x.stdout)).catch(() => ({}));
        const frame = Number(cek.streams?.[0]?.nb_frames) || 0;
        const durasi = Number(cek.format?.duration || cek.streams?.[0]?.duration) || 0;
        const frameHarap = job.frameCount || 0;
        const durasiHarap = (job.durationMs || 0) / 1000;
        selamat = durasi > 0
          && (!frameHarap || frame >= frameHarap * 0.95)
          && (!durasiHarap || durasi >= durasiHarap * 0.9);
        console.log('ekspor gagal, cek hasil penyelamatan:', errEkspor.message,
          'frame', frame, '/', frameHarap, 'durasi', durasi, '/', durasiHarap,
          selamat ? 'SELAMAT' : 'tidak utuh');
      }
      if (!selamat) throw errEkspor;
    }
    kemajuan = { persen: 100, frameSelesai: job.frameCount || 0,
      frameTotal: job.frameCount || 0, etaDetik: 30, fase: 'kirim' };
    console.log(stdout.slice(-2000)); if (stderr) console.error(stderr.slice(-1000));
    const outs = fs.readdirSync(outDir).filter(f => f.endsWith('.mp4'));
    if (!outs.length) throw new Error('no output mp4');
    let outFile = path.join(outDir, outs[0]);
    // Audio kiriman pengguna menimpa audio bawaan, dipotong/diisi sunyi
    // tepat sepanjang video, sama seperti jalur sambungan loket.
    if (job.userAudio?.url) {
      const audioIn = path.join(dir, 'user-audio');
      await download(job.userAudio.url, audioIn, 'audio');
      const muxed = path.join(dir, 'muxed.mp4');
      const dur = Math.max(1, (job.durationMs || 0) / 1000);
      await execFileP('ffmpeg', ['-v', 'error', '-y', '-i', outFile, '-i', audioIn, '-map', '0:v', '-map', '1:a', '-c:v', 'copy', '-af', `aresample=48000,apad,atrim=0:${dur}`, '-c:a', 'aac', '-b:a', '192k', '-shortest', muxed], { timeout: 300_000, killSignal: 'SIGKILL' });
      outFile = muxed;
      console.log('audio kiriman dipasang');
    }
    const probe = await execFileP('ffprobe', ['-v', 'error', '-select_streams', 'v:0', '-show_entries', 'stream=width,height,nb_frames,r_frame_rate', '-of', 'json', outFile], { timeout: 60_000, killSignal: 'SIGKILL' }).then(x => JSON.parse(x.stdout)).catch(() => ({}));
    const st = probe.streams?.[0] || {};
    // Penjaga: jangan pernah kirim hasil hitam/kosong sebagai sukses.
    const durSec = Math.max(0.5, (job.durationMs || 3000) / 1000);
    for (const t of [Math.min(1.5, durSec / 2), Math.max(Math.min(1.5, durSec / 2), durSec / 2)]) {
      const { stderr: ss } = await execFileP('ffmpeg', ['-v', 'info', '-ss', String(t), '-i', outFile, '-frames:v', '1', '-vf', 'signalstats,metadata=print:key=lavfi.signalstats.YAVG', '-f', 'null', '-'], { timeout: 60_000, killSignal: 'SIGKILL' }).catch(e => ({ stderr: e.stderr || '' }));
      const m = String(ss).match(/YAVG=([0-9.]+)/);
      console.log('frame luma at', t, m ? m[1] : 'unknown');
      if (m && Number(m[1]) > 5) break;
      if (t > 1.5) throw new Error('export result is black/empty');
    }
    if (dibatalkan) throw new Error('job dibatalkan');
    const cekBatal = await queue('POST', `/jobs/${job.id}/heartbeat`,
      { workerId: WORKER_ID }).catch(() => null);
    if (cekBatal?.job?.status === 'cancelled') throw new Error('job dibatalkan');
    const renderSeconds = Math.round((Date.now() - started) / 1000);
    const size = fs.statSync(outFile).size;
    ukurDisk.outputBytes = size;
    const sha256 = await sha256Berkas(outFile);
    let uploaded = false;
    if (RESULT_MODE === 'loket') {
      // Semua hasil, di bawah maupun di atas 50 MB, diunggah ke
      // loket bot lewat URL bertanda per job. Bot yang mengompres
      // versi chat bila perlu, membuat tautan kualitas penuh, dan
      // mengirim video final. Worker tidak mengirim ke Telegram.
      if (!job.chunkUploadUrl) throw new Error('loket upload URL missing');
      if (size > 1024 * 1048576) throw new Error('loket upload 413 hasil terlalu besar');
      if (size > AMBANG_CHUNK_UPLOAD) {
        await unggahHasilPotongan(job, outFile, size, sha256);
        uploaded = true;
        console.log('hasil terunggah per potongan ke loket', size, 'bytes');
      }
      let lastErr;
      for (let attempt = 0; !uploaded && attempt < 4; attempt++) {
        try {
          // Header integritas buat loket yang sudah mendukung
          // verifikasi; loket lama mengabaikan header ekstra ini.
          const up = await fetch(job.chunkUploadUrl, { method: 'POST', headers: { 'content-type': 'video/mp4', 'content-length': String(size), 'x-lumina-sha256': sha256, 'x-lumina-size': String(size), 'x-lumina-worker-id': String(WORKER_ID).replace(/[^\x21-\x7e]/g, '-') }, body: fs.createReadStream(outFile), duplex: 'half', signal: AbortSignal.timeout(600_000) });
          const { uj, pesan } = await bacaResponsUpload(up);
          if (!up.ok || !uj.ok) throw new Error('loket upload ' + up.status + (pesan ? ' ' + pesan : ''));
          uploaded = true;
          console.log('hasil terunggah ke loket', uj.size, 'bytes');
          break;
        } catch (err) {
          lastErr = err;
          console.log('unggah hasil retry', attempt + 1, err.message);
          if (/loket upload (400|403|409|413)|terlalu besar/.test(err.message)) break;
          if (attempt < 3) await sleep(3000 * (attempt + 1));
        }
      }
      if (!uploaded) {
        // Direct loket ditolak (mis. 400 header/tunnel): sambung lewat
        // chunk antrean, potongan yang sudah diterima dijawab duplicate
        // jadi retry tidak mengulang dari nol.
        console.log('unggah direct gagal, fallback chunk antrean:', lastErr?.message);
        await unggahHasilPotongan(job, outFile, size, sha256);
        uploaded = true;
        console.log('hasil terunggah fallback chunk ke loket', size, 'bytes');
      }
    }
    await queue('POST', `/jobs/${job.id}/complete`, { workerId: WORKER_ID, result: { width: st.width, height: st.height, frameCount: Number(st.nb_frames) || job.frameCount, renderSeconds, workerId: WORKER_ID, uploaded, queueOnly: RESULT_MODE === 'queue-only', sizeBytes: size, sha256, degradasi, disk: ukurDisk.selesai() } });
    console.log('done', renderSeconds, 's', size, 'bytes');
    return true;
  } catch (err) {
    if (dibatalkan || err.message === 'job dibatalkan') {
      console.log('job dibatalkan, hasil tidak dikirim', job.id);
    } else {
      console.error('job failed:', err.message);
      await queue('POST', `/jobs/${job.id}/fail`, { workerId: WORKER_ID, error: err.message, degradasi, disk: ukurDisk.selesai() }).catch(() => {});
    }
    return false;
  } finally {
    clearInterval(hb);
    if (RESULT_MODE === 'loket') fs.rmSync(dir, { recursive: true, force: true });
  }
}

const boot = Date.now();
let lastJobAt = Date.now();
console.log('worker', WORKER_ID, 'polling', QUEUE, 'label', LABEL);
for (;;) {
  if (MAX_RUNTIME_MS && Date.now() - boot > MAX_RUNTIME_MS) { console.log('batas runtime tercapai, keluar'); break; }
  if (IDLE_EXIT_MS && Date.now() - lastJobAt > IDLE_EXIT_MS) { console.log('menganggur melewati batas, keluar supaya kuota GPU hemat'); break; }
  let job = null;
  try { ({ job } = await queue('POST', '/claim', { workerId: WORKER_ID })); }
  catch (e) { console.log('claim gagal, coba lagi:', e.message); }
  if (job) { lastJobAt = Date.now(); await processJob(job); lastJobAt = Date.now(); continue; }
  await sleep(POLL_MS);
}
