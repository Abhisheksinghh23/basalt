// Minimal in-memory POSIX-like filesystem for Go's js/wasm runtime (globalThis.fs).
// Must be loaded before wasm_exec.js. Data lives only in this page's memory.
(() => {
  const C = { O_RDONLY: 0, O_WRONLY: 1, O_RDWR: 2, O_CREAT: 64, O_EXCL: 128, O_TRUNC: 512, O_APPEND: 1024, O_DIRECTORY: 65536 };
  const err = (code, msg) => { const e = new Error(code + ": " + (msg || "")); e.code = code; return e; };
  let ino = 1;
  const mk = (dir) => ({ ino: ino++, dir, data: dir ? null : new Uint8Array(0), size: 0, kids: dir ? new Map() : null, mode: dir ? 0o40755 : 0o100644, mtime: Date.now() });
  const root = mk(true);
  const norm = (p) => { const out = []; for (const s of p.split("/")) { if (!s || s === ".") continue; if (s === "..") out.pop(); else out.push(s); } return out; };
  const lookup = (p) => { let n = root; for (const s of norm(p)) { if (!n.dir) throw err("ENOTDIR", p); n = n.kids.get(s); if (!n) throw err("ENOENT", p); } return n; };
  const parent = (p) => { const parts = norm(p); const name = parts.pop(); let n = root; for (const s of parts) { n = n.kids.get(s); if (!n) throw err("ENOENT", p); if (!n.dir) throw err("ENOTDIR", p); } return [n, name]; };
  const fds = new Map(); let nextFd = 3;
  const dec = new TextDecoder(); let outBuf = "";
  const stat = (n) => ({ dev: 1, ino: n.ino, mode: n.mode, nlink: 1, uid: 0, gid: 0, rdev: 0, size: n.dir ? 4096 : n.size, blksize: 4096, blocks: Math.ceil(n.size / 512), atimeMs: n.mtime, mtimeMs: n.mtime, ctimeMs: n.mtime, isDirectory() { return n.dir; } });
  const wrap = (f) => (...a) => { const cb = a.pop(); let r; try { r = f(...a); } catch (e) { return cb(e); } cb(null, r); };
  const grow = (n, need) => { if (need > n.data.length) { const d = new Uint8Array(Math.max(need, n.data.length * 2, 64)); d.set(n.data.subarray(0, n.size)); n.data = d; } };
  const writeAt = (f, buf, off, len, pos) => {
    if (f.std) { outBuf += dec.decode(buf.subarray(off, off + len)); const i = outBuf.lastIndexOf("\n"); if (i >= 0) { (globalThis.basaltLog || console.log)(outBuf.slice(0, i)); outBuf = outBuf.slice(i + 1); } return len; }
    const n = f.node; if (n.dir) throw err("EISDIR");
    let p = pos == null ? (f.flags & C.O_APPEND ? n.size : f.pos) : pos;
    grow(n, p + len); n.data.set(buf.subarray(off, off + len), p); n.size = Math.max(n.size, p + len); n.mtime = Date.now();
    if (pos == null) f.pos = p + len; return len;
  };
  globalThis.fs = {
    constants: C,
    writeSync(fd, buf) { return writeAt(fds.get(fd), buf, 0, buf.length, null); },
    write: (fd, buf, off, len, pos, cb) => { let r; try { r = writeAt(fds.get(fd) || (() => { throw err("EBADF"); })(), buf, off, len, pos); } catch (e) { return cb(e); } cb(null, r); },
    read: (fd, buf, off, len, pos, cb) => { try { const f = fds.get(fd); if (!f) throw err("EBADF"); if (f.std) return cb(null, 0); const n = f.node; if (n.dir) throw err("EISDIR"); const p = pos == null ? f.pos : pos; const k = Math.max(0, Math.min(len, n.size - p)); buf.set(n.data.subarray(p, p + k), off); if (pos == null) f.pos = p + k; cb(null, k); } catch (e) { cb(e); } },
    open: wrap((path, flags, mode) => {
      let n; const [par, name] = parent(path);
      if (norm(path).length === 0) n = root; else n = par.kids.get(name);
      if (n && (flags & C.O_CREAT) && (flags & C.O_EXCL)) throw err("EEXIST", path);
      if (!n) { if (!(flags & C.O_CREAT)) throw err("ENOENT", path); n = mk(false); n.mode = 0o100000 | (mode & 0o777); par.kids.set(name, n); }
      if (n.dir && (flags & 3) !== 0) throw err("EISDIR", path);
      if ((flags & C.O_TRUNC) && !n.dir) { n.size = 0; }
      const fd = nextFd++; fds.set(fd, { node: n, pos: 0, flags }); return fd;
    }),
    close: wrap((fd) => { if (!fds.delete(fd)) throw err("EBADF"); }),
    fsync: wrap((fd) => { if (!fds.has(fd)) throw err("EBADF"); }),
    fdatasync: wrap(() => {}),
    fstat: wrap((fd) => { const f = fds.get(fd); if (!f) throw err("EBADF"); return f.std ? { ...stat(mk(false)), mode: 0o20620 } : stat(f.node); }),
    stat: wrap((p) => stat(lookup(p))), lstat: wrap((p) => stat(lookup(p))),
    mkdir: wrap((p, mode) => { const [par, name] = parent(p); if (par.kids.has(name)) throw err("EEXIST", p); const d = mk(true); d.mode = 0o40000 | (mode & 0o777); par.kids.set(name, d); }),
    readdir: wrap((p) => { const n = lookup(p); if (!n.dir) throw err("ENOTDIR", p); return [...n.kids.keys()]; }),
    rename: wrap((a, b) => { const [pa, na] = parent(a); const n = pa.kids.get(na); if (!n) throw err("ENOENT", a); const [pb, nb] = parent(b); pa.kids.delete(na); pb.kids.set(nb, n); }),
    unlink: wrap((p) => { const [par, name] = parent(p); const n = par.kids.get(name); if (!n) throw err("ENOENT", p); if (n.dir) throw err("EISDIR", p); par.kids.delete(name); }),
    rmdir: wrap((p) => { const [par, name] = parent(p); const n = par.kids.get(name); if (!n) throw err("ENOENT", p); if (!n.dir) throw err("ENOTDIR", p); if (n.kids.size) throw err("ENOTEMPTY", p); par.kids.delete(name); }),
    ftruncate: wrap((fd, len) => { const n = fds.get(fd).node; grow(n, len); if (len > n.size) n.data.fill(0, n.size, len); n.size = len; }),
    truncate: wrap((p, len) => { const n = lookup(p); grow(n, len); if (len > n.size) n.data.fill(0, n.size, len); n.size = len; }),
    chmod: wrap(() => {}), fchmod: wrap(() => {}), chown: wrap(() => {}), fchown: wrap(() => {}), lchown: wrap(() => {}), utimes: wrap(() => {}),
    readlink: wrap((p) => { throw err("EINVAL", p); }), link: wrap(() => { throw err("ENOSYS"); }), symlink: wrap(() => { throw err("ENOSYS"); }),
  };
  fds.set(0, { std: true }); fds.set(1, { std: true }); fds.set(2, { std: true });
})();
