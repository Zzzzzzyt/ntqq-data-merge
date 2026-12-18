"""NTQQ 加密数据库的解密与明文导出（只读解密，不包含写回）。

本文件的核心算法取自 miniyu157/qq-dump 提交
ac7dbb8aee5b29d0c0c4e82743c4927a5febd24f 中的 cli/decrypt_db.py：
https://github.com/miniyu157/qq-dump/blob/ac7dbb8aee5b29d0c0c4e82743c4927a5febd24f/cli/decrypt_db.py

Copyright (c) 2025-2026 Yumeka <miniyu157@163.com>
SPDX-License-Identifier: MIT
原始许可全文见 THIRD_PARTY_LICENSES/qq-dump-MIT.txt。

相对于上述提交的修改：
- 只提取解密/导出所需的常量与函数，去掉命令行参数、密钥规则解析和帮助文本等 CLI 层；
- 把上游对 ``sqlcipher`` CLI 的调用改为 PyPI 的 ``sqlcipher3`` 绑定，把对 ``openssl`` CLI 的调用
  改为 PyPI 的 ``cryptography``（AES-256-CBC、无填充）；
- 保留 ``db_decrypt()`` 作为唯一对外入口，由 ``util.decrypt()`` 与 ``export.py`` 调用。

全部依赖都来自 PyPI：``sqlcipher3``（自带 SQLCipher）、``cryptography``；PBKDF2 与 HMAC 使用标准库。
"""

import hashlib
import hmac
import os
import re
import shutil
import struct
import sys
import tempfile
import threading
import time
from pathlib import Path

try:
    from sqlcipher3 import dbapi2 as sqlcipher
except ImportError:  # pragma: no cover - 正常安装 requirements.txt 后不会发生
    sqlcipher = None

from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

__all__ = ["db_decrypt"]

_SQLCIPHER_ERROR = sqlcipher.Error if sqlcipher is not None else RuntimeError

# 明文文件头长度与 cipher_page_size
HEADER_SIZE = 1024
PAGE_SIZE = 4096
SALT_SIZE = 16
IV_SIZE = 16

# SQLite 把文件偏移 2^30 所在的整页留给文件锁。QQ 的文件带 1024 字节明文头，留空的是第 262144 页；
# 剥头后 SQLite 改认 262145 为锁页，而这一页存着真实数据，读到即报 database disk image is malformed。
LOCK_PAGE = 0x40000000 // PAGE_SIZE + 1

# HMAC 算法 -> (页尾保留字节, 摘要名, 摘要长度)；保留字节为 IV 加摘要向 16 字节对齐
PAGE_CIPHER = {"HMAC_SHA1": (48, "sha1", 20), "HMAC_SHA512": (80, "sha512", 64)}

KDF_ITER = 4000
HMAC_KDF_ITER = 2

# 复制与导出超过 PROGRESS_DELAY 秒后开始输出进度，此后每隔 PROGRESS_INTERVAL 秒刷新一次
PROGRESS_DELAY = 3
PROGRESS_INTERVAL = 1
COPY_CHUNK = 16 * 1024 * 1024
MIB = 1024 * 1024

# quick_check 对锁页的报告: 带 Tree 前缀时父指针位于某个 cell 或页头的右子指针，
# Freelist 前缀表示锁页在空闲列表，无前缀表示锁页是根页
LOCK_REF = f"2nd reference to page {LOCK_PAGE}"
LOCK_REF_RE = re.compile(rf"page (\d+) (?:cell (\d+)|(right child)): {LOCK_REF}$")


def log(msg: str) -> None:
    print(msg, file=sys.stderr)


def progress(msg: str) -> None:
    """终端中原地刷新当前行；非终端时逐行输出，避免日志文件中堆成一行"""
    if sys.stderr.isatty():
        print(f"\r\x1b[2K{msg}", end="", file=sys.stderr, flush=True)
    else:
        log(msg)


def end_progress(reported: bool) -> None:
    """为原地刷新的进度行补上换行，后续日志另起一行"""
    if reported and sys.stderr.isatty():
        print(file=sys.stderr)


def _require_sqlcipher() -> None:
    if sqlcipher is None:
        raise RuntimeError("缺少 sqlcipher3 依赖，请先执行 pip install -r requirements.txt")


def _connect(db_path: str | Path, key: str, hmac_algorithm: str):
    """按 NTQQ/上游 qq-dump 的参数打开 SQLCipher 库（尚未触发首次读取）"""
    _require_sqlcipher()
    conn = sqlcipher.connect(str(db_path))
    try:
        key_sql = key.replace("'", "''")
        conn.execute(f"PRAGMA key = '{key_sql}';")
        conn.execute(f"PRAGMA kdf_iter = {KDF_ITER};")
        conn.execute(f"PRAGMA cipher_hmac_algorithm = {hmac_algorithm};")
        conn.execute(f"PRAGMA cipher_page_size = {PAGE_SIZE};")
        conn.execute("PRAGMA cipher_default_kdf_algorithm = PBKDF2_HMAC_SHA512;")
        # 密钥错误等校验失败由 resolve_hmac_algorithm 转成可读异常；避免 SQLCipher 再向 stderr 打印内部日志
        conn.execute("PRAGMA cipher_log_level = NONE;")
    except Exception:
        conn.close()
        raise
    return conn


def resolve_hmac_algorithm(tmp_path: str, key: str, hmac_algorithm: str, *, verbose: bool = False) -> str:
    """验证密钥并返回可用的 HMAC 算法；失败时抛出可读的解密校验错误"""
    fallback = "HMAC_SHA512" if hmac_algorithm == "HMAC_SHA1" else "HMAC_SHA1"
    last_error = None
    for algorithm in (hmac_algorithm, fallback):
        if verbose and algorithm != hmac_algorithm:
            log(f"{hmac_algorithm} 解密校验失败，正在尝试 {algorithm} ...")
        conn = None
        try:
            conn = _connect(tmp_path, key, algorithm)
            conn.execute("SELECT count(*) FROM sqlite_master;").fetchone()
            return algorithm
        except _SQLCIPHER_ERROR as exc:
            last_error = exc
        finally:
            if conn is not None:
                conn.close()
    raise RuntimeError(f"解密校验失败: {last_error}")


def copy_body(db_path: Path, tmp_path: str, header_size: int = HEADER_SIZE) -> None:
    """复制剥除文件头后的内容；进度按已复制字节计算，总量确定"""
    total = db_path.stat().st_size - header_size
    copied = 0
    next_report = time.monotonic() + PROGRESS_DELAY
    reported = False
    try:
        with db_path.open("rb") as src, open(tmp_path, "wb") as dst:
            src.seek(header_size)
            while chunk := src.read(COPY_CHUNK):
                dst.write(chunk)
                copied += len(chunk)
                if time.monotonic() >= next_report:
                    progress(f"已复制 {copied / MIB:.0f} / {total / MIB:.0f} MiB ({copied / total:.0%})")
                    reported = True
                    next_report += PROGRESS_INTERVAL
    finally:
        end_progress(reported)


def export_plaintext(tmp_path: str, out_path: str, key: str, hmac_algorithm: str, src_size: int) -> None:
    """用 sqlcipher3 的 sqlcipher_export 导出明文库，并在导出期间近似报告已写入大小"""
    conn = _connect(tmp_path, key, hmac_algorithm)
    stop = threading.Event()
    reported = threading.Event()

    def monitor() -> None:
        next_report = time.monotonic() + PROGRESS_DELAY
        while not stop.wait(0.2):
            now = time.monotonic()
            if now >= next_report:
                written = os.path.getsize(out_path) if os.path.exists(out_path) else 0
                progress(f"已写入 {written / MIB:.0f} MiB / 源库 {src_size / MIB:.0f} MiB")
                reported.set()
                next_report = now + PROGRESS_INTERVAL

    thread = threading.Thread(target=monitor, name="ntqq-export-progress", daemon=True)
    try:
        conn.execute("PRAGMA synchronous=OFF")
        conn.execute("PRAGMA temp_store=MEMORY")
        conn.execute("PRAGMA journal_mode=OFF")
        out_sql = out_path.replace("'", "''")
        conn.execute(f"ATTACH DATABASE '{out_sql}' AS plaintext KEY '';")
        thread.start()
        conn.execute("SELECT sqlcipher_export('plaintext');").fetchall()
        conn.execute("DETACH DATABASE plaintext;")
        conn.commit()
    finally:
        stop.set()
        if thread.is_alive():
            thread.join(timeout=1)
        end_progress(reported.is_set())
        conn.close()


def derive_keys(passphrase: str, salt: bytes) -> tuple[bytes, bytes]:
    """主密钥取自口令与 salt，HMAC 密钥由主密钥与按 SQLCipher 默认掩码 0x3A 异或后的 salt 派生"""
    key = hashlib.pbkdf2_hmac("sha512", passphrase.encode(), salt, KDF_ITER, 32)
    hmac_salt = bytes(byte ^ 0x3A for byte in salt)
    return key, hashlib.pbkdf2_hmac("sha512", key, hmac_salt, HMAC_KDF_ITER, 32)


def page_mac(raw: bytes, pgno: int, hmac_key: bytes, hmac_algorithm: str) -> bytes:
    """页尾摘要覆盖密文、IV 与页号，因此迁页必须重算"""
    reserve, digest, mac_size = PAGE_CIPHER[hmac_algorithm]
    start = SALT_SIZE if pgno == 1 else 0
    return hmac.new(hmac_key, raw[start : PAGE_SIZE - reserve + IV_SIZE] + pgno.to_bytes(4, "little"), digest).digest()[:mac_size]


def aes_cbc(flag: str, key: bytes, iv: bytes, data: bytes) -> bytes:
    """AES-256-CBC 加/解密，无填充；由 cryptography 在进程内完成，不调用 openssl CLI"""
    if len(key) != 32 or len(iv) != 16:
        raise ValueError("AES-256-CBC 需要 32 字节 key 和 16 字节 IV")
    if len(data) % 16:
        raise ValueError("无填充 AES-CBC 的输入长度必须是 16 的倍数")
    cipher = Cipher(algorithms.AES(key), modes.CBC(iv))
    if flag == "-d":
        context = cipher.decryptor()
    elif flag == "-e":
        context = cipher.encryptor()
    else:
        raise ValueError(f"不支持的 AES 方向: {flag}")
    return context.update(data) + context.finalize()


def read_page(handle, pgno: int) -> bytes:
    handle.seek((pgno - 1) * PAGE_SIZE)
    return handle.read(PAGE_SIZE)


def write_page(handle, pgno: int, raw: bytes) -> None:
    handle.seek((pgno - 1) * PAGE_SIZE)
    handle.write(raw)


def quick_check(tmp_path: str, key: str, hmac_algorithm: str) -> list[str]:
    """运行 ``PRAGMA quick_check(1)`` 并返回首条报告的各行。

    原生 sqlcipher3 遇到这类损坏时只有带数量限制的 quick_check 会返回错误行；
    不带限制的版本会直接抛出 DatabaseError。连接关闭后 SQLite 会把副本的 WAL 合并回主文件。
    """
    conn = _connect(tmp_path, key, hmac_algorithm)
    try:
        try:
            rows = conn.execute("PRAGMA quick_check(1);").fetchall()
        except _SQLCIPHER_ERROR as exc:
            raise RuntimeError(f"PRAGMA quick_check 失败: {exc}") from exc
    finally:
        conn.close()
    lines = []
    for row in rows:
        for value in row:
            if value is not None:
                lines.extend(part.strip() for part in str(value).splitlines() if part.strip())
    return lines


def relocate_lock_page(tmp_path: str, key: str, hmac_algorithm: str, *, verbose: bool = False) -> None:
    """把锁页上的数据迁到 QQ 留空的前一页，并改写指向它的父指针；锁页是根页或位于溢出链时放弃导出"""
    if verbose:
        log("正在检查锁页引用 ...")
    refs = [line for line in quick_check(tmp_path, key, hmac_algorithm) if line.endswith(LOCK_REF)]
    if not refs:
        if verbose:
            log("未发现锁页引用，跳过迁移")
        return
    if len(refs) > 1:
        raise RuntimeError(f"锁页 {LOCK_PAGE} 被多处引用，放弃导出")
    if refs[0].startswith("Freelist: "):
        if verbose:
            log("锁页位于空闲列表，导出不会读取，跳过迁移")
        return
    found = LOCK_REF_RE.search(refs[0])
    if found is None:
        raise RuntimeError(f"锁页 {LOCK_PAGE} 是表或索引的根页，暂不支持迁移，放弃导出")
    parent = int(found.group(1))
    cell = None if found.group(3) else int(found.group(2))

    reserve, _, mac_size = PAGE_CIPHER[hmac_algorithm]
    body = PAGE_SIZE - reserve
    mac_at = body + IV_SIZE
    with open(tmp_path, "r+b") as handle:
        handle.seek(0)
        aes_key, hmac_key = derive_keys(key, handle.read(SALT_SIZE))

        if read_page(handle, LOCK_PAGE - 1) != bytes(PAGE_SIZE):
            raise RuntimeError(f"页 {LOCK_PAGE - 1} 并非空页，放弃导出")

        if verbose:
            log(f"正在将锁页 {LOCK_PAGE} 迁移至页 {LOCK_PAGE - 1}，并更新父页 {parent} 的引用 ...")
        # 密文与 IV 原样复制，AES-CBC 只依赖页内的 IV，页号仅进入摘要
        moved = read_page(handle, LOCK_PAGE)
        write_page(handle, LOCK_PAGE - 1, moved[:mac_at] + page_mac(moved, LOCK_PAGE - 1, hmac_key, hmac_algorithm) + moved[mac_at + mac_size :])

        raw = read_page(handle, parent)
        # 第 1 页的前 16 字节存放 salt，不参与加密；b-tree 页头位于 100 字节的数据库文件头之后
        start, hdr = (SALT_SIZE, 100) if parent == 1 else (0, 0)
        iv = raw[body:mac_at]
        plain = bytes(start) + aes_cbc("-d", aes_key, iv, raw[start:body])
        offset = hdr + 8 if cell is None else struct.unpack_from(">H", plain, hdr + 12 + 2 * cell)[0]
        # cell 前缀的报告也可能来自该 cell 的溢出链，此时父页是叶子页，或该位置不是子页指针
        if plain[hdr] not in (0x02, 0x05) or struct.unpack_from(">I", plain, offset)[0] != LOCK_PAGE:
            raise RuntimeError(f"锁页 {LOCK_PAGE} 位于页 {parent} 的溢出链，暂不支持迁移，放弃导出")
        patched = plain[:offset] + struct.pack(">I", LOCK_PAGE - 1) + plain[offset + 4 :]
        encrypted = raw[:start] + aes_cbc("-e", aes_key, iv, patched[start:]) + iv
        write_page(handle, parent, encrypted + page_mac(encrypted, parent, hmac_key, hmac_algorithm) + raw[mac_at + mac_size :])

    # sqlcipher3 的 quick_check(1) 一次只返回首条报告，无法像 CLI 一样一次列出全部引用；
    # 先按单个引用迁移，再复查改过的临时副本，若仍报锁页引用说明原库存在多处引用，放弃导出。
    remaining = [line for line in quick_check(tmp_path, key, hmac_algorithm) if line.endswith(LOCK_REF)]
    if remaining:
        raise RuntimeError(f"锁页 {LOCK_PAGE} 被多处引用，放弃导出")


def make_work_dir(db_path: Path, out_path: str) -> Path:
    """校验输出路径与剩余空间，在输出目录下创建隐藏临时目录并返回；由调用方删除"""
    if Path(out_path).resolve() == db_path.resolve():
        raise ValueError("输出路径不能与源数据库相同")
    if Path(out_path).is_dir():
        raise ValueError("输出路径是目录，拒绝覆盖")
    size = db_path.stat().st_size
    out_dir = Path(out_path).parent
    out_dir.mkdir(parents=True, exist_ok=True)
    free = shutil.disk_usage(out_dir).free
    if free < size:
        raise RuntimeError(f"输出目录空间不足: 临时副本需要 {size / MIB:.0f} MiB，可用 {free / MIB:.0f} MiB")
    return Path(tempfile.mkdtemp(dir=out_dir, prefix=f".{Path(out_path).name}."))


def db_decrypt(db_path: Path | str, out_path: str, key: str, hmac_algorithm: str = "HMAC_SHA1", *, verbose: bool = False) -> None:
    """解密 db_path 及其 -wal 到 out_path；剥头副本与导出中的库放在输出目录下的隐藏临时目录，导出成功后才替换 out_path。

    db_path 是带 1024 字节 QQ 文件头的加密库。成功后 out_path 是标准布局的明文 SQLite 库；
    任何一步失败都会抛出错误，并保留输出目录中已有的同名文件不变。
    """
    db_path = Path(db_path)
    _require_sqlcipher()
    size = db_path.stat().st_size
    has_lock_page = size >= HEADER_SIZE + LOCK_PAGE * PAGE_SIZE
    if has_lock_page and verbose:
        log("数据库超过 1 GiB，准备临时副本并检查锁页 ...")

    work = make_work_dir(db_path, out_path)
    tmp_path, tmp_out = str(work / "body"), str(work / "out")
    wal = db_path.with_name(f"{db_path.name}-wal")
    try:
        copy_body(db_path, tmp_path)
        # QQ 尚未 checkpoint 的提交仍在 WAL 中，副本带上它，sqlcipher 读取时才能看到最新数据
        if wal.is_file():
            shutil.copyfile(wal, f"{tmp_path}-wal")
        hmac_algorithm = resolve_hmac_algorithm(tmp_path, key, hmac_algorithm, verbose=verbose)

        if has_lock_page:
            relocate_lock_page(tmp_path, key, hmac_algorithm, verbose=verbose)

        export_plaintext(tmp_path, tmp_out, key, hmac_algorithm, size)
        os.replace(tmp_out, out_path)
    finally:
        shutil.rmtree(work)
