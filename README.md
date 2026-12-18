# NTQQ 聊天记录导出/合并/写入

导出/合并/写入NTQQ聊天记录和本地文件

参考文献: [https://qqbackup.github.io/QQDecrypt/](https://qqbackup.github.io/QQDecrypt/)

NTQQ的FTS5全文搜索用了专有的`pinyin_letter` tokenizer，没法离线重建，只能SQLite注入一个触发器让QQ自己重建了😅

附赠小工具`export_fav_emoji.py`，可以导出收藏的表情，不需要解密数据库🤓👍

### 导出行为与失败条件

- 加解密全部通过 Python 库在进程内完成；先跳过原始文件的 1024 字节 QQ 头，把正文（以及存在时的同名 `-wal`）只读复制到输出目录下的隐藏临时目录。原始加密库、`-wal` 和实际 QQ 数据不会被写入或删除。
- 小库按原参数（4096 字节页、4000 轮、HMAC-SHA1，必要时自动回退 HMAC-SHA512）直接导出。
- 超过约 1 GiB 的库：剥离 QQ 头后标准 SQLite 把第 262145 页当作保留页，而 QQ 布局的数据在同号页上。解码器会先用 `sqlcipher3` 执行 `PRAGMA quick_check(1)` 找引用，确认第 262144 页全零后，把第 262145 页的密文与 IV 搬到第 262144 页、重算 HMAC，并用 `cryptography` 解密/改写/重新加密父页中的 cell 或右子指针，最后用 `sqlcipher3` 的 `sqlcipher_export` 导出标准明文库。[见讨论](https://github.com/orgs/QQBackup/discussions/92)
- 原生 `sqlcipher3` 的 `quick_check(1)` 一次只返回首条错误报告，因此迁移后会再次复查临时副本；若仍报告锁页引用，则按多处引用处理并放弃导出。锁页只在空闲列表出现时跳过迁移；若锁页是根页、被多处引用、位于溢出链中，或前一页并非全零，解码器会**放弃并报错**，不会产出看似成功的半成品。
- 密钥错误、缺少 `sqlcipher3`/`cryptography`、空间不足、`sqlcipher_export` 或 AES 操作失败都会抛出错误；导出成功前不会替换目标文件，失败时不会留下隐藏临时目录或半成品，已有的同名输出保持不变。
- `export.py` 现在会明确打印失败原因并继续处理其他数据库，最后以非零退出码结束；它**不再**在解密失败时把原始加密文件直接复制成导出目录里的同名 `.db`。
- 临时副本和正在导出的明文都放在输出目录内，请预留至少能容纳“源库大小 + 导出明文大小”的空间（大库导出还需要额外一些时间）。已经存在的同名输出会被跳过，而不是重新解密。
- 带 `-wal` 的库会把尚未 checkpoint 的提交合并进最终导出的单个明文库，不把 `-wal` 留在输出目录。

### 来源与许可

`ntqq_decrypt.py` 的解密核心拆用自 [miniyu157/qq-dump](https://github.com/miniyu157/qq-dump) 提交 [`ac7dbb8aee5b29d0c0c4e82743c4927a5febd24f`](https://github.com/miniyu157/qq-dump/blob/ac7dbb8aee5b29d0c0c4e82743c4927a5febd24f/cli/decrypt_db.py) 的 `cli/decrypt_db.py`（MIT）。已去掉其命令行/密钥规则解析层，并把上游的 `sqlcipher`/`openssl` CLI 调用替换为 PyPI 的 `sqlcipher3` 绑定与 `cryptography`。原版权声明与 MIT 许可全文保留在 [`THIRD_PARTY_LICENSES/qq-dump-MIT.txt`](THIRD_PARTY_LICENSES/qq-dump-MIT.txt)。

## 使用方法

暂时只支持Windows，有意向者可以实现其他OS支持。

**请保证硬盘空间足够！**

**请保证从导出之前到导入完成之后QQ都不在运行！！**

**数据损坏等后果自负！！！**

0. 用 [ntdb_unwrap](https://github.com/artiga033/ntdb_unwrap) （或其他神秘手法）获取密钥。

1. `git clone` 本项目，`pip install -r requirements.txt` 安装依赖。

2. 在*要导出的设备*上运行 `export.py`，输入密钥，给你的设备取一个名字，等待解密完成。导出的数据库会保存在 `<你输入的设备名>_export` 文件夹中。

3. （可选）在*要导出的设备*上运行 `export_files.py`，导出本地文件（可能很多，可以自行删除不需要的文件）。导出的文件会保存在 `<你输入的设备名>_export` 文件夹中。

4. 想办法将`<你输入的设备名>_export`传输到*要导入的设备*上，并放在项目目录下。

5. 在*要导入的设备*上运行 `export.py`，输入密钥，给你的设备取另一个名字，等待解密完成。

6. 在*要导入的设备*上运行 `merge.py`，输入你取的两个设备名，合并结果会直接写入`<合并目标>_export`，同时生成需要传输的文件写入`<合并源>_export/*.txt`。

7. 在*要导入的设备*上运行 `import.py`，输入密钥，输入合并后的设备名，重新加密写入NTQQ数据目录。 **（请再次保证QQ不在运行！）（做好备份，造成数据损坏后果自负！！！）**

8. 打开QQ，确认数据没有损坏。此时聊天记录本身已经导入完成；删除NTQQ数据目录下的`*.backup.db`备份文件。

9. 在*要导入的设备*上运行 `inject_rebuild_trigger.py`，输入密钥，注入重建触发器。 **（请再次保证QQ不在运行！）（做好备份，造成数据损坏后果自负！！！）**

10. 在文件传输助手、任意私聊、任意群聊中各发送一次`__trigger_fts_rebuild__`，触发全文搜索索引重建。 **（可能会使QQ卡顿一段时间）**

11. 确认新合并的聊天记录也可以搜索到；删除NTQQ数据目录下的`*.backup.db`备份文件

12. 在*要导入的设备*上运行 `inject_rebuild_trigger.py`，输入密钥，删除重建触发器。 **（请再次保证QQ不在运行！）（做好备份，造成数据损坏后果自负！！！）**

13. 打开QQ，确认数据没有损坏；删除NTQQ数据目录下的`*.backup.db`备份文件

14. （可选）在*要导入的设备*上运行 `import_files.py`，输入**合并源**设备名，将之前导出的文件复制到本地NTQQ图片数据目录。

15. 打开QQ，检查导入的聊天记录中图片是否能显示

16. WIN! 🎉🎉🎉

## 实现原理

自己读代码吧😅，也就SQLite注入部分逆天一点
