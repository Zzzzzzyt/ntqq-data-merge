import os
import sys

from util import bcolors, decrypt, get_ntqq_base_path


def export_ntdb(ntdb_path, output_path, key):
    """解密 nt_db 目录中的数据库，返回解密失败的文件名列表。

    失败时只报告错误，不把原始加密文件复制成看似明文的输出。
    """
    os.makedirs(output_path, exist_ok=True)
    failed = []
    for dbname in os.listdir(ntdb_path):
        if not dbname.endswith(".db"):
            continue
        if dbname.endswith(".backup.db"):
            continue
        print(f"{bcolors.INFO}正在解密 {dbname} ...{bcolors.ENDC}")
        dbpath = os.path.join(ntdb_path, dbname)
        dbfile = os.path.join(output_path, dbname)
        try:
            decrypt(dbpath, dbfile, key)
        except Exception as e:
            print(f"{bcolors.FAIL}解密 {dbname} 失败: {e}{bcolors.ENDC}")
            print(f"{bcolors.WARNING}未生成 {dbfile}，请检查错误信息和解密依赖后重试{bcolors.ENDC}")
            failed.append(dbname)
    return failed


def main():
    device_name = input(f"{bcolors.OKBLUE}设备名称: {bcolors.ENDC}")

    base_path = get_ntqq_base_path()
    print("你可以使用 https://github.com/artiga033/ntdb_unwrap 工具获得数据库密钥")
    key = input(f"{bcolors.OKBLUE}数据库密钥: {bcolors.ENDC}")

    output_path = f"{device_name}_export/nt_db/"
    ntdb_path = os.path.join(base_path, "nt_qq/nt_db/")
    failed = export_ntdb(ntdb_path, output_path, key)
    if failed:
        print(f"{bcolors.FAIL}以下数据库解密失败: {', '.join(failed)}{bcolors.ENDC}")
        print(f"{bcolors.FAIL}导出未完成，未对失败的数据库生成明文输出。{bcolors.ENDC}")
        sys.exit(1)


if __name__ == "__main__":
    main()
