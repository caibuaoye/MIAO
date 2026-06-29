import oss2
import os
import sys
import time
from dotenv import load_dotenv

load_dotenv()

ACCESS_KEY_ID = os.getenv("OSS_AK")
ACCESS_KEY_SECRET = os.getenv("OSS_SK")
ENDPOINT = 'oss-cn-hangzhou.aliyuncs.com'
BUCKET_NAME = 'ecommerce-ods-lake'

auth = oss2.Auth(ACCESS_KEY_ID, ACCESS_KEY_SECRET)
bucket = oss2.Bucket(auth, ENDPOINT, BUCKET_NAME)

files_to_upload = ['category.csv', 'product.csv', 'price.csv']


# 进度条回调函数
def percentage(consumed_bytes, total_bytes):
    if total_bytes:
        rate = int(100 * (float(consumed_bytes) / float(total_bytes)))
        print(f'\r当前上传进度: {rate}% ', end='')
        sys.stdout.flush()


# [核心黑科技]：创建一个本地文件夹用来存“断点记录”
# 这样即便断网报错，重新运行也会直接从断开的地方继续传！
store = oss2.ResumableStore(root='./oss_resume_record')

for file in files_to_upload:
    oss_path = f"ods/ecommerce_data/{file}"

    if not os.path.exists(file):
        print(f"❌ 找不到文件 {file}")
        continue

    file_size_mb = os.path.getsize(file) / (1024 * 1024)
    print(f"\n🚀 开始上传 {file} (大小: {file_size_mb:.2f} MB)...")

    # 加入自动重试机制
    # 把最大重试次数提高到 10 次
    max_retries = 10
    for attempt in range(max_retries):
        try:
            oss2.resumable_upload(
                bucket,
                oss_path,
                file,
                store=store,
                # 【极端求稳配置】
                multipart_threshold=2 * 1024 * 1024,  # 超过 2MB 就分片
                part_size=1 * 1024 * 1024,  # 把每个切片缩小到 1MB (原来是 5MB)
                num_threads=1,  # 【关键】关掉并发，改为单线程上传
                progress_callback=percentage
            )
            print(f"\n✅ 成功上传 {file} 到 OSS 数据湖: {oss_path}")
            break  # 成功则跳出重试循环

        except Exception as e:
            print(f"\n⚠️ 上传中断 (第 {attempt + 1} 次尝试): {e}")
            if attempt < max_retries - 1:
                print("⏳ 等待 3 秒后自动重试并从断点继续上传...")
                time.sleep(3)
            else:
                print("❌ 重试次数已耗尽，请检查网络是否稳定！")

print("\n🎉 所有数据湖同步完成，请继续执行 3_clickhouse_elt.py！")