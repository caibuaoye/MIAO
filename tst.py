import clickhouse_connect
import os
from dotenv import load_dotenv

load_dotenv()

# 请务必确保 host 为申请到的”外网地址” (如 cc-xxxx.public.clickhouse.ads.aliyuncs.com)
# 请务必确保密码正确，且 IP 已加入白名单
client = clickhouse_connect.get_client(
    host='cc-bp192bw409410g5fr.public.clickhouse.ads.aliyuncs.com',
    port=8123,
    username='root',
    password=os.getenv(“CLICKHOUSE_PASSWORD”)
)

try:
    print("正在测试与 ClickHouse 的连接...")
    # 执行一个最简单的查询
    result = client.command("SELECT version(), timezone()")
    print("✅ 连接成功！")
    print(f"服务器版本: {result[0]}")
    print(f"服务器时区: {result[1]}")
except Exception as e:
    print("❌ 连接失败，请检查以下几点：")
    print("1. 代理软件是否已完全关闭？")
    print("2. 阿里云白名单是否已填入最新的国内真实 IP？")
    print(f"错误详情: {e}")