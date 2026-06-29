import clickhouse_connect
import os
from dotenv import load_dotenv

load_dotenv()

# ⚠️ 连接配置 (请确保 host 为外网地址，且 IP 已加入阿里云白名单)
client = clickhouse_connect.get_client(
    host='cc-bp1x22hcbrhc778f1.public.clickhouse.ads.aliyuncs.com',
    port=8123,
    username='root',
    password=os.getenv("CLICKHOUSE_PASSWORD")
)

# 使用你指定的内网地址 (请确保运行代码的环境能访问该内网 OSS)
OSS_URL = 'https://ecommerce-ods-lake.oss-cn-hangzhou-internal.aliyuncs.com/ods/ecommerce_data/price.csv'
PROD_URL = 'https://ecommerce-ods-lake.oss-cn-hangzhou-internal.aliyuncs.com/ods/ecommerce_data/product.csv'
OSS_ID = os.getenv("OSS_AK")
OSS_SECRET = os.getenv("OSS_SK")

print("🚀 开始执行 ELT 全流程...")

# 1. 建立 ODS 层 (原始数据加载)
client.command("DROP TABLE IF EXISTS ods_price")
client.command("""
CREATE TABLE ods_price (
    date String, product_id String, price Float32, sales Int32
) ENGINE = MergeTree() ORDER BY (date, product_id)
""")
client.command(f"INSERT INTO ods_price SELECT * FROM s3('{OSS_URL}', '{OSS_ID}', '{OSS_SECRET}', 'CSVWithNames')")
print("✅ ODS 层建立完成。")

# 2. 建立 DWD 层 (清洗与维度关联)
# 使用 coalesce 处理关联空值，确保不会因为数据缺失而导致排序键报错
client.command("DROP TABLE IF EXISTS dwd_price_clean")
client.command(f"""
CREATE TABLE dwd_price_clean ENGINE = MergeTree() ORDER BY (date, category_id) AS 
SELECT 
    o.date AS date, 
    o.product_id AS product_id, 
    o.price AS price, 
    o.sales AS sales,
    coalesce(p.category_id, 'UNKNOWN') AS category_id 
FROM ods_price o 
LEFT JOIN (
    SELECT product_id, category_id 
    FROM s3('{PROD_URL}', '{OSS_ID}', '{OSS_SECRET}', 'CSVWithNames')
) p ON o.product_id = p.product_id
WHERE o.price > 100 AND o.price < 12000 AND o.sales > 0
""")
print("✅ DWD 层建立完成 (关联类目且已过滤异常)。")

# 3. 建立 DWS 层 (指标聚合)
# [关键修改]：ORDER BY 必须是复合主键 (date, category_id)，否则同一天不同分类会发生冲突
client.command("DROP TABLE IF EXISTS dws_price_index")
client.command("""
CREATE TABLE dws_price_index ENGINE = SummingMergeTree() ORDER BY (date, category_id) AS 
SELECT 
    date,
    category_id,
    sum(price * sales) / sum(sales) AS weighted_avg_price,
    sum(sales) AS total_sales
FROM dwd_price_clean
GROUP BY date, category_id
""")
print("✅ DWS 层建立完成，分类聚合指数已计算完毕。")