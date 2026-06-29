"""
================================================================================
Stage 4: 自动部署至 ClickHouse 与可视化服务
================================================================================
用法:
  python deploy.py --step upload       # 上传数据至 OSS
  python deploy.py --step elt          # 执行 ClickHouse ELT
  python deploy.py --step visualize    # 生成可视化图表
  python deploy.py --step all          # 全流程部署
================================================================================
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime

import oss2
import clickhouse_connect
import matplotlib
matplotlib.use("Agg")  # 无 GUI 后端，适合 CI/CD 环境
import matplotlib.pyplot as plt
import pandas as pd
from dotenv import load_dotenv

# 尝试加载本地 .env (本地开发用)，CI 环境通过 env 注入
load_dotenv()

# ─── 配置 ─────────────────────────────────────────────
OSS_ENDPOINT = os.environ.get("OSS_ENDPOINT", "oss-cn-hangzhou.aliyuncs.com")
OSS_BUCKET = os.environ.get("OSS_BUCKET", "ecommerce-ods-lake")
OSS_PROD_PREFIX = os.environ.get("OSS_PROD_PREFIX", "ods/ecommerce_data")
OSS_AK = os.environ.get("OSS_AK")
OSS_SK = os.environ.get("OSS_SK")

CLICKHOUSE_HOST = os.environ.get(
    "CLICKHOUSE_HOST", "cc-bp1x22hcbrhc778f1.public.clickhouse.ads.aliyuncs.com"
)
CLICKHOUSE_PORT = int(os.environ.get("CLICKHOUSE_PORT", "8123"))
CLICKHOUSE_USER = os.environ.get("CLICKHOUSE_USER", "root")
CLICKHOUSE_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD")

# OSS 内网地址 (ClickHouse 可通过内网高速读取)
OSS_INTERNAL = f"https://{OSS_BUCKET}.oss-cn-hangzhou-internal.aliyuncs.com"


class Deployer:
    """生产环境部署器"""

    def __init__(self):
        self.report = {
            "deploy_time": datetime.now().isoformat(),
            "steps": {},
        }
        self.oss_bucket = None
        self.ch_client = None

    def connect(self):
        """建立连接"""
        print("🔗 建立 OSS 和 ClickHouse 连接...")

        if not OSS_AK or not OSS_SK:
            print("❌ OSS 凭证缺失")
            sys.exit(1)
        if not CLICKHOUSE_PASSWORD:
            print("❌ ClickHouse 密码缺失")
            sys.exit(1)

        self.oss_auth = oss2.Auth(OSS_AK, OSS_SK)
        self.oss_bucket = oss2.Bucket(self.oss_auth, OSS_ENDPOINT, OSS_BUCKET)

        self.ch_client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST,
            port=CLICKHOUSE_PORT,
            username=CLICKHOUSE_USER,
            password=CLICKHOUSE_PASSWORD,
        )
        print("✅ 连接成功\n")

    # ─── Step 1: 上传 OSS ─────────────────────────────

    def step_upload(self):
        """上传数据文件至阿里云 OSS 数据湖"""
        print("=" * 60)
        print("☁️ Step 1/3: 上传数据至 OSS 数据湖")
        print("=" * 60)

        files_to_upload = ["category.csv", "product.csv", "price.csv"]
        results = {}

        for file in files_to_upload:
            if not os.path.exists(file):
                print(f"⚠️ {file} 不存在，跳过")
                results[file] = "skipped"
                continue

            file_size_mb = os.path.getsize(file) / (1024 * 1024)
            oss_path = f"{OSS_PROD_PREFIX}/{file}"

            print(f"\n🚀 上传 {file} ({file_size_mb:.2f} MB) → oss://{OSS_BUCKET}/{oss_path}")

            start = time.time()
            max_retries = 5

            for attempt in range(max_retries):
                try:
                    # 大文件使用分片上传，小文件直接上传
                    if file_size_mb > 5:
                        oss2.resumable_upload(
                            self.oss_bucket, oss_path, file,
                            store=oss2.ResumableStore(root="./oss_resume_record"),
                            multipart_threshold=2 * 1024 * 1024,
                            part_size=1 * 1024 * 1024,
                            num_threads=3,  # CI 环境适度并发
                        )
                    else:
                        self.oss_bucket.put_object_from_file(oss_path, file)

                    elapsed = time.time() - start
                    speed = file_size_mb / elapsed if elapsed > 0 else 0
                    print(f"✅ {file} 上传成功 ({elapsed:.1f}s, {speed:.1f} MB/s)")
                    results[file] = "success"
                    break
                except Exception as e:
                    print(f"⚠️ 第 {attempt+1} 次尝试失败: {e}")
                    if attempt < max_retries - 1:
                        print("⏳ 等待 5 秒后重试...")
                        time.sleep(5)
                    else:
                        print(f"❌ {file} 上传失败，重试耗尽")
                        results[file] = "failed"

        self.report["steps"]["upload"] = results

        # 验证上传
        print("\n📋 验证 OSS 文件...")
        for file in files_to_upload:
            try:
                oss_path = f"{OSS_PROD_PREFIX}/{file}"
                meta = self.oss_bucket.get_object_meta(oss_path)
                print(f"  ✅ {file}: {meta.content_length} bytes, "
                      f"last_modified={meta.last_modified}")
            except Exception as e:
                print(f"  ❌ {file}: {e}")

    # ─── Step 2: ClickHouse ELT ───────────────────────

    def step_elt(self):
        """执行 ClickHouse ELT 流水线 (与 3_clickhouse_elt.py 逻辑一致)"""
        print("\n" + "=" * 60)
        print("🏗️ Step 2/3: 执行 ClickHouse ELT 流水线")
        print("=" * 60)

        price_url = f"{OSS_INTERNAL}/{OSS_PROD_PREFIX}/price.csv"
        prod_url = f"{OSS_INTERNAL}/{OSS_PROD_PREFIX}/product.csv"

        # ─── ODS 层 ───
        print("\n📥 ODS 层: 加载原始数据...")
        start = time.time()

        self.ch_client.command("DROP TABLE IF EXISTS ods_price")
        self.ch_client.command("""
            CREATE TABLE ods_price (
                date String, product_id String, price Float32, sales Int32
            ) ENGINE = MergeTree() ORDER BY (date, product_id)
        """)

        # 使用 S3 引擎直接从 OSS 加载 (无需本地下载)
        insert_sql = (
            f"INSERT INTO ods_price "
            f"SELECT * FROM s3('{price_url}', '{OSS_AK}', '{OSS_SK}', 'CSVWithNames')"
        )
        self.ch_client.command(insert_sql)

        ods_count = self.ch_client.query("SELECT count() FROM ods_price").first_row[0]
        elapsed = time.time() - start
        print(f"✅ ODS 层: {ods_count:,} 行 ({elapsed:.1f}s)")

        # ─── DWD 层 ───
        print("\n🧹 DWD 层: 数据清洗与维度关联...")
        start = time.time()

        self.ch_client.command("DROP TABLE IF EXISTS dwd_price_clean")
        self.ch_client.command(f"""
            CREATE TABLE dwd_price_clean
            ENGINE = MergeTree() ORDER BY (date, category_id) AS
            SELECT
                o.date AS date,
                o.product_id AS product_id,
                o.price AS price,
                o.sales AS sales,
                coalesce(p.category_id, 'UNKNOWN') AS category_id
            FROM ods_price o
            LEFT JOIN (
                SELECT product_id, category_id
                FROM s3('{prod_url}', '{OSS_AK}', '{OSS_SK}', 'CSVWithNames')
            ) p ON o.product_id = p.product_id
            WHERE o.price > 100 AND o.price < 12000 AND o.sales > 0
        """)

        dwd_count = self.ch_client.query("SELECT count() FROM dwd_price_clean").first_row[0]
        dirty_count = ods_count - dwd_count
        elapsed = time.time() - start
        print(f"✅ DWD 层: {dwd_count:,} 行 (过滤 {dirty_count:,} 条脏数据, {elapsed:.1f}s)")

        # ─── DWS 层 ───
        print("\n📊 DWS 层: 指标聚合...")
        start = time.time()

        self.ch_client.command("DROP TABLE IF EXISTS dws_price_index")
        self.ch_client.command("""
            CREATE TABLE dws_price_index
            ENGINE = SummingMergeTree() ORDER BY (date, category_id) AS
            SELECT
                date,
                category_id,
                sum(price * sales) / sum(sales) AS weighted_avg_price,
                sum(sales) AS total_sales
            FROM dwd_price_clean
            GROUP BY date, category_id
        """)

        dws_count = self.ch_client.query("SELECT count() FROM dws_price_index").first_row[0]
        elapsed = time.time() - start
        print(f"✅ DWS 层: {dws_count} 行聚合 ({elapsed:.1f}s)")

        # 记录
        self.report["steps"]["elt"] = {
            "ods_rows": ods_count,
            "dwd_rows": dwd_count,
            "dirty_filtered": dirty_count,
            "dws_rows": dws_count,
            "status": "success",
        }

    # ─── Step 3: 可视化 ────────────────────────────────

    def step_visualize(self):
        """生成 CPI 可视化图表 (与 4_visualize.py 逻辑一致)"""
        print("\n" + "=" * 60)
        print("📈 Step 3/3: 生成可视化图表")
        print("=" * 60)

        try:
            # 查询 DWS 数据
            df = self.ch_client.query_df(
                "SELECT date, category_id, weighted_avg_price "
                "FROM dws_price_index ORDER BY date"
            )
            df["date"] = pd.to_datetime(df["date"])

            # Pivot + 插值
            pivot_df = df.pivot(
                index="date", columns="category_id", values="weighted_avg_price"
            )

            # 确定日期范围
            if len(pivot_df) > 0:
                all_dates = pd.date_range(
                    start=pivot_df.index.min(), end=pivot_df.index.max()
                )
            else:
                all_dates = pd.date_range(start="2026-06-01", end="2026-06-30")

            pivot_df = pivot_df.reindex(all_dates).interpolate(method="linear")

            # CPI 指数化
            cpi_df = (pivot_df / pivot_df.iloc[0]) * 100

            # 绘图
            plt.rcParams["font.sans-serif"] = ["SimHei", "DejaVu Sans"]
            plt.rcParams["axes.unicode_minus"] = False
            plt.figure(figsize=(12, 6))

            cpi_df.plot(marker="o", linewidth=2, markersize=4, ax=plt.gca())

            plt.axhline(100, color="red", linestyle="--", alpha=0.5, label="基准线 (100)")
            plt.title("电商类目消费者价格指数 (CPI) 走势分析", fontsize=16)
            plt.xlabel("日期", fontsize=12)
            plt.ylabel("CPI 指数 (基期=100)", fontsize=12)
            plt.grid(True, linestyle="--", alpha=0.3)
            plt.legend()
            plt.tight_layout()

            output_file = "cpi_trend.png"
            plt.savefig(output_file, dpi=150)
            plt.close()

            file_size = os.path.getsize(output_file)
            print(f"✅ 可视化图表已生成: {output_file} ({file_size/1024:.1f} KB)")

            self.report["steps"]["visualize"] = {
                "output_file": output_file,
                "file_size_kb": round(file_size / 1024, 1),
                "date_range": f"{pivot_df.index.min().date()} ~ {pivot_df.index.max().date()}",
                "categories": list(cpi_df.columns),
                "status": "success",
            }

        except Exception as e:
            print(f"❌ 可视化生成失败: {e}")
            self.report["steps"]["visualize"] = {"status": "failed", "error": str(e)}

    # ─── 报告 ──────────────────────────────────────────

    def save_report(self):
        """保存部署报告"""
        with open("deployment_report.json", "w", encoding="utf-8") as f:
            json.dump(self.report, f, ensure_ascii=False, indent=2, default=str)

        print("\n" + "=" * 60)
        print("🎉 部署完成!")
        print("=" * 60)

        for step, result in self.report["steps"].items():
            if isinstance(result, dict):
                status = result.get("status", "?")
                icon = "✅" if status == "success" else "❌"
                print(f"  {icon} {step}: {status}")
            else:
                print(f"  📋 {step}: {result}")

        print(f"\n📄 部署报告: deployment_report.json")


def main():
    parser = argparse.ArgumentParser(description="电商数据管道部署工具")
    parser.add_argument(
        "--step",
        choices=["upload", "elt", "visualize", "all"],
        default="all",
        help="要执行的部署步骤",
    )
    args = parser.parse_args()

    deployer = Deployer()
    deployer.connect()

    if args.step in ("upload", "all"):
        deployer.step_upload()

    if args.step in ("elt", "all"):
        deployer.step_elt()

    if args.step in ("visualize", "all"):
        deployer.step_visualize()

    deployer.save_report()


if __name__ == "__main__":
    main()
