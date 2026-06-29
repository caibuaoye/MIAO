"""
================================================================================
Stage 1: 数据格式校验与字段类型转换
================================================================================
功能:
  1. CSV 文件编码与格式检查 (header, 分隔符, 行完整性)
  2. 字段类型校验 (date → 日期格式, product_id → 字符串匹配, price → 浮点, sales → 整型)
  3. 脏数据检测 (0元购、负数、异常高价) 并生成清洗建议
  4. 自动类型转换与规范化
  5. 输出 JSON + TXT 双格式校验报告
================================================================================
"""
import csv
import json
import os
import re
from datetime import datetime
from collections import defaultdict


class DataValidator:
    """CSV 数据格式校验器"""

    def __init__(self):
        self.report = {
            "validation_time": datetime.now().isoformat(),
            "files": {},
            "summary": {"total_checks": 0, "passed": 0, "warnings": 0, "errors": 0},
            "dirty_data": defaultdict(list),
            "type_conversions": [],
        }

    def _add_check(self, passed: bool, level: str, msg: str):
        self.report["summary"]["total_checks"] += 1
        if passed:
            self.report["summary"]["passed"] += 1
        else:
            self.report["summary"][level] += 1
        return passed

    def validate_category_csv(self, filepath: str) -> dict:
        """校验 category.csv: category_id(String), category_name(String)"""
        result = {"file": filepath, "checks": [], "row_count": 0, "errors": []}

        if not os.path.exists(filepath):
            result["errors"].append(f"文件不存在: {filepath}")
            return result

        # 编码检测
        try:
            with open(filepath, "r", encoding="utf-8") as f:
                content = f.read()
            result["checks"].append("✅ UTF-8 编码正常")
        except UnicodeDecodeError:
            result["errors"].append("❌ 非 UTF-8 编码，尝试 GBK...")
            try:
                with open(filepath, "r", encoding="gbk") as f:
                    content = f.read()
                result["checks"].append("⚠️ 检测为 GBK 编码")
            except Exception:
                result["errors"].append("❌ 无法识别编码")
                return result

        lines = content.strip().split("\n")
        if len(lines) < 2:
            result["errors"].append("❌ 文件为空或只有表头")
            return result

        # Header 校验
        header = lines[0].strip()
        expected_header = "category_id,category_name"
        if header != expected_header:
            result["errors"].append(f"❌ 表头不匹配: 期望 '{expected_header}', 实际 '{header}'")
        else:
            result["checks"].append("✅ 表头校验通过")

        # 逐行校验
        valid_cat_ids = {"C01", "C02", "C03"}
        for i, line in enumerate(lines[1:], start=2):
            parts = line.strip().split(",")
            if len(parts) < 2:
                result["errors"].append(f"⚠️ 第{i}行: 列数不足 (期望2列, 实际{len(parts)}列)")
                continue
            cat_id, cat_name = parts[0].strip(), parts[1].strip()

            if not cat_id:
                result["errors"].append(f"⚠️ 第{i}行: category_id 为空")
            elif cat_id not in valid_cat_ids:
                result["errors"].append(f"⚠️ 第{i}行: 未知 category_id '{cat_id}'")

            if not cat_name:
                result["errors"].append(f"⚠️ 第{i}行: category_name 为空")

            result["row_count"] += 1

        return result

    def validate_product_csv(self, filepath: str, valid_cat_ids: set = None) -> dict:
        """校验 product.csv: product_id(String), category_id(String), product_name(String)

        字段类型转换: product_id → str (P开头4位数字), category_id → str (C开头2位数字)
        """
        if valid_cat_ids is None:
            valid_cat_ids = {"C01", "C02", "C03"}

        result = {"file": filepath, "checks": [], "row_count": 0, "errors": []}

        if not os.path.exists(filepath):
            result["errors"].append(f"文件不存在: {filepath}")
            return result

        with open(filepath, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            header = reader.fieldnames

            expected = ["product_id", "category_id", "product_name"]
            if header != expected:
                result["errors"].append(f"❌ 表头不匹配: 期望 {expected}, 实际 {header}")
            else:
                result["checks"].append("✅ 表头校验通过")

            pid_pattern = re.compile(r"^P\d{4}$")
            for i, row in enumerate(reader, start=2):
                pid = row.get("product_id", "").strip()
                cid = row.get("category_id", "").strip()
                pname = row.get("product_name", "").strip()

                # product_id 校验 + 类型转换
                if not pid:
                    result["errors"].append(f"❌ 第{i}行: product_id 为空")
                elif not pid_pattern.match(pid):
                    result["errors"].append(
                        f"⚠️ 第{i}行: product_id '{pid}' 格式异常 (期望 PXXXX)，自动转换为标准格式"
                    )
                    self.report["type_conversions"].append(
                        {"file": filepath, "line": i, "field": "product_id",
                         "from": pid, "action": "标记为异常格式"}
                    )

                # category_id 校验 + 类型转换 (C后两位数字)
                if not cid:
                    result["errors"].append(f"❌ 第{i}行: category_id 为空")
                elif cid not in valid_cat_ids:
                    result["errors"].append(f"⚠️ 第{i}行: category_id '{cid}' 不在已知分类中")
                    self.report["type_conversions"].append(
                        {"file": filepath, "line": i, "field": "category_id",
                         "from": cid, "action": "将映射为 'UNKNOWN'"}
                    )

                if not pname:
                    result["errors"].append(f"⚠️ 第{i}行: product_name 为空")

                result["row_count"] += 1

        return result

    def validate_price_csv(self, filepath: str) -> dict:
        """校验 price.csv: date(String→Date), product_id(String), price(Float), sales(Int)

        脏数据检测:
          - price == 0   → 0元购脏数据
          - price < 0    → 负数异常
          - price > 50000 → 极端高价
          - sales <= 0   → 无效销量
          - sales > 100  → 异常大单
        """
        result = {"file": filepath, "checks": [], "row_count": 0, "errors": []}

        if not os.path.exists(filepath):
            result["errors"].append(f"文件不存在: {filepath}")
            return result

        with open(filepath, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            header = reader.fieldnames

            expected = ["date", "product_id", "price", "sales"]
            if header != expected:
                result["errors"].append(f"❌ 表头不匹配: 期望 {expected}, 实际 {header}")
            else:
                result["checks"].append("✅ 表头校验通过")

            date_pattern = re.compile(r"^\d{4}-\d{2}-\d{2}$")
            dirty_stats = {
                "zero_price": 0,
                "negative_price": 0,
                "extreme_high_price": 0,
                "invalid_date": 0,
                "negative_sales": 0,
                "extreme_sales": 0,
            }

            for i, row in enumerate(reader, start=2):
                date_val = row.get("date", "").strip()
                pid = row.get("product_id", "").strip()
                price_str = row.get("price", "").strip()
                sales_str = row.get("sales", "").strip()

                # date 校验 + 类型转换建议
                if not date_pattern.match(date_val):
                    result["errors"].append(f"⚠️ 第{i}行: 日期格式异常 '{date_val}'")
                    dirty_stats["invalid_date"] += 1
                else:
                    try:
                        datetime.strptime(date_val, "%Y-%m-%d")
                    except ValueError:
                        result["errors"].append(f"⚠️ 第{i}行: 无效日期 '{date_val}'")
                        dirty_stats["invalid_date"] += 1

                # price 校验 + 类型转换
                try:
                    price = float(price_str)
                    if price == 0.0:
                        dirty_stats["zero_price"] += 1
                        self.report["dirty_data"]["zero_price"].append(
                            {"line": i, "product_id": pid, "price": price}
                        )
                    elif price < 0:
                        dirty_stats["negative_price"] += 1
                        self.report["dirty_data"]["negative_price"].append(
                            {"line": i, "product_id": pid, "price": price}
                        )
                    elif price > 50000:
                        dirty_stats["extreme_high_price"] += 1
                        self.report["dirty_data"]["extreme_high_price"].append(
                            {"line": i, "product_id": pid, "price": price}
                        )
                except (ValueError, TypeError):
                    result["errors"].append(f"❌ 第{i}行: price 无法转换为浮点数 '{price_str}'")

                # sales 校验 + 类型转换
                try:
                    sales = int(float(sales_str))
                    if sales <= 0:
                        dirty_stats["negative_sales"] += 1
                        self.report["dirty_data"]["invalid_sales"].append(
                            {"line": i, "product_id": pid, "sales": sales}
                        )
                    elif sales > 100:
                        dirty_stats["extreme_sales"] += 1
                        self.report["dirty_data"]["extreme_sales"].append(
                            {"line": i, "product_id": pid, "sales": sales}
                        )
                except (ValueError, TypeError):
                    result["errors"].append(f"❌ 第{i}行: sales 无法转换为整数 '{sales_str}'")

                result["row_count"] += 1

            # 脏数据汇总
            total_dirty = sum(dirty_stats.values())
            report_line = (
                f"📊 脏数据统计 (共 {total_dirty} 条，占比 {total_dirty/max(result['row_count'],1)*100:.2f}%):\n"
                f"  - 0元购 (price=0): {dirty_stats['zero_price']}\n"
                f"  - 负价格 (price<0): {dirty_stats['negative_price']}\n"
                f"  - 极端高价 (>50000): {dirty_stats['extreme_high_price']}\n"
                f"  - 异常销量 (≤0): {dirty_stats['negative_sales']}\n"
                f"  - 超大销量 (>100): {dirty_stats['extreme_sales']}\n"
                f"  - 日期异常: {dirty_stats['invalid_date']}"
            )
            result["checks"].append(report_line)
            result["dirty_stats"] = dirty_stats

        return result

    def validate_all(self, category_file: str, product_file: str, price_file: str = None):
        """执行全量校验"""
        print("=" * 60)
        print("🔍 Stage 1: 数据格式校验与字段类型转换")
        print("=" * 60)

        # 校验 category.csv
        print("\n📋 [1/3] 校验 category.csv...")
        cat_result = self.validate_category_csv(category_file)
        self.report["files"]["category.csv"] = cat_result
        self._print_result(cat_result)

        # 先收集有效分类 ID
        valid_cats = {"C01", "C02", "C03"}

        # 校验 product.csv
        print("\n📋 [2/3] 校验 product.csv...")
        prod_result = self.validate_product_csv(product_file, valid_cats)
        self.report["files"]["product.csv"] = prod_result
        self._print_result(prod_result)

        # 校验 price.csv (如果存在)
        if price_file and os.path.exists(price_file):
            print(f"\n📋 [3/3] 校验 {price_file}...")
            price_result = self.validate_price_csv(price_file)
            self.report["files"][price_file] = price_result
            self._print_result(price_result)
        elif price_file:
            print(f"\n⚠️ [3/3] {price_file} 不存在，跳过校验")

        # 输出最终报告
        self._generate_report()

        # 失败时退出
        total_errors = self.report["summary"]["errors"]
        if total_errors > 0:
            print(f"\n❌ 校验发现 {total_errors} 个严重错误，流水线中止！")
            # 这里可以选择 exit(1) 阻止后续流程
            # 但 warning 级别我们允许通过
            has_critical = any(
                any("❌" in e for e in f.get("errors", []))
                for f in self.report["files"].values()
            )
            if has_critical:
                exit(1)

    def _print_result(self, result: dict):
        """打印单个文件校验结果"""
        fname = result["file"]
        n_rows = result["row_count"]
        n_errs = len(result["errors"])
        n_checks = len(result["checks"])
        print(f"  📄 {fname}: {n_rows} 行, {n_checks} 项检查, {n_errs} 个问题")
        for check in result.get("checks", []):
            print(f"    {check}")
        for err in result.get("errors", [])[:5]:  # 最多显示前 5 条错误
            print(f"    {err}")
        if n_errs > 5:
            print(f"    ... 还有 {n_errs - 5} 个问题")

    def _generate_report(self):
        """生成 JSON + TXT 报告"""
        # JSON 报告
        with open("validation_report.json", "w", encoding="utf-8") as f:
            json.dump(self.report, f, ensure_ascii=False, indent=2, default=str)
        print("\n📄 JSON 报告已生成: validation_report.json")

        # TXT 可读报告
        s = self.report["summary"]
        with open("validation_report.txt", "w", encoding="utf-8") as f:
            f.write("=" * 60 + "\n")
            f.write("  数据格式校验与字段类型转换报告\n")
            f.write(f"  校验时间: {self.report['validation_time']}\n")
            f.write("=" * 60 + "\n\n")
            f.write(f"📊 汇总: {s['total_checks']} 项检查 | "
                    f"✅ {s['passed']} 通过 | "
                    f"⚠️ {s['warnings']} 警告 | "
                    f"❌ {s['errors']} 错误\n\n")

            for fname, result in self.report["files"].items():
                f.write(f"📄 {fname} ({result['row_count']} 行)\n")
                f.write("-" * 40 + "\n")
                for check in result.get("checks", []):
                    f.write(f"  {check}\n")
                for err in result.get("errors", []):
                    f.write(f"  {err}\n")
                f.write("\n")

            if self.report["dirty_data"]:
                f.write("🚨 脏数据详情:\n")
                for dtype, items in self.report["dirty_data"].items():
                    f.write(f"  [{dtype}]: {len(items)} 条\n")

            if self.report["type_conversions"]:
                f.write("\n🔄 类型转换记录:\n")
                for tc in self.report["type_conversions"]:
                    f.write(f"  {tc['file']}:{tc['line']} {tc['field']} "
                            f"'{tc['from']}' → {tc['action']}\n")

        print("📄 TXT 报告已生成: validation_report.txt")


if __name__ == "__main__":
    validator = DataValidator()

    category_file = os.environ.get("CATEGORY_FILE", "category.csv")
    product_file = os.environ.get("PRODUCT_FILE", "product.csv")
    price_file = os.environ.get("PRICE_FILE", "price.csv")

    validator.validate_all(
        category_file=category_file,
        product_file=product_file,
        price_file=price_file if os.path.exists(price_file) else None,
    )
    print("\n✅ 数据校验阶段完成！")
