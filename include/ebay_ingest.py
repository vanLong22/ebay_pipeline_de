import os
import json
import time
from datetime import datetime
import base64
import requests
import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import io
import logging
from dotenv import load_dotenv

# Load biến môi trường từ file .env ở thư mục gốc
load_dotenv()

# --- CẤU HÌNH HỆ THỐNG LOGGING ---
LOG_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), '../logs'))
os.makedirs(LOG_DIR, exist_ok=True)
log_file_path = os.path.join(LOG_DIR, 'ebay_ingest_execution.log')

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s',
    handlers=[
        logging.FileHandler(log_file_path, encoding='utf-8'),
        logging.StreamHandler() # Vẫn hiển thị log ra terminal/airflow UI
    ]
)
logger = logging.getLogger("eBayIngestPipeline")

CLIENT_ID = os.getenv("EBAY_CLIENT_ID")
CLIENT_SECRET = os.getenv("EBAY_CLIENT_SECRET")
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
AWS_REGION = os.getenv("AWS_REGION", "ap-southeast-2")
BUCKET_NAME = os.getenv("S3_BUCKET_NAME")
BASE_PREFIX = os.getenv("BUCKET_BASE_PREFIX", "bronze/ebay_api")
MAX_API_RETRIES = 3

TOKEN_URL = "https://api.ebay.com/identity/v1/oauth2/token"
SEARCH_URL = "https://api.ebay.com/buy/browse/v1/item_summary/search"
TAXONOMY_URL = "https://api.ebay.com/commerce/taxonomy/v1/category_tree/0"

def get_access_token():
    """Lấy OAuth Token từ eBay API kèm ghi log chi tiết lỗi"""
    credentials = f"{CLIENT_ID}:{CLIENT_SECRET}"
    encoded_credentials = base64.b64encode(credentials.encode()).decode()
    headers = {
        "Content-Type": "application/x-www-form-urlencoded",
        "Authorization": f"Basic {encoded_credentials}",
    }
    data = {
        "grant_type": "client_credentials",
        "scope": "https://api.ebay.com/oauth/api_scope",
    }
    try:
        res = requests.post(TOKEN_URL, headers=headers, data=data, timeout=10)
        if res.status_code == 200:
            logger.info("Lấy OAuth Token thành công.")
            return res.json().get("access_token")
        logger.error(f"Lỗi lấy Token từ eBay API - Status: {res.status_code}, Response: {res.text}")
    except Exception as e:
        logger.critical(f"Ngoại lệ khi kết nối đến eBay Token API: {e}")
    return None


def get_all_top_categories(token):
    """Lấy danh sách tất cả các danh mục chính từ eBay Taxonomy API"""
    headers = {"Authorization": f"Bearer {token}"}
    try:
        res = requests.get(TAXONOMY_URL, headers=headers, timeout=10)
        if res.status_code == 200:
            nodes = (
                res.json()
                .get("rootCategoryNode", {})
                .get("childCategoryTreeNodes", [])
            )
            categories = [
                {
                    "id": node["category"]["categoryId"],
                    "name": node["category"]["categoryName"],
                }
                for node in nodes
            ]
            logger.info(f"Đã lấy thành công {len(categories)} danh mục gốc từ Taxonomy API.")
            return categories
        logger.error(f"Lỗi lấy cây danh mục - Status: {res.status_code}, Response: {res.text}")
    except Exception as e:
        logger.critical(f"Ngoại lệ khi gọi Taxonomy API: {e}")
    return []


def scrape_all_ebay_categories(
    *,
    item_start_date_range=None,
    category_refresh_days=None,
    category_refresh_slot=None,
    allow_empty=False,
    fail_on_incomplete=False,
):
    """
    Duyệt qua các danh mục chính, cào dữ liệu sản phẩm từ eBay Browse API
    kết hợp ghi log toàn bộ tiến trình và cơ chế xử lý lỗi ngoại lệ.
    """
    token = get_access_token()
    if not token:
        logger.error("Không thể khởi tạo token, hủy tiến trình cào dữ liệu.")
        return []

    categories = get_all_top_categories(token)
    if not categories:
        raise ValueError("eBay Taxonomy API returned no categories.")

    if item_start_date_range is not None:
        if len(item_start_date_range) != 2:
            raise ValueError("item_start_date_range must contain start and end timestamps.")
        start_timestamp, end_timestamp = item_start_date_range
        if start_timestamp > end_timestamp:
            raise ValueError("item_start_date_range start must precede its end.")

    if category_refresh_days is not None:
        if category_refresh_days < 1:
            raise ValueError("category_refresh_days must be at least 1.")
        if category_refresh_slot is None or not 0 <= category_refresh_slot < category_refresh_days:
            raise ValueError("category_refresh_slot must be within the refresh cycle.")
        categories = sorted(categories, key=lambda category: int(category["id"]))
        categories = [
            category
            for index, category in enumerate(categories)
            if index % category_refresh_days == category_refresh_slot
        ]

    logger.info(f"=== BẮT ĐẦU CÀO DỮ LIỆU CHO {len(categories)} DANH MỤC ===")

    all_raw_items = []
    seen_item_keys = set()
    incomplete_categories = []

    for cat in categories:
        cat_id = cat["id"]
        cat_name = cat["name"]
        logger.info(f"Đang quét danh mục: {cat_name} (ID: {cat_id})")

        offset = 0
        limit = 100
        max_safe_offset = 10000
        reported_total = None

        while offset < max_safe_offset:
            headers = {"Authorization": f"Bearer {token}"}
            params = {
                "category_ids": cat_id,
                "limit": limit,
                "offset": offset,
            }
            if item_start_date_range is not None:
                start_timestamp, end_timestamp = item_start_date_range
                params["filter"] = (
                    "itemStartDate:[{}..{}]".format(
                        start_timestamp,
                        end_timestamp,
                    )
                )
            retry_count = 0

            while True:
                try:
                    res = requests.get(
                        SEARCH_URL,
                        headers=headers,
                        params=params,
                        timeout=15,
                    )
                except requests.RequestException as exc:
                    retry_count += 1
                    if retry_count > MAX_API_RETRIES:
                        raise RuntimeError(
                            f"Request retries exhausted for category {cat_id} "
                            f"at offset {offset}."
                        ) from exc
                    logger.warning(
                        "Network error for category %s at offset %s; retry %s/%s.",
                        cat_id,
                        offset,
                        retry_count,
                        MAX_API_RETRIES,
                    )
                    time.sleep(2)
                    continue

                if res.status_code == 401:
                    retry_count += 1
                    if retry_count > MAX_API_RETRIES:
                        raise RuntimeError(
                            f"Authentication retries exhausted for category "
                            f"{cat_id} at offset {offset}."
                        )
                    logger.warning(
                        "Refreshing expired eBay token (retry %s/%s).",
                        retry_count,
                        MAX_API_RETRIES,
                    )
                    token = get_access_token()
                    if not token:
                        raise RuntimeError("Unable to refresh the eBay access token.")
                    headers["Authorization"] = f"Bearer {token}"
                    continue

                if res.status_code == 429 or 500 <= res.status_code < 600:
                    retry_count += 1
                    if retry_count > MAX_API_RETRIES:
                        raise RuntimeError(
                            f"HTTP {res.status_code} retries exhausted for "
                            f"category {cat_id} at offset {offset}."
                        )
                    delay = 60 if res.status_code == 429 else 2
                    logger.warning(
                        "Retryable HTTP %s for category %s at offset %s "
                        "(retry %s/%s).",
                        res.status_code,
                        cat_id,
                        offset,
                        retry_count,
                        MAX_API_RETRIES,
                    )
                    time.sleep(delay)
                    continue

                if res.status_code != 200:
                    raise RuntimeError(
                        f"eBay API returned HTTP {res.status_code} for "
                        f"category {cat_id} at offset {offset}."
                    )
                break

            data = res.json()
            if not isinstance(data, dict) or "itemSummaries" not in data:
                response_keys = sorted(data) if isinstance(data, dict) else []
                logger.warning(
                    "Incomplete eBay pagination for category %s at offset %s: "
                    "response has no itemSummaries (keys=%s). Stopping this category.",
                    cat_id,
                    offset,
                    response_keys,
                )
                incomplete_categories.append(
                    (cat_id, offset, "missing_item_summaries")
                )
                break

            raw_total = data.get("total")
            try:
                reported_total = int(raw_total) if raw_total is not None else None
            except (TypeError, ValueError):
                reported_total = None
                logger.warning(
                    "Invalid eBay total value for category %s at offset %s: %r",
                    cat_id,
                    offset,
                    raw_total,
                )
            items = data["itemSummaries"]
            if not isinstance(items, list):
                raise ValueError(
                    f"itemSummaries must be a list for category {cat_id} "
                    f"at offset {offset}."
                )

            if not items:
                logger.info(f"Đã duyệt hết sản phẩm hoặc không còn dữ liệu trong danh mục: {cat_name}")
                break

            for item in items:
                if not isinstance(item, dict):
                    raise ValueError("Each itemSummary must be an object.")
                item_id = item.get("itemId")
                if not isinstance(item_id, str) or not item_id.strip():
                    raise ValueError("Each itemSummary must have a non-empty string itemId.")
                item_key = (item_id, cat_id)
                if item_key in seen_item_keys:
                    logger.warning(
                        "Skipping duplicate item in category %s at offset %s: itemId=%s",
                        cat_id,
                        offset,
                        item_id,
                    )
                    continue
                seen_item_keys.add(item_key)
                item["scraped_category_id"] = cat_id
                item["scraped_category_name"] = cat_name
                item["scraped_at"] = datetime.now().isoformat()
                all_raw_items.append(item)

            next_offset = offset + len(items)
            if reported_total is not None and next_offset >= reported_total:
                break
            offset += limit
            time.sleep(0.3)

        if offset >= max_safe_offset and (
            reported_total is None or reported_total > max_safe_offset
        ):
            logger.warning(
                "Pagination safety limit reached for category %s at offset %s; "
                "the category may be incomplete (reported_total=%s).",
                cat_id,
                offset,
                reported_total,
            )
            incomplete_categories.append((cat_id, offset, "offset_limit"))

    logger.info(f"Hoàn tất quá trình cào. Tổng số lượng bản ghi thu về: {len(all_raw_items)}")
    if incomplete_categories:
        logger.warning(
            "eBay extraction completed with incomplete categories: %s",
            incomplete_categories,
        )
        if fail_on_incomplete:
            raise RuntimeError(
                "eBay full reconciliation was incomplete: {}".format(
                    incomplete_categories
                )
            )
    if not all_raw_items:
        if allow_empty:
            return []
        raise ValueError("eBay extraction returned no listing records.")
    return all_raw_items


def ensure_s3_bucket_exists(s3_client, bucket_name, region):
    """Kiểm tra S3 Bucket và ghi log trạng thái."""
    try:
        s3_client.head_bucket(Bucket=bucket_name)
        logger.info(f"S3 Bucket '{bucket_name}' đã tồn tại và sẵn sàng.")
    except Exception:
        logger.warning(f"S3 Bucket '{bucket_name}' chưa tồn tại. Đang tiến hành tạo mới...")
        try:
            if region == "us-east-1":
                s3_client.create_bucket(Bucket=bucket_name)
            else:
                s3_client.create_bucket(
                    Bucket=bucket_name,
                    CreateBucketConfiguration={'LocationConstraint': region}
                )
            logger.info(f"Đã tạo thành công S3 Bucket: '{bucket_name}'")
        except Exception as e:
            logger.critical(f"❌ Lỗi nghiêm trọng khi tạo S3 Bucket: {e}")
            raise e


def upload_parquet_partitioned_to_s3(data_list, target_date=None):
    """Chuyển đổi DataFrame sang Parquet, phân chia thư mục theo partition ngày và ghi log chi tiết."""
    if not data_list:
        logger.warning("Danh sách dữ liệu trống, không có dữ liệu để đẩy lên S3.")
        return

    try:
        s3_client = boto3.client(
            's3',
            aws_access_key_id=AWS_ACCESS_KEY_ID,
            aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
            region_name=AWS_REGION
        )

        ensure_s3_bucket_exists(s3_client, BUCKET_NAME, AWS_REGION)

        df = pd.DataFrame(data_list)

        if target_date is None:
            target_date = datetime.now()
            
        year = target_date.strftime("%Y")
        month = target_date.strftime("%m")
        day = target_date.strftime("%d")

        s3_prefix = f"{BASE_PREFIX}/year={year}/month={month}/day={day}"
        file_name = "ebay_raw_data.parquet"
        s3_object_key = f"{s3_prefix}/{file_name}"
        source_file = f"year={year}/month={month}/day={day}/{file_name}"

        parquet_buffer = io.BytesIO()
        df.to_parquet(parquet_buffer, engine='pyarrow', compression='snappy', index=False)
        parquet_buffer.seek(0)

        logger.info(f"Đang tải file Parquet lên S3 tại s3://{BUCKET_NAME}/{s3_object_key}...")
        s3_client.put_object(
            Bucket=BUCKET_NAME,
            Key=s3_object_key,
            Body=parquet_buffer.getvalue(),
            ContentType='application/octet-stream'
        )
        logger.info(f"✅ Đã đẩy thành công {len(data_list)} bản ghi lên S3 (Partition: year={year}/month={month}/day={day})!")
        return source_file
    except Exception as e:
        logger.error(f"❌ Lỗi ngoại lệ khi đẩy file Parquet lên S3: {e}")
        raise e


if __name__ == "__main__":
    raw_data = scrape_all_ebay_categories()
    upload_parquet_partitioned_to_s3(raw_data)
