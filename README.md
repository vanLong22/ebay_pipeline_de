# eBay E-Commerce Intelligence & Data Pipeline

> Pipeline Data Engineering thu thập dữ liệu listing từ **eBay US API**, điều phối bằng **Airflow**, lưu trữ và biến đổi trên **Snowflake + dbt** theo **Medallion Architecture (Bronze → Silver → Gold)**, phục vụ dashboard **Power BI**.

---

## Mục lục

1. [Bài toán kinh doanh](#1-bài-toán-kinh-doanh)
2. [Kiến trúc tổng quan](#2-kiến-trúc-tổng-quan)
3. [Luồng xử lý trong DAG](#3-luồng-xử-lý-trong-dag)
4. [Mô hình dữ liệu (Gold)](#4-mô-hình-dữ-liệu-gold)
5. [Kiểm tra chất lượng dữ liệu](#5-kiểm-tra-chất-lượng-dữ-liệu)
6. [Công nghệ sử dụng](#6-công-nghệ-sử-dụng)
7. [Cấu trúc repository](#7-cấu-trúc-repository)
8. [Cài đặt và chạy](#8-cài-đặt-và-chạy)
9. [Data Catalog](./docs/DATA_CATALOG.md)


---

## 1. Bài toán kinh doanh

**Bối cảnh:** Doanh nghiệp muốn mở rộng bán hàng trên **eBay US** và cần chọn nên tập trung vào danh mục nào, định giá ra sao.

**Câu hỏi chính:**

> *"Trên eBay US, danh mục nào có mức cạnh tranh vừa phải và mặt bằng giá hấp dẫn, và nên định giá, giảm giá ở mức nào để cạnh tranh được?"*

**Hướng phân tích** (dữ liệu listing từ API):

| Nhóm | Câu hỏi | Góc nhìn |
|---|---|---|
| Giá & khuyến mãi | Mặt bằng giá mỗi danh mục? Bao nhiêu listing có giảm giá? | Median, P25, P75; tỷ lệ listing có discount |
| Vận chuyển | Free shipping có làm giá niêm yết cao hơn không? | Giá, phí ship, giá + phí ship |
| Tình trạng | New / Used / Refurbished khác nhau thế nào về giá? | Giá theo condition và category |
| Người bán | Danh mục nào có nhiều seller uy tín, mức tập trung ra sao? | Feedback score, feedback %, số listing/seller |

---

## 2. Kiến trúc tổng quan

Dự án kết hợp **Medallion Architecture** với quy trình **ELT** (Extract → Load → Transform): dữ liệu thô được nạp vào warehouse trước, sau đó mới biến đổi bằng SQL/dbt.

```mermaid
flowchart LR
    subgraph S1["① Phát triển & triển khai"]
        direction TB
        DEV["Developer"] --> GH["GitHub"]
        GH --> CI["CI/CD<br/>Kiểm tra lỗi và deploy code"]
    end

    subgraph S2["② Hạ tầng chạy 24/7 · AWS EC2"]
        direction TB
        DK["Docker containers<br/>Python · Airflow · dbt"] --> AF["Apache Airflow<br/>Lên lịch · chạy DAG · retry"]
    end

    subgraph S3["③ Data pipeline · Medallion"]
        direction LR
        API["eBay API"] --> S3B[("Amazon S3<br/>Landing zone<br/>File thô")]
        S3B -- "COPY INTO" --> BR[("Snowflake<br/>BRONZE<br/>Dữ liệu thô")]
        BR --> SV[("Snowflake<br/>SILVER<br/>Làm sạch · Kiểm tra chất lượng<br/>Tách JSON")]
        SV --> GD[("Snowflake<br/>GOLD<br/>fact + dimensions")]
    end

    PBI["④ Power BI<br/>Dashboard"]

    CI -- "Deploy code" --> DK
    AF -. "Điều phối các task" .-> S3
    GD --> PBI

    classDef bronze fill:#f4e1c6,stroke:#b8742a,color:#000
    classDef silver fill:#e3e6ea,stroke:#6b7480,color:#000
    classDef gold fill:#fbefb5,stroke:#c9a400,color:#000
    class BR bronze
    class SV silver
    class GD gold
```

**Cách đọc sơ đồ:**

| Khối | Vai trò |
|---|---|
| ① Phát triển & triển khai | Dev đẩy code lên GitHub; CI/CD kiểm tra và đưa code mới lên máy chủ EC2. |
| ② Hạ tầng 24/7 | EC2 luôn chạy; Docker đóng gói môi trường; Airflow bên trong Docker là "nhạc trưởng" kích hoạt pipeline theo lịch. |
| ③ Data pipeline | Dữ liệu đi một chiều: API → S3 → Bronze → Silver → Gold. |
| ④ Power BI | Kết nối tầng Gold để dựng dashboard. |

**Vai trò từng tầng Medallion:**

| Tầng | Nội dung | Thành phần |
|---|---|---|
| **Bronze** | Dữ liệu thô nạp từ S3 bằng `COPY INTO`, chưa chỉnh sửa, dùng để truy vết và xử lý lại | Schema Bronze trên Snowflake |
| **Silver** | Chuẩn hóa kiểu dữ liệu, làm sạch, kiểm tra chất lượng, tách JSON lồng nhau | Schema `SILVER` (dbt: staging, data_quality, intermediate) |
| **Gold** | Mô hình hình sao (Star Schema): 1 bảng fact + các bảng dimension | Schema `GOLD` (dbt: marts) |

---

## 3. Luồng xử lý trong DAG

1. Lấy dữ liệu từ eBay: gọi API và Taxonomy API (xác thực OAuth), ghi kết quả thành file Parquet và tải lên Amazon S3 và phân vùng vào thư mục của ngày chạy (năm, tháng, ngày).
2. Nạp vào Bronze: Snowflake đọc file của ngày chạy từ S3 và ghi vào bảng thô ở tầng Bronze, kèm tên file nguồn và thời điểm nạp. Bản ghi lỗi bị bỏ qua, phần còn lại vẫn được nạp.
3. Chuẩn hóa dữ liệu thô (Silver): lấy các trường từ JSON, ép kiểu dữ liệu và loại trùng; loại bản ghi trùng trong cùng ngày quan sát bằng cách giữ bản ghi mới nhất cho mỗi mã listing. Các quan sát ở những ngày khác nhau được giữ lại để snapshot SCD2 theo dõi lịch sử thay đổi.
4. Làm sạch (Silver): loại dòng không hợp lệ (thiếu mã, giá bằng 0, âm hoặc thiếu, ngày tạo muộn hơn ngày kết thúc), chuẩn hóa điểm uy tín người bán, phần trăm giảm giá và các cờ đúng/sai. 
6. Tách JSON lồng nhau (Silver): parse bốn trường về mã danh mục leaf, cây danh mục, hình thức mua và tùy chọn vận chuyển; đưa các giá trị được chọn thành các cột riêng.
7. Tạo mô hình hình sao (Gold): tạo bảng fact và 4 bảng dim (danh mục, tình trạng, người bán, ngày), kèm test khóa chính và khóa ngoại.
8. Làm mới dashboard Power BI: dashboard đọc dữ liệu từ tầng Gold và tạo các dashboard.

### 3.1. Data lineage của dbt

```mermaid
flowchart LR
    S3["S3 Parquet theo ngày"] --> BRONZE["EBAY_DB.BRONZE.RAW_EBAY_LISTINGS"]
    BRONZE --> SRC["dbt source: raw_ebay_bronze.raw_ebay_listings"]
    SRC --> STG["stg_ebay_raw"]
    STG --> CLEAN["ebay_data_cleaned"]
    STG --> DQ["dq_check"]
    CLEAN --> EXPANDED["ebay_data_json_expanded"]
    CLEAN --> SNAP["ebay_listing_snapshot"]
    EXPANDED --> SELLER["dim_seller"]
    EXPANDED --> CATEGORY["dim_category"]
    EXPANDED --> CONDITION["dim_condition"]
    SNAP --> FACT["fact_listing"]
    DATE["dim_date (date spine)"] -. "khóa ngày được tạo trong fact" .-> FACT
    SELLER -. "seller_key" .-> FACT
    CATEGORY -. "category_key" .-> FACT
    CONDITION -. "condition_key" .-> FACT
```

`dim_date` và các dimension không phải dependency build trực tiếp của `fact_listing`; các đường nét đứt biểu diễn quan hệ khóa trong mô hình Gold. `fact_listing` lấy lịch sử phiên bản từ snapshot; các dimension seller/category/condition lấy thuộc tính từ `ebay_data_json_expanded`.

---

## 4. Mô hình dữ liệu (Gold)

Mô hình hình sao gồm 1 bảng fact và 4 bảng dimension:

```mermaid
erDiagram
    DIM_CATEGORY  ||--o{ FACT : "category_key"
    DIM_CONDITION ||--o{ FACT : "condition_key"
    DIM_SELLER    ||--o{ FACT : "seller_key"
    DIM_DATE      ||--o{ FACT : "snapshot_date_key"
```

| Model | Khóa đã được kiểm tra | Vai trò |
|---|---|---|
| `fact` | `listing_key` (not_null, unique); `category_key`, `seller_key`, `condition_key` (relationships tới dimension) | Bảng dữ kiện, mỗi dòng là một listing theo grain định nghĩa trong SQL |
| `dim_category` | `category_key` (not_null, unique) | So sánh giá và listing theo danh mục |
| `dim_condition` | `condition_key` (not_null, unique) | So sánh theo tình trạng sản phẩm |
| `dim_seller` | `seller_key` (not_null, unique) | Phân tích theo người bán |
| `dim_date` | `date_key` (not_null, unique); `fact_listing.snapshot_date_key` relationship tới `date_key` | Phân tích theo thời gian |

---

## 5. Kiểm tra chất lượng dữ liệu

Kết quả chạy trên target `dev` (log `dbt build` của dự án).

### 5.1. Tầng Silver: `dbt build --select +dq_check`

| Kết quả | Test | Ý nghĩa |
|---|---|---|
| ✅ Passed | `not_null` · `item_id` | Mọi listing đều có ID |
| ✅ Passed | `not_null` · `legacy_item_id` | Có legacy ID |
| ✅ Passed | `not_null` · `price_value` | Giá không bị thiếu |
| ✅ Passed | `expression_is_true` · `price_value` | Cảnh báo nếu nhỏ hơn 0. |
| ✅ Passed | `expression_is_true` · `current_bid_price_value` | Cảnh báo nếu nhỏ hơn 0. |
| ✅ Passed | `expression_is_true` · `bid_count` | Cảnh báo nếu nhỏ hơn 0. |
| ✅ Passed | `expression_is_true` · `seller_feedback_percentage` | Nằm trong khoảng 0 – 100 |
| ⚠️ Warn | `expression_is_true` · `marketing_price_discount_percentage` | Kỳ vọng nằm trong khoảng 0 – 100 |
| ⚠️ Warn | `accepted_values` · `adult_only` | Kỳ vọng thuộc `True`, `TRUE`, `FALSE` |
| ⚠️ Warn | `expression_is_true` · `seller_feedback_score` | Cảnh báo khi điểm feedback nhỏ hơn 0. Model staging hiện chuẩn hóa NULL và giá trị âm thành 0 trước khi test |

Cả 3 cảnh báo nằm trong `models/staging/schema.yml` (dòng 54, 90, 72). Cảnh báo không làm dừng pipeline nhưng cần điều tra dữ liệu nguồn trước khi dùng các cột này để ra kết luận.

Các model Silver còn lại đã chạy thành công:

| Lệnh | Model | Kết quả |
|---|---|---|
| `dbt run --select ebay_data_cleaned` | `SILVER.ebay_data_cleaned` (incremental) | ✅ 1/1 |
| `dbt run --select ebay_data_json_expanded` | `SILVER.ebay_data_json_expanded` (table) | ✅ 1/1 |

### 5.2. Tầng Gold: `dbt build --select marts`

**16 mục: 16 thành công** (5 model + 11 test).

| Nhóm test | Kết quả |
|---|---|
| `not_null` + `unique` trên `category_key`, `condition_key`, `seller_key`, `listing_key` | ✅ Passed |
| `relationships` `fact_listing` → `dim_category`, `dim_seller`, `dim_condition` | ✅ Passed |

### 5.3. Nguyên tắc dữ liệu

- Không thay `NULL` bằng 0 một cách mặc định. Một số trường được chuẩn hóa theo quy tắc riêng (ví dụ `seller_feedback_score`, `marketing_price_discount_percentage`).
- Chỉ so sánh hoặc tổng hợp giá khi xác nhận cùng mã tiền tệ. `fact_listing` hiện không lưu currency code, nên cần thận trọng khi phân tích giá ở Gold.
- Grain của dữ liệu Silver là một listing trong một ngày quan sát (`item_id`, `load_date`), không phải một dòng duy nhất cho `item_id` trong toàn bộ lịch sử. Fact Gold dùng `listing_key` để phân biệt các phiên bản snapshot.
- Khi bóc tách JSON lồng nhau phải đảm bảo không nhân bản listing.

---

## 6. Công nghệ sử dụng

| Hạng mục | Công cụ |
|---|---|
| Nguồn dữ liệu | eBay API |
| Ngôn ngữ | Python, SQL |
| Điều phối | Apache Airflow |
| Container | Docker, Docker Compose |
| Hạ tầng | AWS EC2 (chạy 24/7) |
| Data lake | Amazon S3 |
| Data warehouse | Snowflake (Bronze / Silver / Gold) |
| Biến đổi dữ liệu | dbt |
| Kiến trúc | Medallion Architecture, ELT, Star Schema |
| BI | Power BI |
| Quản lý mã nguồn & CI/CD | Git, GitHub |

---

## 7. Cấu trúc repository

```text
ddd/
├── .astro/                         # Cấu hình Astronomer
├── .github/                        # Workflow CI/CD
├── dags/
│   └── dags.py                     # Định nghĩa DAG
├── docs/                           # Tài liệu dự án
├── include/
│   └── ebay_ingest.py              # Script Python cào dữ liệu từ Ebay API
├── jaffle_shop/                    # dbt project
│   ├── models/
│   │   ├── staging/                # Chuẩn hóa dữ liệu thô và làm sạch (Silver), kèm khai báo test
│   │   ├── data_quality/           # kiểm tra chất lượng dữ liệu
│   │   ├── intermediate/           # Tách các trường JSON lồng nhau thành cột riêng (Silver)
│   │   └── marts/                  # Star Schema (Gold): bảng fact và dim
│   ├── seeds/
│   ├── dbt_project.yml
│   ├── packages.yml
│   └── profiles.yml
├── snowflake
├── tests
├── docker-compose.yml
├── Dockerfile
├── packages.txt
├── requirements.txt
└── README.md
```

| Thư mục | Vai trò |
|---|---|
| `dags/` | DAG và quan hệ phụ thuộc giữa các task |
| `include/` | Script Python cho bước ingestion |
| `jaffle_shop/` | Toàn bộ dbt project (tên `jaffle_shop` là tên mặc định của dbt) |
| `models/staging/` | Chuẩn hóa dữ liệu thô và schema tests |
| `models/data_quality/` | `dq_check`, kiểm tra chất lượng |
| `models/intermediate/` | Bóc tách JSON lồng nhau |
| `models/marts/` | Fact và dimension cho BI |
| `macros/generate_schema_name.sql` | Quyết định tên schema thực tế (`SILVER`, `GOLD`) |
| `docs/DATA_CATALOG.md` | Ý nghĩa nghiệp vụ, grain và quy ước sử dụng các dataset chính |
| `docs/AI_USAGE.md` | Nguyên tắc và quy trình sử dụng AI an toàn, có kiểm chứng |
| `docs/AI_USAGE_LOG.md` | Nhật ký phần AI hỗ trợ, chỉnh sửa và kết quả kiểm tra |

---

## 8. Cài đặt và chạy

### Yêu cầu

- Git, Docker Desktop (hoặc Docker Compose), Astro CLI
- Tài khoản eBay Developer (để gọi API)
- Tài khoản Snowflake
- AWS: EC2, S3

### 8.1. Clone

```bash
git clone <REPOSITORY_URL>
cd ebay_pipeline_de
```

### 8.2. Cấu hình môi trường

Tạo file `.env` ở thư mục gốc với các biến mà `docker-compose.yml`, DAG và `include/ebay_ingest.py` đọc (eBay API, Snowflake, AWS). 

Thêm `AIRFLOW_CONN_SNOWFLAKE_DEFAULT` vào `.env` cục bộ bằng Snowflake connection URI đã URL-encode; không đặt URI có thông tin xác thực trực tiếp trong `docker-compose.yml`.

Cấu hình kết nối Snowflake cho dbt trong `jaffle_shop/profiles.yml` (target `dev`).

Để bật cảnh báo Slack, cấu hình các biến môi trường cho Airflow (không commit webhook):

- `SLACK_WEBHOOK_URL`: Slack incoming webhook.
- `DAILY_CREDITS_THRESHOLD`: ngưỡng credits của `SNOWFLAKE_WAREHOUSE`, mặc định `2`.
- `SNOWFLAKE_WAREHOUSE`: warehouse được tính trong daily credits.
- `EBAY_CATEGORY_REFRESH_DAYS`: số ngày chia vòng quét lại danh mục, mặc định `7`.
- `EBAY_FULL_RECONCILIATION_DAY_OF_MONTH`: ngày trong tháng chạy đối soát toàn bộ danh mục, mặc định `1` (chọn từ `1` đến `28`).

Lượt chạy hằng ngày lấy listing mới theo `itemStartDate` và quét đầy đủ một lát danh mục theo vòng. Vì vậy listing cũ thay đổi giá/trạng thái sẽ được quan sát khi danh mục của nó được quét lại, tối đa sau một vòng. Có thể bật `full_reconciliation=true` khi chạy thủ công để quét toàn bộ danh mục; lượt này có thể chạy lâu và chỉ ghi nhận listing biến mất nếu toàn bộ phân trang hoàn tất.

Role Snowflake của Airflow cần quyền đọc `SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY` và các bảng `EBAY_DB.OPS`. Chạy DDL trong `jaffle_shop/macros/ops_audit.sql` trước khi bật notify mới; view `ACCOUNT_USAGE` có độ trễ nên credits thể hiện số liệu sẵn có tại thời điểm notify.

### 8.3. Khởi động Airflow

```bash
astro dev start
```

Mở Airflow UI tại URL terminal thông báo (thường là `http://localhost:8080`), bật DAG.

### 8.4. Chạy dbt

```bash
cd jaffle_shop
dbt deps

# Silver: staging + kiểm tra chất lượng
dbt build --select +dq_check
dbt run   --select ebay_data_cleaned
dbt run   --select ebay_data_json_expanded

# Gold: fact + dimension + tests
dbt build --select marts
```

### 8.5. GitHub Actions và Snowflake deployment setup

Workflow `.github/workflows/ci_pipeline.yml` lint trên pull request, build dbt models đã thay đổi cùng lineage cần thiết trong target `ci`, rồi chạy full `dbt build` với target `prod` sau khi merge vào `main`. PR từ fork chỉ chạy lint vì GitHub không cấp secrets cho fork và không nên dùng `pull_request_target` để cấp credentials cho code không tin cậy.

Thiết lập thủ công trước khi bật workflow:

1. Tạo database/schema riêng cho CI; cấp CI role quyền đọc Bronze/source và tạo/thay thế các models/seeds trong CI schema. Tạo repository secrets: `SNOWFLAKE_CI_ACCOUNT`, `SNOWFLAKE_CI_USER`, `SNOWFLAKE_CI_PRIVATE_KEY`, `SNOWFLAKE_CI_ROLE`, `SNOWFLAKE_CI_WAREHOUSE`, `SNOWFLAKE_CI_DATABASE`, `SNOWFLAKE_CI_SCHEMA`.
2. Tạo GitHub Environment tên `production`, bật required reviewers/approval, rồi thêm environment secrets: `SNOWFLAKE_PROD_ACCOUNT`, `SNOWFLAKE_PROD_USER`, `SNOWFLAKE_PROD_PRIVATE_KEY`, `SNOWFLAKE_PROD_ROLE`, `SNOWFLAKE_PROD_WAREHOUSE`, `SNOWFLAKE_PROD_DATABASE`, `SNOWFLAKE_PROD_SCHEMA`.
3. Chạy DDL tạo `EBAY_DB.OPS.DEPLOYMENTS` từ `jaffle_shop/macros/ops_audit.sql` bằng role được phép trên database prod. Đảm bảo prod role có quyền merge vào bảng này.
4. Bật branch protection cho `main`, yêu cầu PR và CI checks thành công. Không cấp secrets Snowflake prod cho job pull request.
5. Snowflake connection cho Airflow hiện được truyền qua biến AIRFLOW_CONN_SNOWFLAKE_DEFAULT trong .env local; không commit file .env. Nếu credential cũ từng được đưa lên remote, hãy rotate/revoke credential đó. Xóa credential khỏi file hiện tại không xóa nó khỏi Git history.

### 8.6. Snowflake cost control setup

SQL trong `snowflake/cost_control.sql` tạo resource monitor cho `COMPUTE_WH` với quota 70 credits/tháng và notify tại 75%/90%, đặt auto-suspend 60 giây, tạo `ops.cost_daily` và task chạy 06:00 UTC. Task upsert bốn ngày đã hoàn tất gần nhất mỗi ngày để cập nhật metering có thể tới trễ.

Trước khi chạy SQL:

1. Dùng `SHOW RESOURCE MONITORS` và `SHOW WAREHOUSES LIKE 'COMPUTE_WH'` để kiểm tra monitor/warehouse hiện có. Việc gán monitor mới thay thế monitor đang gắn với warehouse; auto-suspend 60 giây ảnh hưởng mọi workload dùng warehouse này.
2. Xác nhận quota 70 credits/tháng là ngân sách mong muốn; `DO NOTIFY` không tự suspend warehouse. Snowflake gửi thông báo theo cấu hình user/admin notifications của account.
3. Cấp resource-monitor setup cho account administrator. Cấp task owner role quyền đọc `SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY`, tạo task ở `EBAY_DB.OPS`, dùng `COMPUTE_WH`, và `EXECUTE TASK`. `ACCOUNT_USAGE` có thể trễ; task cập nhật rolling window để hấp thụ trễ dữ liệu.
4. Chạy script trên đúng account/database, kiểm tra `SHOW TASKS IN SCHEMA EBAY_DB.OPS`, rồi kiểm tra dữ liệu mới trong `EBAY_DB.OPS.COST_DAILY`.
