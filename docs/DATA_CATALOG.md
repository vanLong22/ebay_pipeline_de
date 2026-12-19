# Data Catalog

## Mục đích và phạm vi

Catalog này mô tả các model chính theo mục đích sử dụng, grain, các quy ước nghiệp vụ và mô tả chi tiết từng cột.

## Danh mục nguồn và model

| Asset | Layer | Grain | Mục đích và cách dùng |
|---|---|---|---|
| `raw_ebay_bronze.raw_ebay_listings` | Bronze source | Một listing được nạp từ file nguồn | Giữ payload eBay dạng `VARIANT` cùng file nguồn, `run_id` và thời điểm nạp để truy vết. |
| `stg_ebay_raw` | Silver staging | Một listing (`item_id`) trong một `load_date`; bản mới nhất được giữ | Trích JSON thành các trường có kiểu dữ liệu; khử trùng lặp theo listing/ngày. |
| `ebay_data_cleaned` | Silver cleaned | Một listing (`item_id`) trong một `load_date` | Loại quan sát không hợp lệ và chuẩn hóa một số trường như giá, phần trăm giảm giá, feedback và cờ boolean. |
| `dq_check` | Data quality | Một lần đánh giá của một quy tắc chất lượng | Trả về `check_id`, tên, metric, trạng thái và thông điệp; không phải bảng giao dịch listing. |
| `ebay_data_json_expanded` | Silver intermediate | Một listing trong một `load_date`, kế thừa grain từ cleaned | Bóc tách một số mảng JSON thành cột category, buying option, shipping và cờ parse lỗi. |
| `ebay_listing_snapshot` | Silver snapshot / SCD2 | Một phiên bản lịch sử của một `item_id` | Lưu thay đổi giá/trạng thái và các phiên bản quan sát; dùng `dbt_valid_from`/`dbt_valid_to` để xác định khoảng hiệu lực. |
| `dim_seller` | Gold dimension | Một `seller_username` | Thuộc tính phản hồi người bán được chọn từ quan sát mới nhất hiện có. |
| `dim_category` | Gold dimension | Một `scraped_category_id` | Danh mục được dùng làm bộ lọc để quét listing qua API; không đại diện cho category leaf của từng listing. |
| `dim_condition` | Gold dimension | Một `condition_id` | Mã và tên tình trạng sản phẩm; mã NULL được thay bằng `-1`, tên thiếu bằng `Unknown`. |
| `dim_date` | Gold dimension | Một ngày lịch (`full_date`) | Lịch ngày tạo sẵn từ năm 2000 đến hết năm 2032; các thuộc tính tuần/thứ theo hàm Snowflake hiện dùng. |
| `fact_listing` | Gold fact | Một phiên bản listing trong snapshot (`item_id`, `dbt_valid_from`) | Fact lịch sử để phân tích listing theo thời gian, trạng thái, giá và các dimension seller/category/condition. |

## Từ điển nghiệp vụ và cách diễn giải

### Định danh, thời gian và truy vết

| Thuật ngữ/cột | Ý nghĩa |
|---|---|
| `item_id` | Mã listing eBay; định danh listing qua các lần quan sát. |
| `load_date` | Ngày quan sát lấy từ partition S3; nếu không lấy được thì dùng ngày của `load_timestamp`. Không đồng nghĩa với ngày tạo listing. |
| `run_id` | ID lần chạy pipeline nạp/xử lý dữ liệu; dùng để tra log và audit. |
| `source_file` | File S3 nguồn của dữ liệu đã nạp; dùng để truy vết và xử lý rerun. |
| `loaded_at` | Thời điểm ghi nhận nạp vào Snowflake; không phải thời điểm listing được tạo trên eBay. |
| `dbt_valid_from`, `dbt_valid_to` | Bắt đầu/kết thúc hiệu lực của một phiên bản snapshot. `dbt_valid_to IS NULL` biểu thị phiên bản hiện hành. |
| `listing_key` | Khóa surrogate của fact, tạo từ `HASH(item_id, dbt_valid_from)` để phân biệt các phiên bản lịch sử. |

### Giá và tiền tệ

- `price_value`/`fact_listing.price` là giá trị số theo tiền tệ nguồn của listing; model không quy đổi thống nhất sang USD.
- `price_currency` có trong Silver, nhưng `fact_listing` hiện không mang theo cột currency. Không nên cộng/gộp giá từ nhiều tiền tệ như cùng một đơn vị.
- Các cột `*_converted_from_value` và `*_converted_from_currency` là thông tin chuyển đổi do eBay cung cấp khi có; không nên hiểu là pipeline tự quy đổi.
- `discount_pct` là phần trăm giảm giá. Model Silver chặn giá trị ngoài khoảng 0–100; giá trị gốc thô vẫn có thể được đối chiếu trong Bronze.

### Trạng thái listing

| Giá trị | Ý nghĩa trong pipeline |
|---|---|
| `ACTIVE` | Tại ngày quan sát, `item_end_date` không sớm hơn `load_date` hoặc không có ngày kết thúc. |
| `ENDED` | Có `item_end_date` và ngày đó sớm hơn `load_date`. |
| `NOT_OBSERVED` | Listing từng có trong dữ liệu nhưng không xuất hiện trong lần quan sát hiện tại. |

### Category và ngày

- `category_l1_id`/`category_l1_name` trong `dim_category` là danh mục dùng để quét API; trường category này không được nhầm với `category_1_*`...`category_4_*` hoặc `leaf_category_id_*` được bóc tách từ payload listing.
- `date_key` có định dạng `YYYYMMDD`. `creation_date_key` dùng `19700101` làm giá trị dự phòng khi thiếu ngày tạo.
- `week_of_year`, `day_of_week_number`, `day_of_week_name` và `is_weekend` tuân theo các hàm/quy ước Snowflake trong session hiện tại; project chưa định nghĩa lịch ISO hoặc fiscal calendar riêng.

## Metadata dbt chi tiết

Mô tả từng cột và tests là nguồn chuẩn trong:

- `jaffle_shop/models/staging/schema.yml`
- `jaffle_shop/models/intermediate/schema.yml`
- `jaffle_shop/models/data_quality/schema.yml`
- `jaffle_shop/models/marts/marts.yml`
- `jaffle_shop/snapshots/schema.yml`
