{% docs __overview__ %}
# Banking Data Warehouse

Kho dữ liệu batch cho một ngân hàng bán lẻ giả lập: PostgreSQL 16, dbt Core, Airflow 3 + Astronomer Cosmos.
Mã nguồn và hướng dẫn chạy: [github.com/nntruong-ds/datawarehouse-bankingdataware](https://github.com/nntruong-ds/datawarehouse-bankingdataware).

Ba bài toán dự án xử lý:

- **Giao dịch về trễ và đổi trạng thái.** `fct_transactions` merge theo mốc nạp của warehouse (`loaded_at`), nên giao dịch liên ngân hàng về trễ vẫn được chèn và `PENDING → SETTLED/REVERSED` luôn được cập nhật.
- **Khoản vay chuyển nhóm nợ.** Snapshot SCD Type 2 (`dim_loan_history`) giữ mọi lần đổi nhóm; `rpt_npl_ratio_daily` tính tỷ lệ nợ xấu as-of từng ngày.
- **Sổ cái phải cân Nợ = Có.** Test `assert_trial_balance` trên staging là circuit breaker: sổ lệch thì `fct_gl_entries` và báo cáo không được build.

Cách đọc lineage: `source` (schema `raw`) → `stg_*` (view làm sạch) → `dim_*` / `fct_*` / `rpt_*` (schema `marts`).
Người đọc báo cáo không vào `marts` mà đọc view `secure.<tên model>`: lọc theo chi nhánh (RLS) và che các cột gắn `meta.pii`.

Toàn bộ dữ liệu là giả lập.
{% enddocs %}

{% docs col_branch_id %}
Mã chi nhánh (vd `HN01`). Cột dùng cho RLS: analyst chỉ thấy các chi nhánh trong `governance.user_branch_access`.
{% enddocs %}

{% docs col_branch_key %}
Khóa thay thế của chi nhánh, md5 của `branch_id`; join tới `dim_branch.branch_key`.
{% enddocs %}

{% docs col_customer_id %}
Mã khách hàng ở core banking (vd `C000123`).
{% enddocs %}

{% docs col_customer_key %}
Khóa thay thế của khách hàng, md5 của `customer_id`; join tới `dim_customer.customer_key`.
{% enddocs %}

{% docs col_date_key %}
Khóa ngày dạng số `YYYYMMDD`; join tới `dim_date.date_key` (lịch 2020–2030).
{% enddocs %}

{% docs col_currency %}
Loại tiền ISO 4217: `VND` hoặc `USD`. Không có bảng tỷ giá: cộng số tiền khác loại tiền với nhau là vô nghĩa.
{% enddocs %}

{% docs col_ingested_at %}
Thời điểm hệ thống nguồn gửi dòng sang, theo đồng hồ giả lập (có thể ở quá khứ). Chỉ để tham khảo; incremental không dựa vào cột này.
{% enddocs %}

{% docs col_loaded_at %}
Thời điểm warehouse nhận dòng (`raw._loaded_at`, đồng hồ của Postgres lúc nạp). Mốc incremental của bảng fact và source freshness dựa vào cột này.
{% enddocs %}
