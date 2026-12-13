{#
  Nhóm nợ xếp theo KHÁCH HÀNG, không theo từng khoản vay (TT 31/2024/TT-NHNN,
  Điều 9): khách có nhiều khoản vay thì mọi khoản cùng một nhóm, lấy nhóm rủi ro
  cao nhất. Một khách vừa có khoản nợ xấu vừa có khoản nợ tốt làm tỷ lệ NPL thấp
  hơn thực tế.
  Việc phân loại do core banking làm, warehouse không tự sửa; test đọc phiên bản
  hiện hành trong dim_loan_history (giống raw.loans) để chặn rpt_npl_ratio_daily
  công bố số sai -> mức error.
#}
{{ config(store_failures=true, severity='error') }}

select
    customer_id,
    count(*) as loan_count,
    min(debt_group) as min_debt_group,
    max(debt_group) as max_debt_group
from {{ ref('dim_loan_history') }}
where is_current
group by 1
having count(distinct debt_group) > 1
