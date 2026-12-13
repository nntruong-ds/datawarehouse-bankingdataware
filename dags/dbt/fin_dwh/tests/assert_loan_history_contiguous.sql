{#
  SCD2 liền mạch: với mỗi khoản vay, các phiên bản nối tiếp nhau đúng chỗ
  (valid_to của phiên bản này = valid_from của phiên bản kế tiếp) và mỗi phiên bản
  có valid_from < valid_to.
  Chồng lấn -> một ngày đếm khoản vay hai lần; hở -> một ngày thiếu khoản vay.
  Cả hai làm sai báo cáo as-of rpt_npl_ratio_daily -> mức error.
  (Khóa (loan_id, valid_from) duy nhất thì đã có test unique trên loan_version_key.)
#}
{{ config(store_failures=true, severity='error') }}

with versions as (
    select
        loan_id,
        valid_from,
        valid_to,
        lead(valid_from) over (partition by loan_id order by valid_from) as next_valid_from
    from {{ ref('dim_loan_history') }}
)

select
    loan_id,
    valid_from,
    valid_to,
    next_valid_from,
    case
        when valid_from >= valid_to then 'khoảng rỗng'
        when next_valid_from < valid_to then 'chồng lấn'
        else 'hở'
    end as problem
from versions
where
    valid_from >= valid_to
    or next_valid_from <> valid_to
