with cart_lines_enriched as (
    select *
    from {{ ref('int_dummyjson__cart_lines_enriched') }}
)

select
    product_id,
    count(distinct cart_id) as cart_count,
    sum(quantity) as units_purchased,
    sum(gross_line_amount) as gross_revenue,
    sum(net_line_amount) as net_revenue_contribution,
    case
        when sum(gross_line_amount) = 0 then null
        else 100.0 * (sum(gross_line_amount) - sum(net_line_amount)) / sum(gross_line_amount)
    end as realized_discount_percentage
from cart_lines_enriched
group by 1
