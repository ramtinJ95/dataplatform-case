with purchased_products as (
    select *
    from {{ ref('agg_dummyjson_product_review_demand_gap') }}
    where units_purchased > 0
),

overall_stats as (
    select
        count(*) as overall_purchased_product_count,
        sum(case when high_demand_low_review_flag then 1 else 0 end) as overall_gap_product_count
    from purchased_products
),

category_stats as (
    select
        category,
        count(*) as purchased_product_count,
        sum(case when high_demand_low_review_flag then 1 else 0 end) as gap_product_count,
        avg(review_to_demand_gap_score) as avg_gap_score,
        sum(units_purchased) as total_units_purchased,
        sum(net_revenue_contribution) as total_net_revenue_contribution
    from purchased_products
    group by 1
)

select
    category,
    purchased_product_count,
    gap_product_count,
    gap_product_count::double / nullif(purchased_product_count, 0) as gap_product_share,
    avg_gap_score,
    total_units_purchased,
    total_net_revenue_contribution,
    (
        gap_product_count::double / nullif(purchased_product_count, 0)
    ) / nullif(
        overall_gap_product_count::double / nullif(overall_purchased_product_count, 0),
        0
    ) as gap_share_overindex,
    purchased_product_count < 5 as small_sample_flag
from category_stats
cross join overall_stats
