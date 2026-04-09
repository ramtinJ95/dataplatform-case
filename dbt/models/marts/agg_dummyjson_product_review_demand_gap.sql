with thresholds as (
    select
        0.75::double as high_demand_percentile_threshold,
        0.25::double as low_review_percentile_threshold
),

product_base as (
    select
        product.product_id,
        product.product_title,
        product.category,
        product.brand,
        product.price,
        product.stock,
        review_stats.catalog_product_rating,
        product.catalog_discount_percentage,
        review_stats.review_count,
        review_stats.avg_review_rating,
        review_stats.effective_review_rating,
        case
            when review_stats.review_count > 0 then 'nested_reviews'
            else 'catalog_fallback'
        end as review_signal_source,
        coalesce(product_demand.cart_count, 0) as cart_count,
        coalesce(product_demand.units_purchased, 0) as units_purchased,
        coalesce(product_demand.gross_revenue, 0.0) as gross_revenue,
        coalesce(product_demand.net_revenue_contribution, 0.0) as net_revenue_contribution,
        product_demand.realized_discount_percentage
    from {{ ref('dim_dummyjson_product') }} as product
    left join {{ ref('int_dummyjson__product_review_stats') }} as review_stats using (product_id)
    left join {{ ref('int_dummyjson__product_demand') }} as product_demand using (product_id)
),

ranked as (
    select
        *,
        percent_rank() over (order by units_purchased) as demand_percentile,
        percent_rank() over (order by effective_review_rating) as review_percentile
    from product_base
),

classified as (
    select
        ranked.*,
        ranked.demand_percentile - ranked.review_percentile as review_to_demand_gap_score,
        case
            when ranked.units_purchased = 0 then 'no_demand'
            when ranked.demand_percentile >= thresholds.high_demand_percentile_threshold then 'high'
            when ranked.demand_percentile >= thresholds.low_review_percentile_threshold then 'medium'
            else 'low'
        end as demand_band,
        case
            when ranked.review_percentile <= thresholds.low_review_percentile_threshold then 'low'
            when ranked.review_percentile < thresholds.high_demand_percentile_threshold then 'medium'
            else 'high'
        end as review_band
    from ranked
    cross join thresholds
)

select
    product_id,
    product_title,
    category,
    brand,
    price,
    stock,
    catalog_product_rating,
    catalog_discount_percentage,
    review_count,
    avg_review_rating,
    effective_review_rating,
    review_signal_source,
    cart_count,
    units_purchased,
    gross_revenue,
    net_revenue_contribution,
    realized_discount_percentage,
    demand_percentile,
    review_percentile,
    demand_band,
    review_band,
    review_to_demand_gap_score,
    case
        when demand_band = 'high' and review_band = 'low' then 'high_demand_low_review'
        when demand_band = 'high' then 'high_demand_well_reviewed'
        when demand_band = 'no_demand' then 'no_demand_signal'
        when review_band = 'low' then 'low_review_low_demand'
        else 'balanced'
    end as demand_review_segment,
    demand_band = 'high' and review_band = 'low' as high_demand_low_review_flag
from classified
