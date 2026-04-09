with products as (
    select *
    from {{ ref('stg_dummyjson__products') }}
),

product_reviews as (
    select *
    from {{ ref('stg_dummyjson__product_reviews') }}
),

review_rollup as (
    select
        product_id,
        count(*) as review_count,
        avg(review_rating) as avg_review_rating
    from product_reviews
    group by 1
)

select
    products.product_id,
    coalesce(review_rollup.review_count, 0) as review_count,
    review_rollup.avg_review_rating,
    products.product_rating as catalog_product_rating,
    coalesce(review_rollup.avg_review_rating, products.product_rating) as effective_review_rating,
    case
        when review_rollup.avg_review_rating is null then null
        else products.product_rating - review_rollup.avg_review_rating
    end as catalog_to_nested_review_rating_delta
from products
left join review_rollup using (product_id)
