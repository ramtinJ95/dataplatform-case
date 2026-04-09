select
    *
from {{ ref('agg_dummyjson_product_review_demand_gap') }}
where (
        review_count > 0
        and review_signal_source != 'nested_reviews'
    )
    or (
        review_count = 0
        and review_signal_source != 'catalog_fallback'
    )
