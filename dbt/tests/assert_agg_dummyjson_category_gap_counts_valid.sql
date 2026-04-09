select
    *
from {{ ref('agg_dummyjson_category_review_demand_gap') }}
where gap_product_count > purchased_product_count
   or gap_product_share < 0
   or gap_product_share > 1
