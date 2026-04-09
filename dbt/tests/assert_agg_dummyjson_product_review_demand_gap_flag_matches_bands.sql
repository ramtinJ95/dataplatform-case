select
    *
from {{ ref('agg_dummyjson_product_review_demand_gap') }}
where high_demand_low_review_flag != (demand_band = 'high' and review_band = 'low')
