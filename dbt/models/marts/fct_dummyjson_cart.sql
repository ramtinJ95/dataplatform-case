select
    cart_id,
    user_id,
    gross_cart_amount,
    net_cart_amount,
    total_products,
    total_quantity,
    source_load_timestamp_utc
from {{ ref('stg_dummyjson__carts') }}
