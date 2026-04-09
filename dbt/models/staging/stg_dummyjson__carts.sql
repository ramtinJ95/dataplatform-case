select
    cart_id,
    source_load_timestamp_utc,
    user_id,
    total as gross_cart_amount,
    discounted_total as net_cart_amount,
    total_products,
    total_quantity
from {{ source('raw', 'raw_dummyjson__carts') }}
