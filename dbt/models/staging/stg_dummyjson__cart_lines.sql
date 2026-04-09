select
    cart_line_id,
    cart_id,
    source_load_timestamp_utc,
    line_index,
    product_id,
    title as line_product_title,
    price as unit_price,
    quantity,
    total as gross_line_amount,
    discounted_total as net_line_amount,
    discount_percentage as line_discount_percentage
from {{ source('raw', 'raw_dummyjson__cart_lines') }}
