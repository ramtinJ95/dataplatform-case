select
    cart_line_id,
    cart_id,
    user_id,
    line_index,
    product_id,
    product_title,
    category,
    brand,
    unit_price,
    quantity,
    gross_line_amount,
    net_line_amount,
    line_discount_percentage,
    source_load_timestamp_utc
from {{ ref('int_dummyjson__cart_lines_enriched') }}
