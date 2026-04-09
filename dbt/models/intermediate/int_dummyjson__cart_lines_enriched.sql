{{ config(materialized='table') }}

select
    cart_lines.cart_line_id,
    cart_lines.cart_id,
    carts.user_id,
    cart_lines.line_index,
    cart_lines.product_id,
    coalesce(products.product_title, cart_lines.line_product_title) as product_title,
    products.category,
    products.brand,
    cart_lines.unit_price,
    cart_lines.quantity,
    cart_lines.gross_line_amount,
    cart_lines.net_line_amount,
    cart_lines.line_discount_percentage,
    cart_lines.source_load_timestamp_utc
from {{ ref('stg_dummyjson__cart_lines') }} as cart_lines
left join {{ ref('stg_dummyjson__carts') }} as carts using (cart_id)
left join {{ ref('stg_dummyjson__products') }} as products using (product_id)
