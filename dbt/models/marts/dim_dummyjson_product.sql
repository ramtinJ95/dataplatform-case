select
    product_id,
    product_title,
    category,
    brand,
    price,
    stock,
    product_rating,
    catalog_discount_percentage,
    source_load_timestamp_utc
from {{ ref('stg_dummyjson__products') }}
