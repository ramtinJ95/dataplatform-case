select
    product_id,
    source_load_timestamp_utc,
    title as product_title,
    category,
    brand,
    price,
    stock,
    rating as product_rating,
    discount_percentage as catalog_discount_percentage
from {{ source('raw', 'raw_dummyjson__products') }}
