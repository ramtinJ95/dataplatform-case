select
    product_review_id,
    product_id,
    source_load_timestamp_utc,
    review_index,
    rating as review_rating,
    comment as review_comment,
    review_timestamp_utc,
    reviewer_name,
    reviewer_email
from {{ source('raw', 'raw_dummyjson__product_reviews') }}
