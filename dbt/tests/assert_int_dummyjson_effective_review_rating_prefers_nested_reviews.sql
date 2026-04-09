select
    *
from {{ ref('int_dummyjson__product_review_stats') }}
where (
        review_count > 0
        and (
            avg_review_rating is null
            or abs(effective_review_rating - avg_review_rating) > 0.000001
        )
    )
    or (
        review_count = 0
        and abs(effective_review_rating - catalog_product_rating) > 0.000001
    )
