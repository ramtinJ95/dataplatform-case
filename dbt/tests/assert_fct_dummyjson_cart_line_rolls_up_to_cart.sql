with cart_line_rollup as (
    select
        cart_id,
        sum(quantity) as calculated_total_quantity,
        sum(gross_line_amount) as calculated_gross_cart_amount,
        sum(net_line_amount) as calculated_net_cart_amount
    from {{ ref('fct_dummyjson_cart_line') }}
    group by 1
)

select
    carts.cart_id
from {{ ref('fct_dummyjson_cart') }} as carts
left join cart_line_rollup using (cart_id)
where coalesce(cart_line_rollup.calculated_total_quantity, 0) != carts.total_quantity
   or abs(coalesce(cart_line_rollup.calculated_gross_cart_amount, 0.0) - carts.gross_cart_amount) > 0.01
   or abs(coalesce(cart_line_rollup.calculated_net_cart_amount, 0.0) - carts.net_cart_amount) > 0.01
