select order_id
from {{ ref('staged') }}
where order_id is null
