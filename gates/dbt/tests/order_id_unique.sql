select order_id
from {{ ref('staged') }}
group by order_id
having count(*) > 1
