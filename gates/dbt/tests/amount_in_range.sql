select amount_cents
from {{ ref('staged') }}
where amount_cents is null or amount_cents < 0 or amount_cents > 1000000
