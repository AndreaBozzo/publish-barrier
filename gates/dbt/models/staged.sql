select *
from read_parquet('{{ var("snapshot_parquet").replace("'", "''") }}')
