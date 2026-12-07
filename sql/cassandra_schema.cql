CREATE KEYSPACE IF NOT EXISTS paytanja
  WITH replication = {'class': 'NetworkTopologyStrategy', 'dc_tanger': 1};

CREATE TABLE IF NOT EXISTS paytanja.transactions_par_carte (
  carte_id    text,
  event_time  timestamp,
  tx_id       text,
  marchand_id text,
  ville       text,
  montant     decimal,
  PRIMARY KEY ((carte_id), event_time, tx_id)
) WITH CLUSTERING ORDER BY (event_time DESC, tx_id ASC)
  AND default_time_to_live = 86400;
