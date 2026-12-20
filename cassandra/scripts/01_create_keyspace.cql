-- ==============================================================================
-- Apache Cassandra Keyspace Creation
-- Keyspace: ecommerce_keyspace
-- Single-node dev replication factor = 1 (use NetworkTopologyStrategy RF=3 in prod)
-- ==============================================================================
CREATE KEYSPACE IF NOT EXISTS ecommerce_keyspace
WITH replication = {
    'class': 'SimpleStrategy',
    'replication_factor': 1
}
AND durable_writes = true;
