### New Features

- Helm chart: the Apache Cassandra backend (beta) of the NoSQL metastore can be configured with
  `persistence.nosql.cassandra`. The credentials in the secret named by
  `persistence.nosql.cassandra.secret.name` are used by the server and the maintenance jobs.
