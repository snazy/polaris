### Breaking changes

- Apache Cassandra backend (beta): Polaris requires that Cassandra uses `paxos_variant: v2`.
  Otherwise, the Polaris server does not become ready, and Admin Tool commands that need the metastore
  fail. Cassandra's default is `v1`, which does not guarantee that concurrent commits are handled
  correctly while nodes are added, removed or replaced.
- Apache Cassandra backend (beta): Java driver options that can send requests to another Cassandra
  data center are rejected: `basic.load-balancing-policy.class` and all options under
  `advanced.load-balancing-policy.dc-failover`. The Polaris server does not become ready if one of them
  is set.

### Upgrade notes

- Apache Cassandra backend (beta): before upgrading Polaris, switch all Cassandra nodes to
  `paxos_variant: v2`. The Cassandra metastore page of the documentation describes the steps.
  Cassandra 4.0 does not support `v2` and must be upgraded first. If that is not possible yet,
  `polaris.persistence.nosql.cassandra.allow-unsafe-paxos-v1=true` allows Polaris to use `v1`.
  This is unsafe and only meant as a temporary measure.
- Apache Cassandra backend (beta): if Cassandra uses authorization, run
  `GRANT SELECT ON TABLE system_views.settings TO <role>`, so that Polaris can check the setting.
- Apache Cassandra backend (beta): remove the Java driver options listed under "Breaking changes" from
  the configuration.
