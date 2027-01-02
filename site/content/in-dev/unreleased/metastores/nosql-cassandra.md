---
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
title: NoSQL Cassandra
type: docs
weight: 300
---

{{< alert note >}}
The Cassandra backend is currently in **beta**.
{{< /alert >}}

{{< alert important >}}
Polaris only works reliably with Cassandra if both of these requirements are met:

- All Polaris instances use the same, single [active Cassandra data center](#one-active-data-center).
- All Cassandra nodes are configured with [`paxos_variant: v2`](#paxos-variant), which is not
  Cassandra's default.
{{< /alert >}}

The Cassandra backend stores Polaris metadata in Apache Cassandra and uses the Apache Cassandra
Java driver directly. Polaris configures the driver from its normal configuration sources, as
described below. The driver's own configuration files, such as the `application.conf` that
standalone Java-driver applications commonly use, are not loaded, so settings placed there have
no effect.

## Basic configuration

Configure the NoSQL backend and its Java-driver contact points and local data center:

```properties
polaris.persistence.type=nosql
polaris.persistence.nosql.backend=Cassandra
polaris.persistence.nosql.cassandra.driver.basic.contact-points=cassandra-1.example:9042,cassandra-2.example:9042
polaris.persistence.nosql.cassandra.driver.basic.load-balancing-policy.local-datacenter=dc1
polaris.persistence.nosql.cassandra.keyspace=polaris
```

The Polaris server only becomes ready if it can use Cassandra. Its readiness endpoint,
`/q/health/ready`, otherwise reports the server as down, and the server logs the reason.

For plaintext username/password authentication, configure both properties. Polaris uses its
default authentication provider automatically:

```properties
polaris.persistence.nosql.cassandra.auth.username=<username>
polaris.persistence.nosql.cassandra.auth.password=<password>
```

`auth.authorization-id` is available for servers that support proxy authentication. Integrators
that need another mechanism can provide a CDI Java-driver `AuthProvider` qualified with
`@Identifier("name")` from `io.smallrye.common.annotation`, then set `auth.provider-name=name`.

The generated [Cassandra configuration reference]({{% relref "../configuration/config-sections/smallrye-polaris_persistence_nosql_cassandra" %}})
lists Polaris-specific configuration. Additional Java-driver options can be set under
`polaris.persistence.nosql.cassandra.driver` using their exact driver option paths. See the
[Apache Cassandra Java Driver configuration manual](https://github.com/apache/cassandra-java-driver/blob/4.x/manual/core/configuration/README.md)
for their semantics. Polaris owns the request timeout, consistency levels, and metrics factory
and naming settings.
Native authentication options cannot be combined with Polaris authentication settings, and native
TLS options cannot be combined with a named Quarkus TLS configuration.

## One active data center

A Polaris deployment supports one active Cassandra data center, which all of its instances must use.
Other data centers can serve as passive replicas. With the default consistency levels, lightweight
transactions are only coordinated within one data center. If Polaris wrote through two data centers,
two conflicting commits could both succeed. Asynchronous replication between data centers can also
expose a reference before the objects it points to arrive.

Polaris rejects the Java-driver options that can send requests to another data center:
`basic.load-balancing-policy.class` and all options under
`advanced.load-balancing-policy.dc-failover`. It cannot detect the following mistakes:

- Polaris instances with different `local-datacenter` values. Use the same value for all servers and
  the Admin Tool. Each instance logs its local data center and consistency levels when it opens
  the metastore.
- A load balancer that distributes connections across Cassandra nodes in several data centers.

To move Polaris to another data center:

1. Stop all Polaris instances, including maintenance jobs.
2. Run `nodetool repair --full -pr <keyspace>` on every node in **all** data centers, and check that it
   succeeds. This completes unfinished transactions and copies missing data.
3. Start Polaris with the new `local-datacenter` and contact points.

If the old data center is lost, commits that were not replicated yet are lost, too.

## Paxos variant

Polaris relies on Cassandra's lightweight transactions for every commit. With Cassandra's default,
`paxos_variant: v1`, they are not guaranteed to be linearizable while token ranges move, for
example when nodes are added, removed, or replaced. Polaris therefore requires `v2`, which is
available in Cassandra 4.1 and later. Set it in `cassandra.yaml` on **all** Cassandra nodes before
using the backend:

```yaml
paxos_variant: v2
```

To switch an existing cluster:

1. Ensure that all nodes run the same Cassandra version, 4.1 or later. Do not add, remove, or replace
   nodes until the switch is complete.
2. Run `nodetool repair --full -pr` on each node.
3. Set `paxos_variant: v2` on each node with a rolling restart.

The setting applies to all applications that use the cluster. Polaris can keep running during the
switch. However, a Polaris instance that is started during the switch only becomes ready once a node
that already uses `v2` answers the check. To avoid this, set `allow-unsafe-paxos-v1=true` as described
below, and remove it afterwards.

Polaris reads the setting from `system_views.settings` when it opens the metastore. If it is not `v2`,
the server does not become ready, and all requests and Admin Tool commands that need the metastore
fail. This check has two limits:

- Each Cassandra node only reports its own setting. Polaris only checks the node that answers, and
  repeats a failed check, usually with another node. The check therefore only reliably detects clusters
  in which no node uses `v2`.
- If Cassandra uses authorization, the role that Polaris uses needs access to this table. A grant on
  all keyspaces does not include it. Without access, Polaris logs a warning and skips the check. To
  grant access:

  ```sql
  GRANT SELECT ON TABLE system_views.settings TO <role>;
  ```

Setting `polaris.persistence.nosql.cassandra.allow-unsafe-paxos-v1=true` allows Polaris to use `v1`.
This is unsafe. Use it only to keep an existing deployment running until its cluster has been switched
to `v2`. The variants named `..._without_linearizable_reads...` are always rejected, because they give
up guarantees that Polaris relies on.

With the default consistency levels, Polaris does not need `paxos_state_purging: repaired`. That
setting is for clients that commit with a weaker consistency level than they use for Paxos. If you set
`serial-consistency-level=SERIAL` and the keyspace is replicated to several data centers, also set
`consistency-level=QUORUM`. If you enable `repaired` anyway, Paxos repairs must run regularly.
`nodetool repair` includes them with `paxos_variant: v2`, but other repair tools may not. To disable
`repaired` again, use `gc_grace`, never `legacy`.

### Accord

Cassandra 6.0 can run transactions with Accord instead of Paxos. Using Accord with Polaris is
**experimental**: it was only tested with a preview version of Cassandra 6.0.

Use Accord only if the keyspace is replicated to a single data center. Accord always needs a majority
of all replicas, counted across **all** data centers, and does not support the `LOCAL_` consistency
levels that Polaris uses by default. With passive replicas in another data center, commits could have
to wait for that data center, and fail if it is unavailable.

To use Accord:

1. Change the consistency levels for all Polaris servers and the Admin Tool. Otherwise, requests fail
   as soon as the tables use Accord:

   ```properties
   polaris.persistence.nosql.cassandra.consistency-level=QUORUM
   polaris.persistence.nosql.cassandra.serial-consistency-level=SERIAL
   ```

2. Set `accord.enabled: true` in `cassandra.yaml` on all Cassandra nodes.
3. Set `transactional_mode = 'full'` for both tables. Existing tables also have to be migrated, which
   requires repairs. See [Onboarding to Accord](https://cassandra.apache.org/doc/6.0/cassandra/managing/operating/onboarding-to-accord.html).

Polaris still requires `paxos_variant: v2`.

## Request timeout and consistency

Use Polaris settings for the session-wide request timeout and the consistency levels applied to
metadata operations:

```properties
polaris.persistence.nosql.cassandra.request-timeout=10s
polaris.persistence.nosql.cassandra.consistency-level=LOCAL_QUORUM
polaris.persistence.nosql.cassandra.serial-consistency-level=LOCAL_SERIAL
```

When omitted, `request-timeout` defaults to the larger of `ddl-timeout` and `dml-timeout`.
The backend still applies `ddl-timeout` to schema creation and `dml-timeout` to metadata statements.
The consistency defaults are `LOCAL_QUORUM` for object reads, writes, backend scans, and the
commit phase of conditional mutations, and `LOCAL_SERIAL` for reference reads and the Paxos
phase of conditional mutations. Reference reads resolve unfinished Paxos proposals before
returning and are idempotent, allowing driver retries. Regular consistency supports
`LOCAL_QUORUM`, `QUORUM`, and `ALL`; serial consistency supports `LOCAL_SERIAL` and `SERIAL`.
Weaker regular levels are rejected because they do not ensure quorum overlap. All Polaris
instances must use compatible consistency settings. Selecting `SERIAL` alone does not establish
support for writers in
[multiple data centers](#one-active-data-center).

Reference creation, updates, and deletion use lightweight transactions. Ordinary object writes
and deletes are intended for immutable objects whose IDs are not reused. Mutable, versioned
objects must use conditional insert, update, and delete operations throughout their lifecycle.

Set these Polaris properties instead of `driver.basic.request.timeout`,
`driver.basic.request.consistency`, or `driver.basic.request.serial-consistency`; those driver
options are rejected rather than silently ignored.

## Metrics

When a Micrometer registry is available in Quarkus, Polaris enables session metrics
`connected-nodes` and `cql-requests`. The default node metrics are `pool.open-connections`,
`errors.request.write-timeouts`, `errors.request.read-timeouts`, `errors.request.unavailables`,
`errors.request.others`, and `errors.connection.init`.

Override either category with an explicit list of driver metric names. Each configured list
replaces that category's defaults; an empty value disables the category:

```properties
polaris.persistence.nosql.cassandra.driver.advanced.metrics.session.enabled=connected-nodes,cql-requests
polaris.persistence.nosql.cassandra.driver.advanced.metrics.node.enabled=pool.open-connections,pool.in-flight
```

For example, to disable all node metrics:

```properties
polaris.persistence.nosql.cassandra.driver.advanced.metrics.node.enabled=
```

Driver histogram options remain configurable, for example
`polaris.persistence.nosql.cassandra.driver.advanced.metrics.session.cql-requests.highest-latency=10s`.
The metrics factory, ID generator, and metric prefix are managed by Polaris.

## TLS and mTLS with Quarkus

In a Quarkus deployment, use the Quarkus TLS Registry. Set the Cassandra
`tls-configuration-name` and configure that named TLS bucket with the CA certificate(s) trusted
for the Cassandra server:

```properties
polaris.persistence.nosql.cassandra.tls-configuration-name=cassandra
polaris.persistence.nosql.cassandra.tls-hostname-validation=true
quarkus.tls.cassandra.trust-store.pem.certs=/etc/cassandra-tls/ca.crt
```

For mTLS, additionally mount the client certificate and key from a secret and configure them in
the same bucket:

```properties
quarkus.tls.cassandra.key-store.pem.client.cert=/etc/cassandra-tls/client.crt
quarkus.tls.cassandra.key-store.pem.client.key=/etc/cassandra-tls/client.key
```

Quarkus accepts these values from normal runtime configuration sources, including environment
variables and mounted configuration files. Keep Cassandra hostname validation enabled (the
default) and configure a real trust store; `trust-all` and disabled hostname validation are only
appropriate for controlled tests. `tls-hostname-validation` applies only when
`tls-configuration-name` selects a Quarkus TLS configuration. Do not also configure Java-driver
TLS options under `polaris.persistence.nosql.cassandra.driver`.

For details of the TLS Registry and supported PEM formats, see the
[Quarkus TLS Registry reference](https://quarkus.io/guides/tls-registry-reference/).

## Bootstrapping

Before using the backend, a DBA must create the configured Cassandra keyspace with the
deployment-appropriate replication strategy. The backend creates its tables but does not create
the keyspace.

The managed schema requires Apache Cassandra 5.0 or later and uses the Unified Compaction
Strategy (UCS). Run schema initialization from exactly one administrative process at a time on
Cassandra versions before 6.0; `CREATE TABLE IF NOT EXISTS` does not make concurrent DDL safe on
those versions. The server also runs schema setup when its readiness check or a request first opens the
metastore, and then creates missing tables. Finish schema initialization with one Admin Tool process
before starting server replicas. When both tables already exist, the server only validates the schema
without issuing DDL, so server credentials do not need table-creation permissions.

The following are the complete table definitions that Polaris creates. Replace `<keyspace>` with
the configured keyspace name when running them manually.

```sql
CREATE TABLE IF NOT EXISTS <keyspace>.refs
(
  r text,
  n text,
  p blob,
  c bigint,
  t blob,
  PRIMARY KEY ((r, n))
) WITH compaction = {'class': 'UnifiedCompactionStrategy', 'scaling_parameters': 'T4'};

CREATE TABLE IF NOT EXISTS <keyspace>.objs
(
  r text,
  i blob,
  t text,
  v text,
  d blob,
  c bigint,
  q int,
  PRIMARY KEY ((r, i))
) WITH compaction = {'class': 'UnifiedCompactionStrategy', 'scaling_parameters': 'T4'};
```

`objs` primarily stores immutable metadata objects retrieved by primary key. `refs` stores small,
frequently read metadata rows that are conditionally updated. Neither table is a TTL-based
time-series workload. `T4` is the UCS tiered baseline for these point-lookup workloads. Operators
should review the [UCS tuning guidance](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compaction/ucs.html)
against their read/write ratio, read amplification, and compaction capacity; a more leveled
setting can be appropriate when read latency dominates.

### Cassandra 4.x compatibility

Cassandra 4.1 is the oldest version that supports the required [Paxos variant](#paxos-variant). It
does not provide UCS. To use the backend with Cassandra 4.1, create both tables yourself before
running the Polaris Admin Tool, using the definitions above with the compaction clause replaced by:

```sql
WITH compaction = {'class': 'SizeTieredCompactionStrategy'};
```

When the tables already exist, Polaris validates the required columns and primary key but does
not issue its Cassandra 5.0 UCS DDL. This is a compatibility path; Cassandra 5.0 is the supported
baseline for new deployments.

Then bootstrap the metastore with the Polaris Admin Tool. See the
[Admin Tool]({{% ref "../admin-tool" %}}) documentation for the bootstrap command and other
administrative operations.

## Regular maintenance

The Polaris NoSQL backend requires regular maintenance to remove stale data. Run it once per day with
the [Admin Tool]({{% ref "../admin-tool" %}}#running-nosql-maintenance), which needs the same
Cassandra configuration as the server.

Maintenance can run while Polaris is in use. It reads all rows of both tables, without a rate limit by
default. If that puts too much load on the cluster, run it during off-peak hours or set
`polaris.persistence.nosql.maintenance.object-scan-rate-limit-per-second`.

Deleting data does not free disk space immediately. Cassandra removes deleted data when a compaction
merges it with its deletion marker (tombstone). It keeps the tombstones for at least the table's
`gc_grace_seconds`, 10 days by default. [Repair](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/repair.html)
all Cassandra nodes at least once within that period, because deleted data can reappear otherwise.

### Deleting a realm

To delete a realm, run the Admin Tool's [`purge` command]({{% ref "../admin-tool" %}}#purging-realms-and-principal-credentials).
This cannot be undone, and the name of a purged realm cannot be used again.

The command only marks the realm for deletion, and Polaris servers stop serving it. The next maintenance
run then deletes the data of the realm. If that run reports that the realm was not marked as purged, the
following run tries again.
