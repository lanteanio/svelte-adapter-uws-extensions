# Extensions documentation

[Package overview](../README.md) | [Migration guide](../MIGRATION.md)

Find [an extension by capability](../README.md#what-is-in-the-box) or check
the [public import paths](public-entries.md). For deployment, start with
[authorization](operations/authorization.md), [tenant isolation](operations/multi-tenant.md),
[capacity planning](reference/capacity.md) and [failure handling](operations/failure-handling.md).

## Tutorial

[Replace adapter-node](setup.md#replace-adapter-node) for HTTP and decide
whether you need shared delivery.

Start with [adapter setup and deployment](setup.md) for an existing app.

[Run the first example](./getting-started.md) with a mock backend, then repeat
it against a real Redis server.

## How-to guides

### Build and operate an application

- [Combine the bus, presence and registry in one hooks file](extensions/combined-hooks.md)
- [Share cache regeneration across workers](./redis-regeneration.md)
- [Choose Redis idempotency keys](./idempotency-keys.md)
- [Handle Redis outages](./redis-outages.md) and [show accessible degradation notices](./degradation-notices.md)
- [Rotate database credentials](./credential-rotation.md)
- [Plan PostgreSQL capacity, failover and recovery](./postgres-operations.md)
- [Clean up expired PostgreSQL data](./postgres-retention.md)
- [Recover storage after a failure](./recovery.md)

### Revoke access and erase data

- [Revoke a Redis identity](./redis-revocation.md)
- [Identify the tenant and user to erase](./tenant-erasure-identity.md)
- [Erase Redis idempotency records](./idempotency-erasure.md)
- Run durable erasure jobs in [Redis](./redis-erasure-jobs.md) or [PostgreSQL](./postgres-erasure-jobs.md)

### Test and publish the package

- [Check code examples](./code-examples.md)
- [Set up integration resources](./integration-resources.md)
- [Test against a real Redis cluster](./real-cluster-oracle.md)
- [Inspect PostgreSQL query plans and maintenance](./postgres-plans.md)
- [Publish the extensions](./releasing.md)

## Reference

### Check compatibility and configure the API

- [CI support matrix](./ci-support.md) and [PostgreSQL support](./postgres-support.md)
- [Public entry points](./public-entries.md) and [factory options](./factory-options.md)
- [Redis session tokens](./session-tokens.md)
- [Replay publish outcomes](./replay-publish-outcomes.md)

### Diagnose errors and interpret metrics

- [Errors, events and log messages](./errors.md) and [operational error codes](./public-error-codes.md)
- [Redis input drops](./input-drops.md)
- [Background work metrics](./background-metrics.md)
- [Circuit breaker metrics](./breaker-metrics.md)
- [Redis relay metrics](./relay-metrics.md)

## Explanation

### How state is shared and reset

- [Tenant namespaces and shared rate budgets](./tenancy.md)
- [Distributed lock internals](./distributed-locks.md)
- [Aggregate resets](./aggregate-generations.md) and [durable alarm generations](./alarm-generations.md)

### How messages and tasks reach workers

- [Worker and process delivery](./worker-delivery.md)
- [Replicated replay durability](./replay-durability.md) and [replay topic limits and epochs](./replay-topics.md)
- [Durable enqueue receipts](./durable-enqueue-receipts.md)
- [Task worker admission](./task-workers.md)
