# Publishing the extensions

[Package overview](../README.md) | [Release history](../CHANGELOG.md)

## Release scope and acceptance

The maintainer publishes from `dev` with `npm publish` after the tests pass.
The package sets `publishConfig.tag` to `next`. Run `npm publish --dry-run`
to inspect the package without uploading it.

`npm run verify:release` runs dependency checks, the unit suite, smoke tests
and service integrations. For changes shared with the adapter or realtime,
`npm run siblings` installs the local adapter head and
`npm run gate:cross-repo -- --quick` exercises the three packed checkouts.
The [cluster delivery test](./real-cluster-oracle.md) checks two native servers
against a Redis Cluster.

## Checking a published package

Use `npm view svelte-adapter-uws-extensions@next version dist.integrity` to see
what the tag resolves to. Substitute an exact version for `next` to inspect
a specific release. The registry integrity identifies the compressed tarball
that npm downloads. A fresh pack of a checkout can differ with npm versions,
line endings or included files. Some releases have no registry `gitHead`.

If a release breaks an application, install its previous working version
and check the [migration guide](../MIGRATION.md) before upgrading again.
