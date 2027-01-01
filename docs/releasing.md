# Releasing

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

Update the package version, then run the unit, package-install,
Java, and Python interoperability checks described in the README.

The registry supports `avsc` 5.7.9 and later and `kafka-platform` 0.5.0
and later. The package-install check verifies installation from the public
registry. Publish newer dependency versions first when a release uses their
features.

For Kafka 4.1.1 SASL support, publish Kafka Platform with post-authentication
version negotiation first. Raise the `kafka-platform` lower bound to that
release and refresh the lockfile before publishing the registry.

Check the Kafka storage and Confluent interoperability jobs on the release
commit. With npm CLI 11.15 or later, pack and stage the release from that commit.

```sh
archive=$(npm pack --silent) && npm stage publish "./$archive" --access public
```

In your npm account, open **Staged Packages**, verify the version and checksum,
and approve the package with two-factor authentication. Publish GitHub release
notes separately using the matching `v<version>` tag.

Publish Schema Registry Kafka before releasing Tableflow versions that depend
on it. Verify the published command and entry points in a fresh npm project.
