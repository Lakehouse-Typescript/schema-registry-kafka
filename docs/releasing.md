# Releasing

Update the package version and changelog, then run the unit, package-install,
Java, and Python interoperability checks described in the README.

The registry supports `avsc` 5.7.9 and later and `kafka-platform` 0.5.0
and later. The package-install check verifies installation from the public
registry. Publish newer dependency versions first when a release uses their
features.

For Kafka 4.1.1 SASL support, publish Kafka Platform with post-authentication
version negotiation first. Raise the `kafka-platform` lower bound to that
release and refresh the lockfile before publishing the registry.

Configure npm trusted publishing for the `schema-registry-kafka` package and
the repository's `release.yml` workflow. A GitHub release tagged
`v<version>` runs the CI checks, including Kafka and Confluent interoperability,
and publishes to npm with provenance.

Publish Schema Registry Kafka before releasing Tableflow versions that depend
on it. Verify the published command and entry points in a fresh npm project.
