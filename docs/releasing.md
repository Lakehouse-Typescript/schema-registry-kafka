# Releasing

Update the package version and changelog, then run the unit, package-install,
Java, and Python interoperability checks described in the README.

The registry supports `avro-type` 0.1.0 and later and `kafka-platform` 0.5.0
and later. The package-install check verifies installation from the public
registry. Publish newer dependency versions first when a release uses their
features.

Configure npm trusted publishing for the `schema-registry-kafka` package and
the repository's `release.yml` workflow. A GitHub release tagged
`v<version>` runs the package checks and publishes to npm with provenance.

Publish Schema Registry Kafka before releasing Tableflow versions that depend
on it. Verify the published command and entry points in a fresh npm project.
