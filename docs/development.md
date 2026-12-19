# Development and testing

## Build and test

Start Gradle with Java 17. Gradle looks for installed Java development kits
and can download missing ones through Foojay. The supported combinations live
in [variants.gradle](../gradle/variants.gradle). Build outputs are separated
under `lib/build/g6`, `g5`, `g4` and `g3`.

```bash
./gradlew :lib:check
./gradlew :lib:check -Pvariant=g5
./gradlew :lib:check -Pvariant=g4
./gradlew :lib:check -Pvariant=g3
```

Local builds default to Groovy 6. Each `:lib:check` runs the main suite on that
variant's minimum Java version. It also runs `:lib:recordTest` on Java 17
against the same library. Java records are covered on every variant.
The extra Groovy record example requires Groovy 4 or later.

Run individual tests with Gradle's test filter.

```bash
./gradlew :lib:test --tests '*JavaCompatibilityUSpec' --tests '*PojoSupportSpec'
./gradlew :lib:test --tests '*ScanBuilderUSpec' --tests '*DynamoDbICSpec*' -Pvariant=g3
./gradlew :lib:recordTest -Pvariant=g4
```

Java examples intended for applications belong in `lib/src/test/java` or
`lib/src/recordTest/java` so the Java compiler checks them. The public
`DynamoStorable.java` interface lives beside its Groovy dependencies for
joint compilation. This preserves a Java default method on every variant.

## Testing a storage implementation

`Storable` and `DbMapper` live in `lib/src/main/java` and depend only on Java.
`PortableStorableSpec` maps the same objects into plain Java documents and
DynamoDB values. `PortableStorableICSpec` checks typed reads, writes and stale
versions against DynamoDB Local. Run both with the command below.

```bash
./gradlew :lib:test --tests '*PortableStorable*'
```

## DynamoDB Local

The first integration test in a test process starts DynamoDB Local in memory
on a free port bound to `127.0.0.1`. Its Java 17 process exits when the test
process closes its input stream. Tests use local credentials and work without
Docker or an Amazon Web Services account. The server and its dependencies are
confined to the test build. The optional `lib/docker-compose.yml` is for
manual experiments and its tables are independent of the test suite.

## Release checks

```bash
./tools/release-impress.sh --dry-run 2.0.0
```

This checks all four tags against a temporary Maven repository. Each build
runs the checks before packaging. The independent Java project in
`tools/consumer` then resolves the published dependency and checks Groovy,
Java, mapping and transaction replay. The simulation creates no Git tags.

Pass the numeric version to the script. It appends the Groovy major version
to every tag, including `2.0.0-g6` for Groovy 6. JitPack passes the requested
tag through `-PjitpackVersion` to select the variant. A leading `v`, a missing
or unsupported suffix, or a conflicting `-Pvariant` fails the release build.

For a real release, run `./tools/release-impress.sh VERSION` from a clean
`main` already pushed to `origin`. The script rejects existing tags and pushes
all four references together. A successful push creates the tags. Verify the
JitPack builds separately before announcing availability.

## Documentation Style

- Keep the root README concise.
- Put durable examples under `docs/`.
- Add Java examples for every public API intended to be pleasant from Java.
- Prefer code that compiles against the current public API over pseudocode.
- When adding a Java-facing API, add or update a Java fixture in
  `lib/src/test/java`.
