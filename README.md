<p align="center">
  <img src="resources/logo.png" alt="Impress Logo" width="400"/>
</p>

# Impress

Impress is a persistence library for Groovy and Java. A domain object
describes its fields once through `Storable`. The caller supplies a
`DbMapper` that translates those fields into the database representation.

DynamoDB is the storage implementation shipped with Impress. It uses the
Amazon Web Services (AWS) Software Development Kit (SDK) for Java 2.x.
The [Groovy](docs/groovy.md#portable-domain-objects) and
[Java](docs/java.md#portable-domain-objects) examples show how to keep
database types out of a domain model, including its nested objects.

## Why Use It

- Portable objects, nested items, collections and optimistic locking.
- `DynamoMap` for dynamic, map-like records.
- `Dynable` for Groovy domain objects with built-in version support.
- `DynamoStorable` and `DynamoDbMapper` for plain old Java objects (POJOs) and records.
- Fluent `getItem`, `query`, and `scan` builders.
- Rich filter expressions, including nested paths and escaped literal dots.
- Automatic pagination helpers and explicit paged access.
- Automatic key extraction for update, delete, and refresh workflows.
- Table creation with keys, secondary indexes, and billing options.

## Installation

Impress is published through JitPack. Replace `VERSION` with a published tag
from the [compatibility table](#compatibility).

**Gradle**

```groovy
repositories {
	maven { url = 'https://jitpack.io' }
}

dependencies {
	implementation 'com.github.grational:impress:VERSION'
}
```

**Maven**

```xml
<repositories>
	<repository>
		<id>jitpack.io</id>
		<url>https://jitpack.io</url>
	</repository>
</repositories>

<dependency>
	<groupId>com.github.grational</groupId>
	<artifactId>impress</artifactId>
	<version>VERSION</version>
</dependency>
```

## Quick Start

```groovy
import it.grational.storage.dynamodb.*
import static it.grational.storage.dynamodb.DynamoFilter.*

def dynamo = new DynamoDb()

dynamo.createTable(
	'users',
	'id',
	[Index.of('email')] as Index[]
)

dynamo.putItem('users', new DynamoMap(
	id: 'user-1',
	name: 'Ada Lovelace',
	email: 'ada@example.com',
	profile: [
		department: 'Engineering',
		skills: ['Groovy', 'DynamoDB']
	]
))

DynamoMap user = dynamo.getItem('users', KeyFilter.of('id', 'user-1'))
	.fields('id', 'name', 'profile.department')
	.get()

List<DynamoMap> engineers = dynamo.scan('users')
	.filter(match('profile.department', 'Engineering'))
	.take(25)
	.list()
```

## Documentation

GitHub renders Markdown well, so the documentation is split into focused files:

- [Documentation index](docs/README.md)
- [Groovy guide](docs/groovy.md)
- [Java guide](docs/java.md)
- [Feature guide](docs/features.md)
- [Development and testing](docs/development.md)

Start with the Java guide if you are integrating Impress from a Java service.
It includes POJO and record examples, Java-friendly mapper chaining, collection
mapping, and `DynamoMap` as a standard `Map<String, Object>`.

## Core types

| Type | Purpose |
| --- | --- |
| `Storable` | Describes the fields of a portable object using a caller-supplied mapper. |
| `DbMapper<S, B>` | Maps fields to stored values of type `S` and reconstructs values of type `B`. |
| `DynamoDb` | Main entry point for table, item, query, scan, update, delete, and batch operations. |
| `DynamoMap` | Dynamic map-backed item that can be saved directly. |
| `Dynable` | Groovy base class for versioned domain objects. |
| `DynamoStorable` | Java-friendly DynamoDB storable interface. |
| `DynamoDbMapper` | Java-friendly mapper with covariant fluent returns. |
| `DynamoMapper` | Builds DynamoDB `AttributeValue` maps and update expressions. |
| `KeyFilter` | Partition and sort-key condition builder. |
| `DynamoFilter` | Filter expression builder for scans, queries, and sort-key ranges. |
| `Index`, `Keys`, `Scalar` | Table and secondary-index schema helpers. |
| `BillingOptions` | On-demand or provisioned billing configuration for table creation. |
| `PagedResult` | Items plus continuation metadata for manual pagination. |

## Compatibility

Impress 2.0.0 includes [typed Java reads and updates](docs/java.md#java-in-impress-200),
[optimistic locking](docs/features.md#optimistic-locking) and
[conditional bulk deletes](docs/features.md#deleting-items).
If you downloaded the December 16 build before the tags were replaced,
refresh the dependency in every build environment and recompile your application.
For Gradle, run `./gradlew --refresh-dependencies build`.

Starting with 2.0, all variants come from the same commit. Choose the Groovy
major version used by your application. The minimum Java version follows
from that choice. A Java-only project can use any compatible row.

| Groovy | Minimum Java for 2.0 | 2.0 tag | Previous tag |
| --- | --- | --- | --- |
| 6 | 17 | `v2.0.0` | — |
| 5 | 11 | `v2.0.0-g5` | `v1.3.0` |
| 4 | 8 | `v2.0.0-g4` | `v1.3.0-g4` |
| 3 | 8 | `v2.0.0-g3` | `v1.3.0-j8g3` |

The unsuffixed tag moves from Groovy 5 to Groovy 6. Applications staying
on Groovy 5 should select `-g5`. If you implement `Storable`, `DbMapper` or
`DynamoStorable`, follow the [migration guide](docs/java.md#upgrading-from-13)
before recompiling.
The [release checks](docs/development.md#release-checks) run locally before
new tags are published.

## Local Development

Use Java 17 to run Gradle. Integration tests start a private, in-memory
DynamoDB Local instance automatically.

```bash
./gradlew :lib:check
./gradlew :lib:check -Pvariant=g3
```

See [development and testing](docs/development.md) for individual tests,
Java records and the full compatibility matrix.

## Atomic writes across tables

`transaction(token)` composes one indivisible DynamoDB transaction. See the
[transaction guide](docs/features.md#atomic-transactions) for failure handling, replay, and limits.

```groovy
dynamo.transaction(operationId)
	.put('budgets', budgets)
	.put('journal', entries)
	.put('products', products)
	.commit()
```

The first submission freezes the content, conditions and token. A confirmed
cancellation leaves all involved tables unchanged. If a timeout leaves the outcome
unknown, call `commit()` on the same instance within nine minutes of the first
attempt. Impress reuses the exact request and rejects changes after submission.
Once the replay window expires, check the stored data before proceeding.
A new token could apply the same write twice.

Transactions accept at most 100 actions and are never split. DynamoDB
validates the aggregate limit of 4 megabytes. Existing `putItems` batching
remains unchanged.

`delete(table, key, condition)` and `update(table, key, changes, condition)` compose
conditional deletions and attribute changes. `put(table, item, condition)` preserves
the supplied content and uses the explicit condition, useful for restoring an absent
record. A versioned put with a positive version requires a matching stored
version. This prevents a stale write from restoring a deleted item.

The development branch also supports [condition checks](docs/features.md#condition-checks).
`check(table, key, condition)` tests another item without writing it.
`check(table, key, revision)` requires that item to exist at the expected revision.
These methods are unavailable in the 2.0.0 artifacts.

Primary-key reads opt in to strong consistency with
`dynamo.getItem(table, key, type).consistent().get()`. Default reads are unchanged.

## License

Impress is open source software released under the MIT License.
