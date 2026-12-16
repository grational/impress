# Impress Documentation

This documentation is organized for GitHub readers:

- Keep the root [README](../README.md) short enough to scan.
- Put language-specific examples in focused guides.
- Keep feature behavior and operational notes in separate pages that can grow
  without making the project front page hard to use.

## Guides

| Guide | Use It When |
| --- | --- |
| [Groovy guide](groovy.md) | You are using Impress from Groovy or Spock tests. |
| [Java guide](java.md) | You are using Impress from a Java service or want POJO/record examples. |
| [Feature guide](features.md) | You need details on querying, filtering, pagination, schema creation, billing, projections, or updates. |
| [Atomic transactions](features.md#atomic-transactions) | You need all-or-nothing writes across tables, conditions, or safe replay after an uncertain response. |
| [Development and testing](development.md) | You are working on Impress itself or running the integration suite. |

## Common Imports

Groovy:

```groovy
import it.grational.storage.dynamodb.*
import static it.grational.storage.dynamodb.DynamoFilter.*
```

Java:

```java
import it.grational.storage.dynamodb.*;
import static it.grational.storage.dynamodb.DynamoFilter.*;
```

## Mental Model

1. `Storable.impress` writes an object's fields into a supplied `DbMapper`.
   Each call can use a different storage implementation.
2. `DynamoMapper` encodes those fields as DynamoDB values. It maps children
   separately so only the root controls the conditional write.
3. `DynamoDb` sends the request and reconstructs objects on reads.

Start with `Storable` in [Groovy](groovy.md#portable-domain-objects) or
[Java](java.md#portable-domain-objects). Use `DynamoStorable` when you need
DynamoDB-specific operations. `DynamoMap` handles dynamic data and `Dynable`
provides a DynamoDB-specific versioned base class.

## Dependency Version

Replace `VERSION` with the published tag for your Groovy major version.
The [compatibility table](../README.md#compatibility) lists the minimum Java
version and the migration path from 1.3. A commit hash or branch snapshot
uses the default Groovy 6 variant.
