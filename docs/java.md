# Java Guide

## Java in Impress 2.1.0

Use [transaction checks](features.md#condition-checks) to make a write
depend on another item without modifying that item. For versioned edits,
include the revision in every projection. A primitive numeric field in
your own record or JavaBean can otherwise default to zero.

For JavaBeans and records, Impress converts values of `Map<String, Integer>`
and nested types such as `Map<String, List<Integer>>` recursively.
Map keys are strings. An invalid number identifies the field and map key
in the exception. Floating-point conversions reject overflow to infinity
and underflow from a nonzero number to zero. Use `BigDecimal` when exact
decimal precision matters.

## Java in Impress 2.0.0

| What the application needs | How to express it |
| --- | --- |
| Dynamic fields | `DynamoMap row = db.getItem(table, key).get();` |
| A known Java class | `User user = db.getItem(table, key, User.class).get();` |
| A typed view of an existing request | `GetItemBuilder<User> view = request.returning(User.class);` |
| Fields shared by multiple databases | Implement `Storable` and return the supplied mapper after populating it. |
| DynamoDB-specific mapping | Implement `DynamoStorable`. Use `DynamoDbMapper` in the model and `DynamoMapper` for update operations. |

Reads that omit the class now declare `DynamoMap` as the result type.
This includes the direct read and list helpers. Recompile callers that
previously selected a different type by assignment or an explicit type
argument. Pass that class at the call site. The old builder constructors
without a result class remain available for binary compatibility and are
deprecated because Java cannot infer the actual result type there.

`returning` and `as` return a separate builder. Keep the returned value.
Code that ignored the return value previously changed the original builder.
Other configuration methods such as `fields` still modify their receiver.
The concrete mapper now returns `DynamoMapper` from its fluent interface
methods. Subclasses overriding those methods need a compatible return type.

For versioned models, initialize new items at zero. Review
[write conditions](features.md#optimistic-locking), [dynamic data types](features.md#dynamic-data)
and [bulk deletion conflicts](features.md#deleting-items) before upgrading.

## Portable domain objects

Implement `Storable` to let the caller choose the storage format. The type
parameters belong to the method, so the same object can be passed to
different mappers. `S` represents a stored value and `B` a reconstructed value.

```java
import it.grational.storage.DbMapper;
import it.grational.storage.Storable;
import java.util.List;

public final class Folder implements Storable {
	private String id;
	private long revision;
	private Folder owner;
	private List<Folder> children;

	public Folder(String id, long revision, Folder owner, List<Folder> children) {
		this.id = id;
		this.revision = revision;
		this.owner = owner;
		this.children = children;
	}

	@Override
	public <S, B> DbMapper<S, B> impress(DbMapper<S, B> mapper, boolean versioned) {
		return mapper.with("id", id)
			.withVersion("revision", revision, versioned)
			.withItem("owner", owner, versioned)
			.withItems("children", versioned, children);
	}
}
```

This example models a write. For typed reads provide a map constructor,
a no-argument constructor and setters, or a record. The mapper creates a
fresh child for each nested object. Pass `versioned` explicitly to propagate
the caller's choice. Overloads without the flag enable versioning by default.
See [version handling](features.md#optimistic-locking).

## Upgrading from 1.3

- Replace `implements Storable<AttributeValue, Object>` with
  `implements Storable` and move both types to `impress` as shown above.
  Pass the object directly to `putItem`, `putItems`, `updateItem` or a transaction.
- Code that uses DynamoDB key markers or other service-specific features can
  implement `DynamoStorable`. Every variant uses
  `DynamoDbMapper impress(DynamoDbMapper mapper, boolean versioned)`.
  Change the parameter if the old Groovy 3 or 4 variant used `DbMapper`.
  Passing a DynamoDB-specific model to an unrelated mapper raises
  `IllegalArgumentException`.
- Custom `DbMapper` implementations use plain `Storable` for children and
  implement `withItem(String, Storable, boolean)` and
  `withVersion(String, Number, boolean)`. The
  [test document mapper](../lib/src/test/java/it/grational/storage/DocumentMapper.java)
  shows the contract using only Java values. It is confined to the tests.

Recompile applications after changing the signatures. The JavaBean and
collection examples work on Java 8. Record examples are tested on Java 17.

## Connect

```java
import it.grational.storage.dynamodb.DynamoDb;

DynamoDb dynamo = new DynamoDb();
```

With an existing AWS SDK v2 client:

```java
import it.grational.storage.dynamodb.DynamoDb;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;

DynamoDbClient client = DynamoDbClient.builder()
	.region(Region.EU_WEST_1)
	.build();

DynamoDb dynamo = new DynamoDb(client);
```

An application that supplies a client owns its lifetime. Closing the wrapper
leaves this client open. The no-argument constructor creates a client that
the wrapper will close. A short-lived Java program can use try-with-resources
to release that client when the block ends.

```java
try (DynamoDb db = new DynamoDb()) {
	DynamoMap row = db.getItem("users", KeyFilter.of("id", "user-1")).get();
}
```

## Java POJO

Implement `DynamoStorable` and write the item into the mapper. Return the mapper
so Java callers can chain naturally.

```java
import it.grational.storage.dynamodb.*;

public final class User implements DynamoStorable {
	private String id;
	private String email;
	private String name;
	private int loginCount;

	public User() {}

	public User(String id, String email, String name) {
		this.id = id;
		this.email = email;
		this.name = name;
	}

	public String getId() {
		return id;
	}

	public void setId(String id) {
		this.id = id;
	}

	public String getEmail() {
		return email;
	}

	public void setEmail(String email) {
		this.email = email;
	}

	public String getName() {
		return name;
	}

	public void setName(String name) {
		this.name = name;
	}

	public int getLoginCount() {
		return loginCount;
	}

	public void setLoginCount(int loginCount) {
		this.loginCount = loginCount;
	}

	@Override
	public DynamoDbMapper impress(
		DynamoDbMapper mapper,
		boolean versioned
	) {
		return mapper
			.with("id", id)
			.with("email", email)
			.with("name", name)
			.with("loginCount", loginCount);
	}
}
```

Save and load it:

```java
import it.grational.storage.dynamodb.*;

User user = new User("user-1", "ada@example.com", "Ada Lovelace");
dynamo.putItem("users", user);

User loaded = dynamo
	.getItem("users", KeyFilter.of("id", "user-1"), User.class)
	.get();
```

When loading into a JavaBean, Impress uses the no-arg constructor and JavaBean
setters. DynamoDB numbers are converted to compatible primitive and boxed
numeric setter types. For a nested property or a collection such as
`List<Folder>` or `Set<Folder>`, declare a concrete `Storable` type so Impress
can reconstruct each child. Raw collections carry no element type. A custom
map constructor receives the original maps and lists and owns their conversion.

For JavaBeans and records, declared numeric element types such as
`List<Integer>` are converted element by element. An out-of-range or
fractional value for an integer field raises `IllegalArgumentException`
with the field name. A record with a single `Map` component receives
the value of that component in its canonical constructor.

The table schema owns key identity. For normal `DynamoStorable` objects, do not
mark keys in `impress(...)`; Impress can inspect the DynamoDB table schema when
it needs to extract keys for update, delete, and refresh operations.

## Java Record

Records are supported for immutable read models. Implement `DynamoStorable` and
write record components into the mapper.

```java
import it.grational.storage.dynamodb.*;

public record AuditEvent(
	String streamId,
	long timestamp,
	String eventType
) implements DynamoStorable {
	@Override
	public DynamoDbMapper impress(
		DynamoDbMapper mapper,
		boolean versioned
	) {
		return mapper
			.with("streamId", streamId)
			.with("timestamp", timestamp)
			.with("eventType", eventType);
	}
}
```

```java
AuditEvent event = new AuditEvent(
	"user-1",
	System.currentTimeMillis(),
	"USER_CREATED"
);

dynamo.putItem("events", event);

AuditEvent loaded = dynamo
	.getItem(
		"events",
		KeyFilter.of("streamId", "user-1", "timestamp", event.timestamp()),
		AuditEvent.class
	)
	.get();
```

When loading into a record, Impress calls the canonical record constructor and
converts DynamoDB numeric values to the record component types.

## Dynamic Data With DynamoMap

`DynamoMap` implements `Map<String, Object>`, so it works in Java APIs that
expect a standard map.

```java
import it.grational.storage.dynamodb.DynamoMap;
import java.util.Map;

DynamoMap item = new DynamoMap();
item.put("id", "user-1");
item.put("name", "Ada Lovelace");

Map<String, Object> asMap = item;
dynamo.putItem("users", item);
```

For nested data:

```java
import java.util.Arrays;

DynamoMap user = new DynamoMap();
user.put("id", "user-1");
DynamoMap profile = new DynamoMap();
profile.put("department", "Engineering");
profile.put("skills", Arrays.asList("Java", "DynamoDB"));
user.put("profile", profile);

dynamo.putItem("users", user);
```

## Java-Friendly Mapper Chaining

Start a partial update with the concrete mapper. A variable declared as
`DynamoDbMapper` only exposes the mapping interface.

```java
dynamo.updateItem("users", new DynamoMapper()
	.with("id", "user-1")
	.with("loginCount", 4)
	.remove("obsolete"));
```

`DynamoDbMapper` returns `DynamoDbMapper` from its fluent methods, so Java
chains do not collapse back to the generic `DbMapper` type.

```java
DynamoDbMapper mapper = new DynamoMapper()
	.with("id", "user-1")
	.with("name", "Ada")
	.with("score", 42)
	.with("active", true)
	.withNull("nickname")
	.remove("oldField");
```

Nested objects and lists are supported without converting Java collections to
arrays:

```java
List<User> users = Arrays.asList(
	new User("u1", "ada@example.com", "Ada"),
	new User("u2", "grace@example.com", "Grace")
);

DynamoDbMapper mapper = new DynamoMapper()
	.with("id", "team-1")
	.withItems("members", users);
```

Use `withMappers` when you already have mapper instances:

```java
List<DynamoDbMapper> entries = Arrays.asList(
	new DynamoMapper().with("id", "a"),
	new DynamoMapper().with("id", "b")
);

DynamoDbMapper mapper = new DynamoMapper()
	.with("id", "container-1")
	.withMappers("entries", entries);
```

## Advanced: Explicit Key Markers

Most application code should not use `FieldType.PARTITION_KEY` or
`FieldType.SORT_KEY`. Prefer plain field mapping and let the table schema define
which fields are keys.

Explicit markers are still useful when you need a standalone `DynamoMapper` to
know its key before it is passed to `DynamoDb`. For example, this works without
consulting DynamoDB:

```java
import static it.grational.storage.dynamodb.FieldType.*;

DynamoMapper mapper = new DynamoMapper();
mapper.with("id", "user-1", PARTITION_KEY)
	.with("createdAt", 1700000000L, SORT_KEY)
	.with("name", "Ada");

Map<String, AttributeValue> key = mapper.key();
```

If the mapper is passed to a `DynamoDb` operation with a table name, explicit
markers are usually unnecessary:

```java
DynamoMapper update = new DynamoMapper();
update.with("id", "user-1")
	.with("name", "Ada Lovelace");

dynamo.updateItem("users", update);
```

In the second example, Impress can inspect the `users` table schema and mark the
key fields internally.

## Get, Query, And Scan

Use a typed copy when two callers share the same selection. Both reads
below request the same fields and consistency. Each call to `get()` makes
its own request, so concurrent writes can produce different results.

```java
GetItemBuilder<DynamoMap> request = dynamo
	.getItem("users", KeyFilter.of("id", "user-1"))
	.fields("id", "email")
	.consistent();
GetItemBuilder<User> view = request.returning(User.class);
User projected = view.get();
DynamoMap row = request.get();
```

Use projected results for reading. A full replacement with `putItem`
can erase attributes omitted by the projection. Use a partial update
for an edit based on a subset of fields.

Pass the result class directly so Java can infer the type of the builder.

```java
User user = dynamo
	.getItem("users", KeyFilter.of("id", "user-1"), User.class)
	.fields("id", "email", "name")
	.get();
```

Query:

```java
List<AuditEvent> events = dynamo
	.query("events", KeyFilter.of("streamId", "user-1"), AuditEvent.class)
	.backward()
	.limit(5)
	.take(20)
	.list();
```

Scan:

```java
import static it.grational.storage.dynamodb.DynamoFilter.*;

List<User> activeUsers = dynamo
	.scan("users", User.class)
	.filter(match("status", "active"))
	.fields("id", "email", "name")
	.take(50)
	.list();
```

## KeyFilter Builder

The static `KeyFilter.of(...)` methods are compact, but the builder reads well
from Java when sort keys or range conditions are involved.

```java
KeyFilter exact = KeyFilter
	.partition("userId", "user-1")
	.sort("createdAt", 1700000000L)
	.build();
```

Range condition:

```java
import static it.grational.storage.dynamodb.DynamoFilter.*;

KeyFilter recent = KeyFilter
	.partition("userId", "user-1")
	.sort(greater("createdAt", 1700000000L))
	.build();

List<DynamoMap> events = dynamo.query("events", recent, DynamoMap.class).list();
```

## Table Creation And Billing

On-demand billing is the default:

```java
dynamo.createTable(
	"users",
	"id",
	new Index[] { Index.of("email") }
);
```

Provisioned billing can be explicit:

```java
dynamo.createTable(
	"users",
	"id",
	new Index[] { Index.of("email") },
	BillingOptions.provisioned(5, 5)
);
```

If table and secondary-index capacity should differ:

```java
dynamo.createTable(
	"orders",
	"customerId",
	"createdAt",
	new Index[] { Index.of("status", "createdAt") },
	BillingOptions.provisioned(
		10, 5,  // table read/write
		3, 2    // index read/write
	)
);
```

## Practical Java Repository

```java
import java.util.List;
import static it.grational.storage.dynamodb.DynamoFilter.*;

public final class UserRepository {
	private final DynamoDb dynamo;
	private final String table;

	public UserRepository(DynamoDb dynamo, String table) {
		this.dynamo = dynamo;
		this.table = table;
	}

	public User findById(String id) {
		return dynamo
			.getItem(table, KeyFilter.of("id", id), User.class)
			.get();
	}

	public List<User> activeUsers(int count) {
		return dynamo
			.scan(table, User.class)
			.filter(match("status", "active"))
			.take(count)
			.list();
	}

	public void save(User user) {
		dynamo.putItem(table, user);
	}
}
```
