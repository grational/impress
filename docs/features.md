# Feature Guide

This page summarizes the main features exposed by Impress. Examples are in
Groovy unless Java syntax materially differs; see the [Java guide](java.md) for
Java-specific examples.

## Table Creation

Simple table:

```groovy
dynamo.createTable('users', 'id')
```

Composite key:

```groovy
dynamo.createTable('orders', 'customerId', 'createdAt')
```

Secondary indexes:

```groovy
dynamo.createTable(
  'users',
  'id',
  [
    Index.of('email'),
    Index.of('status', 'createdAt', 'status-createdAt-index')
  ] as Index[]
)
```

Typed keys and indexes:

```groovy
import software.amazon.awssdk.services.dynamodb.model.ScalarAttributeType

dynamo.createTable(
  'metrics',
  Scalar.of('metricId', ScalarAttributeType.S),
  Optional.of(Scalar.of('timestamp', ScalarAttributeType.N)),
  [
    Index.of(
      Scalar.of('category', ScalarAttributeType.S),
      Scalar.of('value', ScalarAttributeType.N),
      'category-value-index'
    )
  ] as Index[]
)
```

Billing options:

```groovy
// Default: PAY_PER_REQUEST
dynamo.createTable('users', 'id')

// Explicit provisioned throughput for table and indexes
dynamo.createTable(
  'users',
  'id',
  [Index.of('email')] as Index[],
  BillingOptions.provisioned(5, 5)
)

// Separate table and index throughput
dynamo.createTable(
  'orders',
  'customerId',
  'createdAt',
  [Index.of('status', 'createdAt')] as Index[],
  BillingOptions.provisioned(10, 5, 3, 2)
)
```

## Put And Batch Write

```groovy
dynamo.putItem('users', new DynamoMap(
  id: 'user-1',
  name: 'Ada'
))
```

`putItem` sends one DynamoDB `PutItem` request. A versioned write checks
the current revision and advances it in that same request. For compatibility,
a failed condition or a conflict with another transaction still raises
`TransactionCanceledException` with a single cancellation reason. Its cause
is the original DynamoDB exception.

For a write that needs a stable token for replay after a timeout, use
[`transaction(token)`](#failures-and-safe-replay). A single `putItem` has no
transaction token. Check the stored state if the outcome is uncertain.

`putItems` groups writes into independent transactions of up to 25 items.

```groovy
dynamo.putItems('users', users)
```

## Dynamic Data

Impress preserves the types of mixed and nested lists,
boolean values, explicit nulls and binary values on a full `DynamoMap`
read and rewrite. Use `SdkBytes`, the Amazon Java client’s immutable
binary value type, for binary fields. Unknown value types raise
`IllegalArgumentException` during mapping.

Nonempty sets of strings, numbers or binary values use the corresponding
DynamoDB set type. Native sets are read into `LinkedHashSet`. DynamoDB does
not guarantee a set's iteration order. Use a list when order matters or
when migrating a scalar set previously saved as a list. Empty collections
and collections of objects are stored as lists. Object collections with
`Storable` children skip null children. Ordinary document lists preserve
explicit null positions.

An explicit null in a dynamic map stores a null attribute. Omit an entry
to leave that attribute unchanged during an update. Use `remove` to delete it.
When updating a `DynamoMap`, keys are literal field names, including dots.
Use `DynamoMapper` for nested changes such as `profile.address.city`.

## GetItem Builder

```groovy
DynamoMap user = dynamo.getItem('users', KeyFilter.of('id', 'user-1'))
  .fields('id', 'name', 'email')
  .get()
```

Typed result:

```groovy
User user = dynamo.getItem('users', KeyFilter.of('id', 'user-1'), User)
  .get()
```

Java callers can use `.returning(User.class)`.

## Query Builder

```groovy
List<DynamoMap> orders = dynamo.query(
    'orders',
    KeyFilter.of('customerId', 'customer-1')
  )
  .backward()
  .take(20)
  .list()
```

Query an index:

```groovy
List<DynamoMap> users = dynamo.query(
    'users',
    'status-index',
    KeyFilter.of('status', 'active')
  )
  .list()
```

Paged query:

```groovy
PagedResult<DynamoMap> page = dynamo.query(
    'orders',
    KeyFilter.of('customerId', 'customer-1')
  )
  .paged(50)
```

## Scan Builder

```groovy
import static it.grational.storage.dynamodb.DynamoFilter.*

List<DynamoMap> active = dynamo.scan('users')
  .filter(match('status', 'active'))
  .fields('id', 'name')
  .take(100)
  .list()
```

Parallel scan segment:

```groovy
List<DynamoMap> segment = dynamo.scan('users')
  .segment(0, 4)
  .limit(100)
  .list()
```

## `take()` Versus `limit()`

Both `query` and `scan` support the same controls for `list()`.

- `limit(n)` bounds the number of items evaluated per request before filtering.
- `take(n)` stops after collecting at most `n` matching items across all pages.
- Without a filter, each request is capped at the number of results still
  needed and respects any smaller page limit.
- With a filter, an explicit positive `limit` sets the page size even when
  `take` asks for fewer matches. Only the requested matches are converted to
  objects. An empty page with a continuation key still leads to another request.

```groovy
def orders = dynamo.query('orders', KeyFilter.of('customerId', 'customer-1'))
	.backward()
	.limit(2)
	.take(5)
	.list()
```

With five small matching orders, the successive request limits are 2, 2 and 1.
Without `take(5)`, `list()` follows the continuation keys to the end.

For a selective filter, `limit(100).take(1)` can find the first match among
100 small items in one request. It can also evaluate 100 items when the first
one matches. Choose a smaller limit to reduce that extra work. With a filter
and no explicit limit, `take(1)` starts with one item and doubles the request
size on subsequent pages up to 100. Larger result counts always allow at
least the number of matches still needed when no page limit is set.

For manual pagination, `paged(n, lastKey)` makes one request with its own
explicit limit. The `limit()` and `take()` settings only apply to `list()`.
For a segmented scan, resume each page with the same segment number and total
segment count, using that segment's own continuation key.

```groovy
dynamo.scan('users')
	.filter(match('status', 'active'))
	.limit(10)
	.take(25)
	.list()
```

## Filtering

Basic filters:

```groovy
match('status', 'active')
greater('score', 90)
less('createdAt', cutoff)
between('price', 10, 100)
contains('tags', 'premium')
beginsWith('email', 'ada')
defined('email')
```

Composed filters:

```groovy
every(
  match('department', 'Engineering'),
  any(
    greater('score', 90),
    contains('skills', 'DynamoDB')
  ),
  defined('email')
)
```

Nested fields use dot notation:

```groovy
match('profile.department', 'Engineering')
greater('subscription.usage.apiCalls', 1000)
```

Literal dots can be escaped:

```groovy
match('api\\.v2.status', 'ok')
```

Filters, projections and mapper updates share the same path rules.
For example, `rows[0].value` addresses the first list element, while
`rows.0.value` addresses a map field named `0`. Impress assigns distinct
placeholders to colliding names and values within each request. When
writing a custom filter, supply every placeholder it references.

## Key Conditions

Table and index keys are top-level attributes. In `KeyFilter`, pass the
literal name, for example `KeyFilter.of("customer.id", "one", "event.id", "two")`.
The same applies to a sort-key range such as `greater("event.id", "two")`
used in a key condition. A general document filter still treats a dot as
a path separator. Use `undefined("customer\\.id")` to test absence of the
literal key in a plain transaction check.

Exact partition key:

```groovy
KeyFilter.of('userId', 'user-1')
```

Exact composite key:

```groovy
KeyFilter.of('userId', 'user-1', 'createdAt', 1700000000L)
```

Sort-key range:

```groovy
KeyFilter recent = KeyFilter
  .partition('userId', 'user-1')
  .sort(greater('createdAt', 1700000000L))
  .build()
```

## Projection

Projection reduces the fields returned by DynamoDB:

```groovy
dynamo.getItem('users', KeyFilter.of('id', 'user-1'))
  .fields('id', 'name', 'profile.department')
  .get()
```

Projection works on get, query, and scan builders.

## Updates

An empty update raises `IllegalArgumentException` before Impress submits a
write. Removing attributes alone requires an existing item. If the item
is missing, `removeAttributes` and removal-only `updateItem` calls raise
`ConditionalCheckFailedException`. A removal-only action in a transaction
cancels the transaction. An update that also sets values can still create
an item when its conditions allow creation.

Save an item:

```groovy
dynamo.putItem('users', user)
```

Update selected fields:

```groovy
def update = new DynamoMapper()
  .with('id', 'user-1')
  .with('name', 'Ada')
  .with('profile.settings.notifications', false)

dynamo.updateItem('users', update)
```

Remove fields:

```groovy
def update = new DynamoMapper()
  .with('id', 'user-1')
  .remove('obsoleteField', 'profile.oldSetting')

dynamo.updateItem('users', update)
```

## Automatic Key Extraction

For update, delete, and refresh workflows, Impress can inspect the table schema
and extract key attributes from a storable item:

```groovy
def user = new DynamoMap(id: 'user-1', name: 'Ada')

dynamo.updateItem('users', user.tap { name = 'Ada Lovelace' })
dynamo.refreshItem('users', user)
dynamo.deleteItem('users', user)
```

The same applies to a `DynamoMapper` passed to `updateItem`:

```groovy
def update = new DynamoMapper()
  .with('id', 'user-1')
  .with('name', 'Ada Lovelace')

dynamo.updateItem('users', update)
```

Use explicit `FieldType.PARTITION_KEY` and `FieldType.SORT_KEY` only when you
need a standalone mapper to expose `mapper.key()` before a `DynamoDb` operation
has a table name available.

## Deleting Items

Use an exact key for a single read, deletion, attribute removal or
transactional update. A range such as `greater("createdAt", cutoff)`
belongs in a query or a query-based `deleteItems`. Point operations
reject a range before sending a request. For compatibility, `toMap()`
on a range still contains only its partition key.

`deleteItems` selects primary keys before it starts deleting. Every
transaction of up to 25 deletions checks the selection conditions again,
including any index predicate and filter. If a selected row disappears
or stops matching, the service cancels the group and the exception
propagates. Earlier groups remain committed. After a conflict, read the
current state before deciding whether to repeat the operation.

An edit that still satisfies the predicate remains eligible for deletion.
Include a revision in the condition when the exact revision matters.
`deleteItem` by itself uses only the key. Use a conditional transaction
for a guarded single deletion.

Dropping a missing table is harmless. `dropTable` propagates other failures.

## Optimistic Locking

Use `withVersion("revision", revision, versioned)` in a portable
`Storable` to mark the current revision. `Dynable` uses the field `v`.
For a versioned write DynamoDB checks the previous revision and increments
the root revision once. The original object keeps its old value. Read the
saved item before updating it again.

Initialize new items with revision zero. Zero allows an absent revision
or an existing zero. A nonzero revision must already exist and match,
including on ordinary `putItem`, `putItems` and `updateItem` calls.
Passing a null revision to `withVersion` with versioning enabled raises
`IllegalArgumentException`. A mapper can refresh the value of its marked
revision. Marking a different revision field on the same mapper raises
`IllegalArgumentException` and keeps the original marker.

Include `v` when projecting a `Dynable` for a versioned edit. If a
projection or index query returns no revision, the object is readable
but a versioned write rejects its unknown revision. Reload it from the
base table before editing. A full base-table read of a legacy item
without `v` still starts at zero.

Nested versions are data inside the root item. They do not create extra
conditions or increments. Use `withItem(key, item, versioned)` and
`withItems(key, versioned, items)` to propagate the same flag at every
level. The object collection helpers preserve iteration order, skip null
elements and omit an empty collection. An explicit empty list in a
`DynamoMap` is stored as an empty list.

When `versioned` is false, `withVersion` writes the supplied number as an
ordinary field. A prebuilt mapper is different. Calling `storer(false)`
omits the version it has already marked. See also
[transaction conditions](#conditions-and-versions).

## Pagination

Automatic pagination:

```groovy
List<DynamoMap> all = dynamo.query('orders', KeyFilter.of('customerId', 'c1'))
  .list()
```

Manual pagination:

```groovy
Map<String, AttributeValue> lastKey = null

do {
  PagedResult<DynamoMap> page = dynamo.scan('orders')
    .paged(100, lastKey)

  process(page.items)
  lastKey = page.last
} while (lastKey)
```

## Atomic Transactions

`DynamoDb.transaction()` groups writes across tables into one indivisible
DynamoDB request. No writes are sent until `commit()`.

```groovy
import it.grational.storage.dynamodb.*

// Both tables exist. Use a unique operationId for each logical transaction.
def tx = dynamo.transaction(operationId)
	.update('budgets', KeyFilter.of('id', 'budget-1'),
		new DynamoMapper().with('amount', 90), DynamoFilter.match('amount', 100))
	.put('journal', new DynamoMap([id: 'entry-1', amount: 10]),
		new DynamoFilter('attribute_not_exists(#id)', ['#id': 'id'], [:]))
tx.commit()
```

Suppose the budget is 100 and the journal entry already exists. The budget
condition passes, but the journal condition fails. DynamoDB cancels the entire
transaction, leaving the budget at 100 and the existing entry untouched.

`put` replaces the complete item. `update` changes only the specified
attributes and supports `new DynamoMapper().remove('attribute')`.
`delete(table, key, condition)` adds a conditional deletion to the same request.

This separate Java example updates a budget and deletes a matching entry.
Use a new operation identifier for this transaction.

```java
DynamoMapper changes = new DynamoMapper();
changes.with("amount", 90);
Transaction tx = dynamo.transaction(operationId);
tx.update("budgets", KeyFilter.of("id", "budget-1"),
	changes, DynamoFilter.match("amount", 100));
tx.delete("journal", KeyFilter.of("id", "entry-1"), DynamoFilter.match("amount", 10));
tx.commit();
```

### Condition Checks

Use `check(table, key, condition)` when a write depends on another item that
the transaction must leave untouched. DynamoDB evaluates the condition as a
`ConditionCheck` in the same request as the writes. The check returns no data.
If you also need to change the checked item, put the condition on that write
instead. DynamoDB allows only one action per item in a transaction.

```groovy
// Debit the budget only while its account is active.
dynamo.transaction(operationId)
	.check('accounts', KeyFilter.of('id', 'account-1'), DynamoFilter.match('status', 'ACTIVE'))
	.update('budgets', KeyFilter.of('id', 'budget-1'),
		new DynamoMapper().with('amount', 90), DynamoFilter.match('amount', 100))
	.commit()
```

If the account is not active, DynamoDB cancels the whole transaction. The
`TransactionCanceledException` reports `ConditionalCheckFailed` for the check
and leaves the budget at 100.

`check(table, key, revision)` requires an existing item at the revision you
read. Revision zero accepts either a stored zero or a missing version field
on an existing item. If the item was deleted, the check fails even at zero.
The check never increments the revision. Supply only the version in the mapper.
Extra fields, key assignments and pending removals are rejected at `commit()`.

```groovy
// Price the order only if the price list is still at the version read.
def read = new DynamoMapper().withVersion('v', priceList.v, true)
dynamo.transaction(operationId)
	.check('price_lists', KeyFilter.of('id', 'list-1'), read)
	.put('orders', order)
	.commit()
```

Use `check(table, key, revision, condition)` to require both the revision and
an additional condition. To require an absent item explicitly, use a plain
check on the partition key, such as `check('orders', key, DynamoFilter.undefined('id'))`
when the partition key is `id`.

The same methods are available from Java.

```java
DynamoMapper read = new DynamoMapper().withVersion("v", priceListVersion, true);
DynamoMapper changes = new DynamoMapper().with("amount", 90);
Transaction tx = dynamo.transaction(operationId);
tx.check("accounts", KeyFilter.of("id", "account-1"), DynamoFilter.match("status", "ACTIVE"));
tx.check("price_lists", KeyFilter.of("id", "list-1"), read);
tx.update("budgets", KeyFilter.of("id", "budget-1"), changes, DynamoFilter.match("amount", 100));
tx.commit();
```

### Where Atomicity Comes From

`Transaction` converts the actions to `TransactWriteItem` objects and sends one
`DynamoDbClient.transactWriteItems(request)` call. DynamoDB guarantees that all
actions succeed or none do. DynamoDB manages the preparation and commit
of the transaction internally.

`putItems` splits input into transactions of at most 25 items. Each batch
is atomic, but a later failure does not undo previous batches. Separate
`putItems` calls across tables are also separate transactions. Use one
`Transaction` when all writes must succeed together.

### Conditions And Versions

`put(table, item)` defaults to versioning. For an item whose mapper marks a
version field, the stored version is incremented and the old version is checked
in the same atomic request. A positive version must exist and match. Version
zero allows an absent version field or a matching zero. A stale version cancels
the whole transaction. Objects without a marked version field have no automatic
version condition.

`put(table, item, condition)` uses only the supplied condition and preserves the
mapped values without automatic version increment. `put(table, item, false)`
also disables automatic version handling. Versioned domain objects are not
updated in memory on commit. Reload persisted state before a new logical edit.

For `update(table, key, changes, condition)`, a revision marked in `changes`
adds a second requirement. Both the explicit condition and the revision
check must succeed. The update advances the revision once. The mapper and
the supplied filter retain their original values.

### Failures And Safe Replay

The first `commit()` builds a request from the current item values and freezes
its content, conditions and token before calling DynamoDB. Later changes to
the source objects do not affect that request. Adding actions after submission
throws `IllegalStateException`, even if the network call failed.

- A confirmed `TransactionCanceledException` means that request did not commit.
  Inspect `cancellationReasons()` to diagnose conditions or other failures.
- A connection failure or timeout can leave the outcome unknown. The service
  might have committed before the response was lost. Exceptions propagate to the
  caller. Impress does not automatically reconcile the result.
- Calling `commit()` again on the same instance sends the exact frozen request
  with the same token. DynamoDB's idempotency guarantee prevents a successful
  request from being applied twice for ten minutes after it completes.
  Idempotency means repeated application has the same effect as one application.
- Impress rejects further submissions nine minutes after the first submission
  attempt, conservatively before token expiry. Reconcile persisted state if that
  window expires. Rebuilding an uncertain write with a new token risks
  applying it twice.

A token must contain 1 to 36 characters. Omitting it generates a random token
for that instance. The frozen request and timer live only in memory. The class
does not provide durable recovery across process restarts. Reusing a token with
changed request parameters within the service window is rejected by DynamoDB.
An empty transaction commits without a network request.

### Limits And Read Visibility

- Impress rejects more than 100 actions without splitting the transaction.
  Condition checks count as actions.
- At most 4 megabytes of aggregate item data, validated by DynamoDB, plus its
  other item and expression limits.
- Tables must be in the same Amazon Web Services (AWS) account and Region.
- Two actions cannot target the same item in the same transaction.
- External side effects fall outside the transaction.

A successful commit does not turn ordinary reads into a snapshot of all items.
Use `dynamo.getItem(table, key).consistent().get()` for a strongly consistent
individual read. Separate reads can still straddle another concurrent commit.
A transactional multi-item snapshot requires DynamoDB `TransactGetItems`, which
this feature does not expose. Secondary indexes and cross-Region replicas can
lag behind the committed base-table writes.

See the [DynamoDB transaction contract](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html)
and [write request constraints](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html).

### Verification

`TransactionUSpec` checks request freezing, replay after a connection error,
conditions, and rejection of more than 100 actions. `TransactionICSpec` checks
against DynamoDB Local that a failed condition leaves both tables unchanged,
that a deleted item fails a revision check even at zero, that successful
replay does not reapply conditions, and that an oversized request writes nothing.
