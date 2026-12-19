package it.grational.storage.dynamodb

// imports {{{
import java.lang.reflect.Modifier
import java.lang.reflect.ParameterizedType
import java.lang.reflect.Type
import groovy.util.logging.Slf4j
import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import groovy.transform.TypeChecked
import groovy.transform.TypeCheckingMode
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.*
import software.amazon.awssdk.services.dynamodb.paginators.ScanIterable
// local
import it.grational.storage.Storable
// }}}

@Slf4j
@CompileStatic
class DynamoDb implements AutoCloseable, DynamicReads<DynamoMap> {
	// fields {{{
	private final DynamoDbClient client
	private final boolean ownsClient
	private final static Integer maxTransactions = 25
	private static final int MAX_FILTER_READ_AHEAD = 100
	private static final boolean supportsRecords = Class.getMethods().any { it.name == 'isRecord' }
	// }}}

	DynamoDb(DynamoDbClient client) { // {{{
		this.client = client
		this.ownsClient = false
	} // }}}

	DynamoDb() { // {{{
		this.client = DynamoDbClient.builder().build()
		this.ownsClient = true
	} // }}}

	@Override
	void close() {
		if (ownsClient)
			client.close()
	}

	Transaction transaction(String token = UUID.randomUUID().toString()) {
		new Transaction(client, token)
	}

	void putItem (
		String table,
		Storable storable,
		boolean versioned = true
	) { // {{{
		def put = TransactionItems.preparePut(table, storable, versioned)
		def request = PutItemRequest.builder().tableName(table).item(put.item())
		if (put.conditionExpression()) {
			request.conditionExpression(put.conditionExpression())
				.expressionAttributeNames(put.expressionAttributeNames())
				.expressionAttributeValues(put.expressionAttributeValues())
		}
		try {
			client.putItem(request.build())
		} catch (ConditionalCheckFailedException failure) {
			throw canceledPut('ConditionalCheckFailed', failure)
		} catch (TransactionConflictException failure) {
			throw canceledPut('TransactionConflict', failure)
		}
	} // }}}

	// Preserve the cancellation reason exposed by the former single-item transaction.
	private static TransactionCanceledException canceledPut(String code, DynamoDbException failure) {
		def reason = CancellationReason.builder().code(code).message(failure.message).build()
		return (TransactionCanceledException) TransactionCanceledException.builder()
			.message(code + ': ' + failure.message).cancellationReasons(reason)
			.statusCode(failure.statusCode()).requestId(failure.requestId())
			.awsErrorDetails(failure.awsErrorDetails()).cause(failure).build()
	}

	void putItems (
		String table,
		List<? extends Storable> storables,
		boolean versioned = true
	) { // {{{
		List<TransactWriteItem> puts = storables.collect { Storable item ->
			TransactionItems.put(table, item, versioned)
		}
		puts.collate(maxTransactions).each { List<TransactWriteItem> batch ->
			writeBatch(batch)
		}
	} // }}}

	private void writeBatch(List<TransactWriteItem> items) {
		client.transactWriteItems(TransactWriteItemsRequest.builder().transactItems(items).build())
	}

	/**
	 * Updates an item by extracting key attributes from a Storable object
	 *
	 * @param table The table name
	 * @param item The Storable object containing both key and update data (keys will be auto-extracted)
	 * @param versioned Whether to use versioning
	 * @return UpdateItemResponse from DynamoDB
	 */
	UpdateItemResponse updateItem (
		String table,
		Storable item,
		boolean versioned = true
	) { // {{{
		DynamoMapper mapper = item.impress (
			new DynamoMapper(),
			versioned
		) as DynamoMapper

		return applyUpdate(table, mapper, item instanceof DynamoMap)
	} // }}}

	UpdateItemResponse updateItem(String table, DynamoMapper mapper) {
		return applyUpdate(table, mapper, false)
	}

	private UpdateItemResponse applyUpdate(String table, DynamoMapper mapper, boolean literal) {
		if (!mapper.hasKey())
			markKeys(table, mapper)
		return writeChanges(table, mapper.key(), mapper, literal)
	}

	UpdateItemResponse removeAttributes(String table, KeyFilter key, String... attributeNames) {
		def mapper = new DynamoMapper()
		mapper.remove(attributeNames)
		return writeChanges(table, key.exactKey(), mapper, false)
	}

	private UpdateItemResponse writeChanges (
		String table, Map<String, AttributeValue> key, DynamoMapper mapper, boolean literal
	) {
		def bindings = new ExpressionBindings()
		def request = UpdateItemRequest.builder().tableName(table).key(key)
		def guard = mapper.updateGuard(key)
		if (guard != null)
			request.conditionExpression(bindings.bind(guard))
		request.updateExpression(mapper.renderUpdate(bindings, true, literal))
		if (bindings.names)
			request.expressionAttributeNames(bindings.names)
		if (bindings.values)
			request.expressionAttributeValues(bindings.values)
		return client.updateItem(request.build())
	}

	GetItemBuilder<DynamoMap> getItem(String table, KeyFilter key) {
		return getItem(table, key, DynamoMap.class)
	}

	<T extends Storable> GetItemBuilder<T> getItem(String table, KeyFilter key, Class<T> type) {
		return new GetItemBuilder<T>(this, table, key, type)
	}

	@Override
	DynamoMap getItem(String table, KeyFilter key, List<String> fields) {
		return getItem(table, key, fields, DynamoMap.class)
	}

	<T extends Storable> T getItem (
		String table,
		KeyFilter key,
		List<String> fields,
		Class<T> type,
		boolean consistent = false
	) { // {{{
		def getItemRequestBuilder = GetItemRequest
			.builder()
			.tableName(table)
			.key(key.exactKey())
			.consistentRead(consistent)

		if ( fields ) {
			def bindings = new ExpressionBindings()
			getItemRequestBuilder.projectionExpression(bindings.projection(fields))
				.expressionAttributeNames(bindings.names)
		}

		def getItemRequest = getItemRequestBuilder.build()
		def response = client.getItem(getItemRequest)

		if (!response.hasItem())
			return null

		Map<String, AttributeValue> item = response.item()
		Map<String, Object> builder = new DynamoMapper(item).builder()
		return instantiate(type, builder, !!fields)
	} // }}}

	private <T> T instantiate(Class<T> type, Map<String, Object> data, boolean partial = false) {
		// A declared map constructor owns reconstruction. Groovy's implicit
		// property assignment would leave typed list elements as raw maps.
		boolean acceptsMap = type == DynamoMap || type.declaredConstructors.any {
			it.parameterCount == 1 && Map.isAssignableFrom(it.parameterTypes[0]) &&
				it.parameterTypes[0].isInstance(data) && !canonicalMapConstructor(type, it.parameterTypes[0])
		}
		T instance = acceptsMap ? type.newInstance(data) : instantiateFallback(type, data)

		if (instance instanceof Dynable) {
			// A projection may hide a stored revision. Only a full legacy read can default to zero.
			(instance as Dynable).loadVersion(partial && !data.containsKey('v') ? [v: null] : data)
		}

		return instance
	}

	@TypeChecked(TypeCheckingMode.SKIP)
	private static boolean canonicalMapConstructor(Class type, Class parameter) {
		return supportsRecords && type.isRecord() && type.recordComponents.length == 1 &&
			type.recordComponents[0].type == parameter
	}

	@TypeChecked(TypeCheckingMode.SKIP)
	private <T> T instantiateFallback(Class<T> type, Map<String, Object> data) {
		if (supportsRecords && type.isRecord()) {
			def components = type.recordComponents
			def constructor = type.getDeclaredConstructor (
				components.collect { it.type } as Class[]
			)
			def args = components.collect {
				convertValue(data[it.name], it.type, it.genericType, it.name)
			}
			return (T) constructor.newInstance(args.toArray())
		}

		T instance = type.getDeclaredConstructor().newInstance()
		def setters = java.beans.Introspector
			.getBeanInfo(type)
			.propertyDescriptors
			.findAll { it.writeMethod }
			.collectEntries { [ (it.name): it ] }

		data.each { String name, Object value ->
			def descriptor = setters[name]
			if ( descriptor ) {
				descriptor.writeMethod.invoke (
					instance,
					convertValue(value, descriptor.propertyType, descriptor.writeMethod.genericParameterTypes[0], name)
				)
			} else if ( instance.hasProperty(name) ) {
				instance.setProperty(name, value)
			}
		}
		return instance
	}

	@TypeChecked(TypeCheckingMode.SKIP)
	private Object convertValue (
		Object value,
		Class target,
		Type declared,
		String field
	) {
		if (value == null)
			return target.isPrimitive() ? primitiveDefault(target) : null

		if (value instanceof Map && concreteStorable(target))
			return instantiate(target, value)

		if (declared instanceof ParameterizedType) {
			Type[] types = declared.actualTypeArguments
			if (value instanceof Map && Map.isAssignableFrom(target) && types.length == 2) {
				if (types[0] instanceof Class && !types[0].isAssignableFrom(String))
					throw new IllegalArgumentException("Field $field requires string map keys")
				if (types[1] == Object)
					return value
				return value.collectEntries { key, entry ->
					[key, convertElement(entry, types[1], "${field}.${key}")]
				}
			}
			if (value instanceof Collection && Iterable.isAssignableFrom(target)) {
				def items = value.collect { convertElement(it, types[0], field) }
				return Set.isAssignableFrom(target) ? new LinkedHashSet(items) : items
			}
		}

		Class wrapped = wrapPrimitive(target)
		if (wrapped.isInstance(value))
			return value

		if (Number.isAssignableFrom(wrapped) && value instanceof Number)
			return convertNumber(value as Number, wrapped, field)

		if (wrapped == String)
			return value.toString()

		if (wrapped == Boolean && value instanceof Boolean)
			return value

		if (wrapped.isEnum() && value instanceof String)
			return Enum.valueOf(wrapped, value as String)

		return value
	}

	private Object convertElement(Object value, Type declared, String field) {
		Type raw = declared instanceof ParameterizedType ? declared.rawType : declared
		return raw instanceof Class ? convertValue(value, (Class) raw, declared, field) : value
	}

	private static boolean concreteStorable(Class type) {
		return Storable.isAssignableFrom(type) && !Modifier.isAbstract(type.modifiers)
	}

	private static Object convertNumber(Number value, Class target, String field) {
		BigDecimal decimal = new BigDecimal(value.toString())
		try {
			switch (target) {
				case Byte: return decimal.byteValueExact()
				case Short: return decimal.shortValueExact()
				case Integer: return decimal.intValueExact()
				case Long: return decimal.longValueExact()
				case BigInteger: return decimal.toBigIntegerExact()
				case BigDecimal: return decimal
				case Float: return finiteValue(decimal.floatValue(), decimal)
				case Double: return finiteValue(decimal.doubleValue(), decimal)
				default: return value
			}
		} catch (ArithmeticException error) {
			throw new IllegalArgumentException("Field $field cannot be represented as ${target.simpleName}", error)
		}
	}

	private static Number finiteValue(Number converted, BigDecimal original) {
		double value = converted.doubleValue()
		if (!Double.isFinite(value) || (value == 0d && original.signum() != 0))
			throw new ArithmeticException('Floating-point value out of range')
		return converted
	}

	private Class wrapPrimitive(Class type) {
		if (!type.isPrimitive())
			return type

		switch (type) {
			case Boolean.TYPE:
				return Boolean
			case Byte.TYPE:
				return Byte
			case Short.TYPE:
				return Short
			case Integer.TYPE:
				return Integer
			case Long.TYPE:
				return Long
			case Float.TYPE:
				return Float
			case Double.TYPE:
				return Double
			case Character.TYPE:
				return Character
			default:
				return type
		}
	}

	private Object primitiveDefault(Class type) {
		switch (type) {
			case Boolean.TYPE:
				return false
			case Byte.TYPE:
				return (byte) 0
			case Short.TYPE:
				return (short) 0
			case Integer.TYPE:
				return 0
			case Long.TYPE:
				return 0L
			case Float.TYPE:
				return 0F
			case Double.TYPE:
				return 0D
			case Character.TYPE:
				return (char) 0
			default:
				return null
		}
	}

	@Override
	DynamoMap refreshItem(String table, Storable item) {
		return refreshItem(table, item, null, DynamoMap.class)
	}

	@Override
	DynamoMap refreshItem(String table, Storable item, List<String> fields) {
		return refreshItem(table, item, fields, DynamoMap.class)
	}

	<T extends Storable> T refreshItem(String table, Storable item, List<String> fields, Class<T> type) {
		return getItem(table, KeyFilter.of(extractKey(table, item)), fields, type)
	}

	QueryBuilder<DynamoMap> query(String table, KeyFilter key) {
		return query(table, key, DynamoMap.class)
	}

	<T extends Storable> QueryBuilder<T> query(String table, KeyFilter key, Class<T> type) {
		return new QueryBuilder<T>(this, table, key, type)
	}

	QueryBuilder<DynamoMap> query(String table, String index, KeyFilter key) {
		return query(table, index, key, DynamoMap.class)
	}

	<T extends Storable> QueryBuilder<T> query(String table, String index, KeyFilter key, Class<T> type) {
		return new QueryBuilder<T>(this, table, index, key, type)
	}

	ScanBuilder<DynamoMap> scan(String table) {
		return scan(table, DynamoMap.class)
	}

	<T extends Storable> ScanBuilder<T> scan(String table, Class<T> type) {
		return new ScanBuilder<T>(this, table, type)
	}

	private static <T> List<T> collectPages (
		Integer limit,
		Integer takeResults,
		boolean filtered,
		Closure<PagedResult<T>> fetch
	) {
		if (takeResults != null && takeResults <= 0)
			return []

		List<T> results = []
		Map<String, AttributeValue> last = [:]
		int readAhead = 0
		do {
			int remaining = takeResults == null ? Integer.MAX_VALUE : takeResults - results.size()
			int pageSize = limit ?: 0
			if (takeResults != null && !filtered) {
				pageSize = pageSize > 0 ? Math.min(pageSize, remaining) : remaining
			} else if (takeResults != null && pageSize <= 0) {
				// Filters run after evaluation. Widen subsequent reads when no limit was given.
				pageSize = Math.max(remaining, readAhead)
				readAhead = (int) Math.min(MAX_FILTER_READ_AHEAD, 2L * pageSize)
			}

			PagedResult<T> page = fetch.call(pageSize, last, remaining)
			results.addAll(page.items)
			// A filter can empty a page while its cursor still points to the next one.
			last = page.last
		} while (last && (takeResults == null || results.size() < takeResults))

		return results
	}

	private <T> PagedResult<T> mappedPage (
		List<Map<String, AttributeValue>> items, Map<String, AttributeValue> last,
		Class<T> type, boolean partial, int remaining
	) {
		// Avoid converting surplus matches (including invalid data outside the requested slice).
		List<T> results = items.subList(0, Math.min(items.size(), remaining)).collect { item ->
			instantiate(type, new DynamoMapper(item).builder(), partial)
		}
		return new PagedResult<T>(results, last)
	}

	@PackageScope
	<T extends Storable> List<T> queryPages (
		String table,
		String index,
		KeyFilter key,
		DynamoFilter filter,
		List<String> fields,
		Class<T> type,
		boolean forward,
		Integer limit,
		Integer takeResults
	) {
		return collectPages(limit, takeResults, filter != null) { int pageSize, Map<String, AttributeValue> last, int remaining ->
			def request = queryRequest(table, index, key, filter, fields, pageSize, last, forward)
			queryPage(request, type, remaining)
		}
	}

	List<DynamoMap> queryAll (
		String table,
		String index = null,
		KeyFilter key,
		DynamoFilter filter = null,
		List<String> fields = []
	) {
		return queryAll(table, index, key, filter, fields, DynamoMap.class, true)
	}

	<T extends Storable> List<T> queryAll (
		String table,
		String index,
		KeyFilter key,
		DynamoFilter filter,
		List<String> fields,
		Class<T> type,
		boolean forward = true
	) { // {{{
		return queryPages(table, index, key, filter, fields, type, forward, null, null)
	} // }}}

	List<DynamoMap> queryWithTake (
		String table,
		String index = null,
		KeyFilter key,
		DynamoFilter filter = null,
		List<String> fields = [],
		Integer size
	) {
		return queryWithTake(table, index, key, filter, fields, DynamoMap.class, true, size)
	}

	<T extends Storable> List<T> queryWithTake (
		String table,
		String index,
		KeyFilter key,
		DynamoFilter filter,
		List<String> fields,
		Class<T> type,
		boolean forward = true,
		Integer size
	) { // {{{
		return queryPages(table, index, key, filter, fields, type, forward, null, size ?: 0)
	} // }}}

	<T extends Storable> PagedResult<T> query (
		String table,
		String index,
		KeyFilter key,
		DynamoFilter filter,
		List<String> fields,
		Class<T> type,
		int limit,
		Map<String, AttributeValue> last,
		boolean forward
	) { // {{{
		def request = queryRequest(table, index, key, filter, fields, limit, last, forward)
		return queryPage(request, type, Integer.MAX_VALUE)
	} // }}}

	private <T> PagedResult<T> queryPage(QueryRequest request, Class<T> type, int remaining) {
		def response = client.query(request)
		log.debug("Found {} items", response.count())
		return mappedPage(response.items(), response.lastEvaluatedKey(), type,
			request.projectionExpression() || request.indexName(), remaining)
	}

	private QueryRequest queryRequest (
		String table, String index, KeyFilter key, DynamoFilter filter, List<String> fields,
		int limit, Map<String, AttributeValue> last, boolean forward, boolean literal = false
	) {
		def bindings = new ExpressionBindings()
		def request = QueryRequest.builder().tableName(table).scanIndexForward(forward)
			.keyConditionExpression(bindings.bind(key.asFilter()))
		if (index)
			request.indexName(index)
		if (filter)
			request.filterExpression(bindings.bind(filter))
		if (fields)
			request.projectionExpression(bindings.projection(fields, literal))
		if (limit > 0)
			request.limit(limit)
		if (last)
			request.exclusiveStartKey(last)
		return request.expressionAttributeNames(bindings.names).expressionAttributeValues(bindings.values).build()
	}

	DeleteItemResponse deleteItem (
		String table,
		KeyFilter key
	) { // {{{
		def request = DeleteItemRequest.builder()
			.tableName(table)
			.key(key.exactKey())
			.build()

		return client.deleteItem(request)
	} // }}}

	/**
	 * Deletes an item by extracting key attributes from a Storable object
	 *
	 * @param table The table name
	 * @param item The Storable object containing the item data (keys will be auto-extracted)
	 * @return DeleteItemResponse from DynamoDB
	 */
	DeleteItemResponse deleteItem (
		String table,
		Storable item
	) { // {{{
		Map<String, AttributeValue> key = extractKey (
			table,
			item
		)

		def request = DeleteItemRequest.builder()
			.tableName(table)
			.key(key)
			.build()

		return client.deleteItem(request)
	} // }}}

	void createTable (
		String table,
		String partition,
		Map<String, String> indexes = [:]
	) { // {{{
		createTable (
			table,
			partition,
			null, // no sort string key
			indexes,
			BillingOptions.onDemand()
		)
	} // }}}

	void createTable (
		String table,
		String partition,
		BillingOptions billing
	) { // {{{
		createTable (
			table,
			partition,
			null, // no sort string key
			[:] as Map<String, String>,
			billing
		)
	} // }}}

	void createTable (
		String table,
		String partition,
		String sort,
		Map<String, String> indexes = [:]
	) { // {{{
		createTable (
			table,
			partition,
			sort,
			indexes,
			BillingOptions.onDemand()
		)
	} // }}}

	void createTable (
		String table,
		String partition,
		String sort,
		BillingOptions billing
	) { // {{{
		createTable (
			table,
			partition,
			sort,
			[:] as Map<String, String>,
			billing
		)
	} // }}}

	void createTable (
		String table,
		String partition,
		Map<String, String> indexes,
		BillingOptions billing
	) { // {{{
		createTable (
			table,
			partition,
			null, // no sort string key
			indexes,
			billing
		)
	} // }}}

	void createTable (
		String table,
		String partition,
		String sort,
		Map<String, String> indexes,
		BillingOptions billing
	) { // {{{
		createTable (
			table,
			partition,
			sort,
			indexes.collect { String idxName, String idxPart ->
				Index.of(Scalar.of(idxPart), null, idxName)
			} as Index[],
			billing
		)
	} // }}}

	void createTable (
		String table,
		String partition,
		Index[] indexes
	) { // {{{
		createTable (
			table,
			partition,
			null, // no sort string key
			indexes,
			BillingOptions.onDemand()
		)
	} // }}}

	void createTable (
		String table,
		String partition,
		Index[] indexes,
		BillingOptions billing
	) { // {{{
		createTable (
			table,
			partition,
			null, // no sort string key
			indexes,
			billing
		)
	} // }}}

	void createTable (
		String table,
		String partition,
		String sort,
		Index[] indexes
	) { // {{{
		createTable (
			table,
			partition,
			sort,
			indexes,
			BillingOptions.onDemand()
		)
	} // }}}

	void createTable (
		String table,
		String partition,
		String sort,
		Index[] indexes,
		BillingOptions billing
	) { // {{{
		Optional<Scalar> sortKey = sort
			? Optional.of(Scalar.of(sort))
			: Optional.empty()

		createTable (
			table,
			Scalar.of(partition),
			sortKey,
			indexes,
			billing
		)
	} // }}}

	/**
	 * Creates a DynamoDB table with support for secondary indexes using the Keys and Index classes
	 *
	 * This more advanced version of createTable uses the Scalar, Keys, and Index classes
	 * to provide more control over the table creation process, including key types and index naming.
	 *
	 * Example usage:
	 * <pre>
	 * // Create a table with a string partition key and numeric sort key
	 * dynamoDb.createTable(
	 *   "users",
	 *   Scalar.of("userId", ScalarAttributeType.S),
	 *   Optional.of(Scalar.of("createdAt", ScalarAttributeType.N)),
	 *   [
	 *     Index.of("email"),  // Auto-named as "email-index"
	 *     Index.of("status", "createdAt", "custom-index-name")
	 *   ] as Index[]
	 * )
	 * </pre>
	 *
	 * @param table The name of the table to create
	 * @param partition The Scalar representing the partition key
	 * @param sort Optional Scalar for the sort key
	 * @param indexes Array of Index objects defining secondary indexes
	 * @return void
	 */
	void createTable (
		String table,
		Scalar partition,
		Optional<Scalar> sort = Optional.empty(),
		Index[] indexes,
		BillingOptions billing = BillingOptions.onDemand()
	) { // {{{
		try {
			client.describeTable (
				DescribeTableRequest.builder()
				.tableName(table)
				.build()
			)
			log.warn "Table ${table} already exists"
			return
		} catch (ResourceNotFoundException ignored) {}

		def keySchema = [
			KeySchemaElement.builder()
				.attributeName(partition.name)
				.keyType(KeyType.HASH)
				.build()
		]

		def attributeDefinitions = [
			AttributeDefinition.builder()
				.attributeName(partition.name)
				.attributeType(partition.type)
				.build()
		]

		sort.ifPresent { Scalar ssort ->
			keySchema << KeySchemaElement.builder()
				.attributeName(ssort.name)
				.keyType(KeyType.RANGE)
				.build()

			attributeDefinitions << AttributeDefinition.builder()
				.attributeName(ssort.name)
				.attributeType(ssort.type)
				.build()
		}

		def gsiList = indexes.collect { Index idx ->
			idx.attributes().each { Scalar attribute ->
				if ( attributeDefined(attributeDefinitions, attribute) )
					return

				attributeDefinitions << AttributeDefinition.builder()
					.attributeName(attribute.name)
					.attributeType(attribute.type)
					.build()
			}

			def schema = [
				KeySchemaElement.builder()
					.attributeName(idx.partition.name)
					.keyType(KeyType.HASH)
					.build()
			]

			idx.sort.ifPresent { Scalar ssort ->
				schema << KeySchemaElement.builder()
					.attributeName(ssort.name)
					.keyType(KeyType.RANGE)
					.build()
			}

			def indexBuilder = GlobalSecondaryIndex.builder()
				.indexName(idx.name)
				.keySchema(schema)
				.projection(
					Projection.builder()
					.projectionType(
						ProjectionType.ALL
					).build()
				)

			billing.applyTo(indexBuilder)

			indexBuilder.build()
		}

		def builder = CreateTableRequest
			.builder()
			.tableName(table)
			.keySchema(keySchema)
			.attributeDefinitions (
				attributeDefinitions
			)

		billing.applyTo(builder)

		if (gsiList)
			builder.globalSecondaryIndexes(gsiList)

		client.createTable(builder.build())

		client.waiter().waitUntilTableExists (
			DescribeTableRequest
				.builder()
				.tableName(table)
				.build()
		)

		log.info "Table ${table} successfully created"
	} // }}}

	private boolean attributeDefined ( // {{{
		List<AttributeDefinition> definitions,
		Scalar attribute
	) {
		definitions.any { it.attributeName() == attribute.name }
	} // }}}

	void dropTable(String table) { // {{{
		try {
			client.deleteTable (
				DeleteTableRequest.builder()
				.tableName(table)
				.build()
			)
			log.info "Table deleted: ${table}"
		} catch (ResourceNotFoundException ignored) {
			log.debug('Table {} already absent', table)
		}
	} // }}}

	int deleteItems(String table, KeyFilter key, DynamoFilter filter = null) {
		return deleteItems(table, null, key, filter)
	}

	int deleteItems(String table, String index, KeyFilter key, DynamoFilter filter = null) {
		filter = filter?.snapshot()
		List<String> fields = tableKeySchema(table)*.attributeName()
		def request = queryRequest(table, index, key, filter, fields, 0, null, true, true)
		List<Map<String, AttributeValue>> keys = []
		client.queryPaginator(request).forEach { QueryResponse page -> keys.addAll(page.items()) }
		// An index key can change without changing the table's primary key.
		DynamoFilter guard = key.asFilter()
		return batchDelete(table, keys, filter ? guard.and(filter) : guard)
	}

	int deleteItems(String table, DynamoFilter filter = null) {
		filter = filter?.snapshot()
		List<String> fields = tableKeySchema(table)*.attributeName()
		def request = scanRequest(table, filter, fields, null, null, null, null, true)
		List<Map<String, AttributeValue>> keys = []
		client.scanPaginator(request).forEach { ScanResponse page -> keys.addAll(page.items()) }
		def exists = DynamoFilter.itemExists(fields.first())
		return batchDelete(table, keys, filter ? exists.and(filter) : exists)
	}

	/** Finish selecting keys before deleting. Each batch rechecks membership atomically. */
	private int batchDelete(String table, List<Map<String, AttributeValue>> keys, DynamoFilter guard) {
		keys.collate(maxTransactions).each { List<Map<String, AttributeValue>> batch ->
			writeBatch(batch.collect { Map<String, AttributeValue> key ->
				TransactionItems.delete(table, KeyFilter.of(key), guard)
			})
		}
		return keys.size()
	}

	/**
	 * Gets the key schema for a table
	 *
	 * @param table The table name
	 * @return The list of key schema elements
	 */
	private List<KeySchemaElement> tableKeySchema(String table) { // {{{
		try {
			DescribeTableResponse tableInfo = client.describeTable (
				DescribeTableRequest.builder()
					.tableName(table)
					.build()
			)
			return tableInfo.table().keySchema()
		} catch (Exception e) {
			log.error("Error getting table key schema for {}: {}", table, e.message)
			throw e
		}
	} // }}}

	/**
	 * Extracts the key attributes from a DynamoDB item
	 *
	 * @param table The table name to identify the key schema
	 * @param item The full item map
	 * @return A map containing only the key attributes
	 */
	Map<String, AttributeValue> extractKey (
		String table,
		Map<String, AttributeValue> item
	) { // {{{
		List<KeySchemaElement> keySchema = tableKeySchema(table)

		// Extract key attributes based on the key schema
		Map<String, AttributeValue> key = [:]

		keySchema.each { KeySchemaElement element ->
			String keyName = element.attributeName()
			if (item.containsKey(keyName)) {
				key[keyName] = item[keyName]
			} else {
				throw new IllegalStateException (
					"Key attribute ${keyName} not found in item"
				)
			}
		}

		return key
	} // }}}

	/**
	 * Extracts key attributes from a Storable object
	 *
	 * @param table The table name to identify the key schema
	 * @param storable The storable object
	 * @return A map containing only the key attributes
	 */
	Map<String, AttributeValue> extractKey (
		String table,
		Storable storable,
		boolean versioned = false
	) { // {{{
		return extractKey (
			table,
			storable.impress (
				new DynamoMapper(),
				versioned
			).storer(versioned)
		)
	} // }}}

	/**
	 * Extracts key attributes from a DynamoMapper object
	 *
	 * @param table The table name to identify the key schema
	 * @param mapper The DynamoMapper object containing the full item
	 * @return A map containing only the key attributes
	 */
	void markKeys(String table, DynamoMapper mapper) { // {{{
		tableKeySchema(table)
		.each { KeySchemaElement element ->
			mapper.markAsKey(element)
		}
	} // }}}

	private ScanRequest scanRequest (
		String table,
		DynamoFilter filter,
		List<String> projection,
		Integer limit,
		Map<String, AttributeValue> last,
		Integer segment,
		Integer totalSegments,
		boolean literal = false
	) {
		def scanBuilder = ScanRequest.builder().tableName(table)
		def bindings = new ExpressionBindings()
		if (filter)
			scanBuilder.filterExpression(bindings.bind(filter))
		if (projection)
			scanBuilder.projectionExpression(bindings.projection(projection, literal))
		if (bindings.names)
			scanBuilder.expressionAttributeNames(bindings.names)
		if (bindings.values)
			scanBuilder.expressionAttributeValues(bindings.values)

		if (limit != null && limit > 0)
			scanBuilder.limit(limit)
		if (last)
			scanBuilder.exclusiveStartKey(last)
		if (segment != null && totalSegments != null)
			scanBuilder.segment(segment).totalSegments(totalSegments)

		return scanBuilder.build()
	}

	<T extends Storable> PagedResult<T> scan (
		String table,
		DynamoFilter filter,
		List<String> projection,
		Class<T> type,
		int limit,
		Map<String, AttributeValue> last
	) {
		return scan(table, filter, projection, type, limit, last, null, null)
	}

	<T extends Storable> PagedResult<T> scan (
		String table,
		DynamoFilter filter,
		List<String> projection,
		Class<T> type,
		int limit,
		Map<String, AttributeValue> last,
		Integer segment,
		Integer totalSegments
	) { // {{{
		def request = scanRequest(table, filter, projection, limit, last, segment, totalSegments)
		return scanPage(request, type, Integer.MAX_VALUE)
	} // }}}

	private <T> PagedResult<T> scanPage(ScanRequest request, Class<T> type, int remaining) {
		def response = client.scan(request)
		log.debug("Found {} items", response.count())
		return mappedPage(response.items(), response.lastEvaluatedKey(), type,
			!!request.projectionExpression(), remaining)
	}

	/**
	 * Helper method to retrieve all results by automatically handling pagination
	 */
	List<DynamoMap> scanAll (
		String table,
		DynamoFilter filter = null
	) {
		return scanAll(table, filter, DynamoMap.class)
	}

	<T extends Storable> List<T> scanAll (
		String table,
		DynamoFilter filter,
		Class<T> type,
		Integer limit = null,
		Integer segment = null,
		Integer totalSegments = null,
		List<String> projection = null
	) { // {{{
		def request = scanRequest(table, filter, projection, limit, null, segment, totalSegments)

		def result = []
		ScanIterable scanResponses = client.scanPaginator(request)

		scanResponses.forEach { response ->
			log.debug("Found {} items in scan page", response.count())
			response.items().each { item ->
				Map<String, Object> builder = new DynamoMapper(item).builder()
				result << instantiate(type, builder, !!projection)
			}
		}

		log.debug("Total items found in scan: {}", result.size())
		return result
	} // }}}

	List<DynamoMap> scanAllWithTake (
		String table,
		DynamoFilter filter = null,
		Integer size
	) {
		return scanAllWithTake(table, filter, DynamoMap.class, null, null, null, null, size)
	}

	<T extends Storable> List<T> scanAllWithTake (
		String table,
		DynamoFilter filter,
		Class<T> type,
		Integer limit = null,
		Integer segment = null,
		Integer totalSegments = null,
		List<String> projection = null,
		Integer takeResults
	) { // {{{
		return collectPages(limit, takeResults ?: 0, filter != null) { int pageSize, Map<String, AttributeValue> last, int remaining ->
			def request = scanRequest(table, filter, projection, pageSize, last, segment, totalSegments)
			scanPage(request, type, remaining)
		}
	} // }}}

}
// Keep the erased Storable return descriptors for clients compiled against 2.0.0.
@PackageScope
interface DynamicReads<T extends Storable> {
	T getItem(String table, KeyFilter key, List<String> fields)
	T refreshItem(String table, Storable item)
	T refreshItem(String table, Storable item, List<String> fields)
}
// vim: fdm=marker
