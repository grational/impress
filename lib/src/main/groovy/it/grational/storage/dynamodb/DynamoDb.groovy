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
import software.amazon.awssdk.services.dynamodb.DynamoDbClientBuilder
import software.amazon.awssdk.services.dynamodb.model.*
import software.amazon.awssdk.services.dynamodb.paginators.ScanIterable
import static software.amazon.awssdk.services.dynamodb.model.AttributeValue.*
// local
import it.grational.storage.Storable
// }}}

@Slf4j
@CompileStatic
class DynamoDb {
	// fields {{{
	private final DynamoDbClient client
	private final static Integer maxTransactions = 25
	private static final boolean supportsRecords = Class.getMethods().any { it.name == 'isRecord' }
	// }}}

	DynamoDb(DynamoDbClient client) { // {{{
		this.client = client
	} // }}}

	DynamoDb() { // {{{
		this.client = DynamoDbClient.builder().build()
	} // }}}

	Transaction transaction(String token = UUID.randomUUID().toString()) {
		new Transaction(client, token)
	}

	void putItem (
		String table,
		Storable storable,
		boolean versioned = true
	) { // {{{
		putItems (
			table,
			[storable],
			versioned
		)
	} // }}}

	void putItems (
		String table,
		List<? extends Storable> storables,
		boolean versioned = true
	) { // {{{
		List<DynamoMapper> mappers = storables
		.collect { Storable storable ->
			storable.impress (
				new DynamoMapper(),
				versioned
			) as DynamoMapper
		}

		batchPut (
			table,
			mappers
		)
	} // }}}

	private void batchPut (
		String table,
		List<DynamoMapper> mappers
	) { // {{{
		mappers.collate(maxTransactions)
		.each { List<DynamoMapper> batch ->

			List<TransactWriteItem> transactItems = batch
			.collect { DynamoMapper mapper ->

				def putBuilder = Put.builder()
					.tableName(table)

				if ( mapper.hasVersion() ) {
					putBuilder.conditionExpression (
						mapper.versionCondition()
					)
					.expressionAttributeNames (
						mapper.versionNames()
					)
					.expressionAttributeValues (
						mapper.versionValues()
					)
					mapper.incrementVersion()
				}

				TransactWriteItem.builder().put (
					putBuilder.item (
						mapper.storer(false)
					).build()
				).build()
			}

			if ( transactItems.isEmpty() )
				return

			log.debug (
				"Executing transaction with {} items",
				transactItems.size()
			)

			client.transactWriteItems (
				TransactWriteItemsRequest.builder()
					.transactItems(transactItems)
					.build()
			)
		}
	} // }}}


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

		updateItem (
			table,
			mapper
		)
	} // }}}

	UpdateItemResponse updateItem (
		String table,
		DynamoMapper mapper
	) { // {{{
		log.debug (
			String.join(", ",
				"Updating item on table {}",
				"with mapper {}"
			),
			table,
			mapper
		)

		def builder = UpdateItemRequest
			.builder()
			.tableName(table)

		if ( !mapper.hasKey() )
			markKeys(table, mapper)

		builder.key( mapper.key() )

		if ( mapper.hasVersion() ) {
			builder.conditionExpression (
				mapper.versionCondition()
			)
			mapper.incrementVersion()
		}

		UpdateItemRequest request = builder
			.updateExpression (
				mapper.updateExpression()
			)
			.expressionAttributeNames (
				mapper.expressionNames (
					mapper.versionNames()
				)
			)
			.expressionAttributeValues (
				mapper.expressionValues (
					mapper.versionValues()
				)
			)
			.build()

		return client.updateItem(request)
	} // }}}

	UpdateItemResponse removeAttributes (
		String table,
		KeyFilter key,
		String... attributeNames
	) { // {{{
		log.debug (
			String.join(", ",
				"Removing attributes {} from item with key {}",
				"on table {}"
			),
			attributeNames,
			key,
			table
		)

		DynamoMapper mapper = new DynamoMapper()
		mapper.remove(attributeNames)

		def builder = UpdateItemRequest
			.builder()
			.tableName(table)
			.key(key.toMap())

		UpdateItemRequest request = builder
			.updateExpression (
				mapper.updateExpression()
			)
			.expressionAttributeNames (
				mapper.expressionNames()
			)
			.build()

		return client.updateItem(request)
	} // }}}


	/**
	 * Creates a GetItemBuilder for fluent getItem construction
	 *
	 * @return GetItemBuilder for building and executing getItem operations
	 */
	<T extends Storable> GetItemBuilder<T> getItem (
		String table,
		KeyFilter key,
		Class<T> type = DynamoMap.class
	) {
		return new GetItemBuilder (
			this,
			table,
			key,
			type
		)
	}

	<T extends Storable> T getItem (
		String table,
		KeyFilter key,
		List<String> fields,
		Class<T> type = DynamoMap.class,
		boolean consistent = false
	) { // {{{
		log.debug("Getting item with key: {} and projection: {}", key, fields)

		def getItemRequestBuilder = GetItemRequest
			.builder()
			.tableName(table)
			.key(key.toMap())
			.consistentRead(consistent)

		if ( fields ) {
			Tuple2<String, Map<String, String>> projection = projectionExpression(fields)
			getItemRequestBuilder
				.projectionExpression(projection.V1)
				.expressionAttributeNames(projection.V2)
		}

		def getItemRequest = getItemRequestBuilder.build()
		def response = client.getItem(getItemRequest)

		if (!response.hasItem()) {
			log.debug("No item found for key: {}", key)
			return null
		}

		Map<String, AttributeValue> item = response.item()
		Map<String, Object> builder = new DynamoMapper(item).builder()
		return instantiate(type, builder)
	} // }}}

	private <T> T instantiate(Class<T> type, Map<String, Object> data) {
		// A declared map constructor owns reconstruction. Groovy's implicit
		// property assignment would leave typed list elements as raw maps.
		boolean acceptsMap = type == DynamoMap || type.declaredConstructors.any {
			it.parameterCount == 1 && it.parameterTypes[0].isInstance(data)
		}
		T instance = acceptsMap ? type.newInstance(data) : instantiateFallback(type, data)

		if (instance instanceof Dynable)
			(instance as Dynable).loadVersion(data)

		return instance
	}

	@TypeChecked(TypeCheckingMode.SKIP)
	private <T> T instantiateFallback(Class<T> type, Map<String, Object> data) {
		if (supportsRecords && type.isRecord()) {
			def components = type.recordComponents
			def constructor = type.getDeclaredConstructor (
				components.collect { it.type } as Class[]
			)
			def args = components.collect {
				convertValue(data[it.name], it.type, it.genericType)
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
					convertValue(value, descriptor.propertyType, descriptor.writeMethod.genericParameterTypes[0])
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
		Type declared
	) {
		if (value == null)
			return target.isPrimitive() ? primitiveDefault(target) : null

		if (value instanceof Map && concreteStorable(target))
			return instantiate(target, value)

		if (value instanceof List && declared instanceof ParameterizedType &&
			Iterable.isAssignableFrom(target)) {
			Type element = declared.actualTypeArguments[0]
			if (element instanceof Class && concreteStorable(element)) {
				def items = value.collect { it == null ? null : instantiate(element, it) }
				return Set.isAssignableFrom(target) ? new LinkedHashSet(items) : items
			}
		}

		Class wrapped = wrapPrimitive(target)
		if (wrapped.isInstance(value))
			return value

		if (Number.isAssignableFrom(wrapped) && value instanceof Number)
			return convertNumber(value as Number, wrapped)

		if (wrapped == String)
			return value.toString()

		if (wrapped == Boolean && value instanceof Boolean)
			return value

		if (wrapped.isEnum() && value instanceof String)
			return Enum.valueOf(wrapped, value as String)

		return value
	}

	private static boolean concreteStorable(Class type) {
		return Storable.isAssignableFrom(type) && !Modifier.isAbstract(type.modifiers)
	}

	private Object convertNumber (
		Number value,
		Class target
	) {
		switch (target) {
			case Byte:
				return value.byteValue()
			case Short:
				return value.shortValue()
			case Integer:
				return value.intValue()
			case Long:
				return value.longValue()
			case Float:
				return value.floatValue()
			case Double:
				return value.doubleValue()
			case BigInteger:
				return value.toBigInteger()
			case BigDecimal:
				return value as BigDecimal
			default:
				return value
		}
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

	/**
	 * Gets an item by extracting key attributes from a sample object
	 *
	 * @param table The table name
	 * @param sampleItem The sample object containing key values (keys will be auto-extracted)
	 * @param type The class to deserialize the result into
	 * @return The item if found, null otherwise
	 */
	<T extends Storable> T refreshItem (
		String table,
		Storable item,
		List<String> fields = null,
		Class<T> type = DynamoMap.class
	) { // {{{
		Map<String, AttributeValue> key = extractKey (
			table,
			item
		)

		log.debug (
			"Getting item with auto-extracted keys: {}",
			key
		)

		def getBuilder = GetItemRequest
			.builder()
			.tableName(table)
			.key(key)

		if ( fields ) {
			Tuple2<String, Map<String, String>> projection = projectionExpression(fields)
			getBuilder
				.projectionExpression(projection.V1)
				.expressionAttributeNames(projection.V2)
		}

		def response = client.getItem(getBuilder.build())

		if (!response.hasItem()) {
			log.debug("No item found for auto-extracted keys: {}", key)
			return null
		}

		Map<String, AttributeValue> fresh = response.item()
		Map<String, Object> builder = new DynamoMapper(fresh).builder()
		return instantiate(type, builder)
	} // }}}

	/**
	 * Creates a QueryBuilder for fluent query construction
	 *
	 * @return QueryBuilder for building and executing queries
	 */
	<T extends Storable> QueryBuilder<T> query (
		String table,
		KeyFilter key,
		Class<T> type = DynamoMap.class
	) {
		return new QueryBuilder (
			this,
			table,
			key,
			type
		)
	}

	<T extends Storable> QueryBuilder<T> query (
		String table,
		String index,
		KeyFilter key,
		Class<T> type = DynamoMap.class
	) {
		return new QueryBuilder (
			this,
			table,
			index,
			key,
			type
		)
	}

	/**
	 * Creates a ScanBuilder for fluent scan construction
	 *
	 * @return ScanBuilder for building and executing scans
	 */
	<T extends Storable> ScanBuilder<T> scan (
		String table,
		Class<T> type = DynamoMap.class
	) {
		return new ScanBuilder(this, table, type)
	}

	private static <T> List<T> collectPages (
		Integer limit,
		Integer takeResults,
		Closure<PagedResult<T>> fetch
	) {
		if (takeResults != null && takeResults <= 0)
			return []

		List<T> results = []
		Map<String, AttributeValue> last = [:]
		do {
			int pageSize = limit ?: 0
			if (takeResults != null) {
				int remaining = takeResults - results.size()
				pageSize = pageSize > 0 ? Math.min(pageSize, remaining) : remaining
			}

			PagedResult<T> page = fetch.call(pageSize, last)
			results.addAll(page.items)
			// A filter can empty a page while its cursor still points to the next one.
			last = page.last
		} while (last && (takeResults == null || results.size() < takeResults))

		return takeResults == null ? results : results.take(takeResults)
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
		return collectPages(limit, takeResults) { int pageSize, Map<String, AttributeValue> last ->
			query(table, index, key, filter, fields, type, pageSize, last, forward)
		}
	}

	<T extends Storable> List<T> queryAll (
		String table,
		String index = null,
		KeyFilter key,
		DynamoFilter filter = null,
		List<String> fields = [],
		Class<T> type = DynamoMap.class,
		boolean forward = true
	) { // {{{
		return queryPages(table, index, key, filter, fields, type, forward, null, null)
	} // }}}

	<T extends Storable> List<T> queryWithTake (
		String table,
		String index = null,
		KeyFilter key,
		DynamoFilter filter = null,
		List<String> fields = [],
		Class<T> type = DynamoMap.class,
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
		log.debug (
			String.join(", ",
				"Executing query on table {}",
				"index: {}",
				"key: {}",
				"filter: {}",
				"projection: {}",
				"limit: {}",
				"last: {}",
				"forward: {}"
			),
			table,
			index,
			key,
			filter,
			fields,
			limit,
			last,
			forward
		)

		def queryBuilder = QueryRequest
			.builder()
			.tableName(table)
			.scanIndexForward(forward)

		if ( index )
			queryBuilder.indexName(index)

		Map<String, String> allAttributeNames = filter
			? ( key.conditionNames() + filter.expressionNames )
			: key.conditionNames()

		if ( fields ) {
			Tuple2<String, Map<String, String>> projection = projectionExpression(fields)
			allAttributeNames.putAll(projection.V2)
			queryBuilder.projectionExpression(projection.V1)
		}

		queryBuilder
			.keyConditionExpression(key.condition())
			.expressionAttributeNames(allAttributeNames)
			.expressionAttributeValues ( filter
				? ( key.conditionValues() + filter.expressionValues )
				: key.conditionValues()
			)

		if ( filter )
			queryBuilder.filterExpression(filter.expression)

		if ( limit > 0 )
			queryBuilder.limit(limit)

		if ( last )
			queryBuilder.exclusiveStartKey(last)

		def request = queryBuilder.build()
		log.debug("Executing query request: {}", request)

		def response = client.query(request)

		log.debug("Found {} items", response.count())

		List<T> items = response.items().collect { item ->
			Map<String,Object> builder = new DynamoMapper(item).builder()
			instantiate(type, builder)
		}

		return new PagedResult<T> (
			items,
			response.lastEvaluatedKey()
		)
	} // }}}

	DeleteItemResponse deleteItem (
		String table,
		KeyFilter key
	) { // {{{
		log.debug("Deleting item with key: {}", key)

		def request = DeleteItemRequest.builder()
			.tableName(table)
			.key(key.toMap())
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

		log.debug (
			"Deleting item with auto-extracted keys: {}",
			key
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
		} catch (Exception e) {
			log.error (
				"Error deleting table ${table}: ${e.message}"
			)
		}
	} // }}}

	/**
	 * Deletes multiple items based on query results
	 *
	 * @param table The name of the table to delete items from
	 * @param key The key condition to identify items to delete
	 * @param filter Optional filter to further restrict which items are deleted
	 * @return The number of items deleted
	 */
	int deleteItems (
		String table,
		KeyFilter key,
		DynamoFilter filter = null
	) { // {{{
		deleteItems(table, null, key, filter)
	} // }}}

	/**
	 * Deletes multiple items based on query results using an index
	 *
	 * @param table The name of the table to delete items from
	 * @param index The index name to query on
	 * @param key The key condition to identify items to delete
	 * @param filter Optional filter to further restrict which items are deleted
	 * @return The number of items deleted
	 */
	int deleteItems (
		String table,
		String index,
		KeyFilter key,
		DynamoFilter filter = null
	) { // {{{
		log.debug (
			String.join(", ",
				"Deleting items from table {}",
				"with index: {}",
				"key: {}",
				"and filter: {}"
			),
			table,
			index,
			key,
			filter
		)

		List<DynamoMap> itemsToDelete = queryAll (
			table,
			index,
			key,
			filter,
			null,
			DynamoMap.class,
			true
		)

		if (itemsToDelete.isEmpty()) {
			log.debug("No items found to delete")
			return 0
		}

		List<Map<String, AttributeValue>> itemMaps = itemsToDelete
		.collect { DynamoMap item ->
			item.impress(new DynamoMapper()).storer(false)
		}

		batchDelete(table, itemMaps)

		return itemsToDelete.size()
	} // }}}

	/**
	 * Deletes multiple items based on scan results
	 *
	 * @param table The name of the table to delete items from
	 * @param filter Optional filter to restrict which items are deleted
	 * @return The number of items deleted
	 */
	int deleteItems (
		String table,
		DynamoFilter filter = null
	) { // {{{
		log.debug (
			String.join(", ",
				"Deleting items from table {}",
				"with filter: {}"
			),
			table,
			filter
		)

		List<DynamoMap> itemsToDelete = scanAll (
			table,
			filter,
			DynamoMap.class
		)

		if (itemsToDelete.isEmpty()) {
			log.debug("No items found to delete")
			return 0
		}

		List<Map<String, AttributeValue>> itemMaps = itemsToDelete
		.collect { DynamoMap item ->
			item.impress(new DynamoMapper()).storer(false)
		}

		batchDelete(table, itemMaps)

		return itemsToDelete.size()
	} // }}}

	/**
	 * Batch delete items using transactWriteItems
	 *
	 * @param table The table name
	 * @param items The list of item maps to delete
	 */
	private void batchDelete (
		String table,
		List<Map<String, AttributeValue>> items
	) { // {{{
		log.debug("Batch deleting {} items", items.size())

		items.collate(maxTransactions)
		.each { List<Map<String, AttributeValue>> batch ->
			List<TransactWriteItem> transactItems = batch
			.collect { Map<String, AttributeValue> item ->
				// Extract only the key attributes from the item
				Map<String, AttributeValue> key = extractKey (
					table,
					item
				)

				TransactWriteItem.builder().delete (
					Delete.builder()
						.tableName(table)
						.key(key)
						.build()
				).build()
			}

			if (transactItems.isEmpty()) {
				return
			}

			log.debug(
				"Executing deletion transaction with {} items",
				transactItems.size()
			)

			client.transactWriteItems(
				TransactWriteItemsRequest.builder()
					.transactItems(transactItems)
					.build()
			)
		}
	} // }}}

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

	/**
	 * Converts field names to safe projection expression and attribute names
	 *
	 * @param fields The list of field names to project
	 * @return A tuple containing the projection expression and attribute names map
	 */
	private Tuple2<String, Map<String, String>> projectionExpression ( // {{{
		List<String> fields
	) {
		if ( !fields )
			return new Tuple2(null, [:])

		Map<String, String> attributeNames = [:]
		List<String> projectionParts = []

		fields.each { String fieldName ->
			String projectionExpression = nestedProjection(fieldName, attributeNames)
			projectionParts.add(projectionExpression)
		}

		return new Tuple2(projectionParts.join(', '), attributeNames)
	} // }}}

	private String nestedProjection (
		String fieldPath,
		Map<String, String> attributeNames
	) { // {{{
		// Handle nested paths like 'address.street', 'users[0].name', 'metadata.tags[1]'
		if (!fieldPath.contains('.') && !fieldPath.contains('[')) {
			// Simple field name - existing behavior
			String safeName = fieldPath.replaceAll(/[^a-zA-Z0-9_]/, '')
			String attributeKey = '#' + safeName
			attributeNames[attributeKey] = fieldPath
			return attributeKey
		}

		// Parse nested path into segments
		List<String> segments = parseNestedPath(fieldPath)
		List<String> expressionParts = []

		segments.each { String segment ->
			if (segment.matches(/^\d+$/)) {
				// Array index - add as [index] without dot
				if (expressionParts.size() > 0) {
					// Append to the last field name
					String lastPart = expressionParts.last()
					expressionParts[expressionParts.size() - 1] = lastPart + '[' + segment + ']'
				}
			} else {
				// Field name - create attribute name mapping
				String safeName = segment.replaceAll(/[^a-zA-Z0-9_]/, '')
				String attributeKey = '#' + safeName
				attributeNames[attributeKey] = segment
				expressionParts.add(attributeKey)
			}
		}

		return expressionParts.join('.')
	} // }}}

	private List<String> parseNestedPath(String fieldPath) { // {{{
		List<String> segments = []
		StringBuilder currentSegment = new StringBuilder()
		boolean inBrackets = false

		fieldPath.each { c ->
			switch (c) {
				case '.':
					if (!inBrackets) {
						if (currentSegment.length() > 0) {
							segments.add(currentSegment.toString())
							currentSegment = new StringBuilder()
						}
					} else {
						currentSegment.append(c)
					}
					break
				case '[':
					if (currentSegment.length() > 0) {
						segments.add(currentSegment.toString())
						currentSegment = new StringBuilder()
					}
					inBrackets = true
					break
				case ']':
					if (inBrackets && currentSegment.length() > 0) {
						segments.add(currentSegment.toString())
						currentSegment = new StringBuilder()
					}
					inBrackets = false
					break
				default:
					currentSegment.append(c)
			}
		}

		if (currentSegment.length() > 0) {
			segments.add(currentSegment.toString())
		}

		return segments
	} // }}}

	private ScanRequest scanRequest (
		String table,
		DynamoFilter filter,
		List<String> projection,
		Integer limit,
		Map<String, AttributeValue> last,
		Integer segment,
		Integer totalSegments
	) {
		def scanBuilder = ScanRequest.builder()
			.tableName(table)

		Map<String, String> allAttributeNames = [:]
		if ( filter ) {
			allAttributeNames.putAll(filter.expressionNames)
			scanBuilder
				.filterExpression(filter.expression)
				.expressionAttributeValues(filter.expressionValues)
		}

		if ( projection ) {
			Tuple2<String, Map<String, String>> projectionTuple = projectionExpression(projection)
			allAttributeNames.putAll(projectionTuple.V2)
			scanBuilder.projectionExpression(projectionTuple.V1)
		}

		if ( !allAttributeNames.isEmpty() )
			scanBuilder.expressionAttributeNames(allAttributeNames)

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
		log.debug("Executing scan request: {}", request)

		def response = client.scan(request)

		log.debug("Found {} items", response.count())

		List<T> items = response.items().collect { item ->
			Map<String,Object> builder = new DynamoMapper(item).builder()
			instantiate(type, builder)
		}

		return new PagedResult<T> (
			items,
			response.lastEvaluatedKey()
		)
	} // }}}

	/**
	 * Helper method to retrieve all results by automatically handling pagination
	 */
	<T extends Storable> List<T> scanAll (
		String table,
		DynamoFilter filter = null,
		Class<T> type = DynamoMap.class,
		Integer limit = null,
		Integer segment = null,
		Integer totalSegments = null,
		List<String> projection = null
	) { // {{{
		log.debug (
			String.join(', ',
				'Scanning table {}',
				'with filter: {}',
				'projection: {}',
				'limit: {}',
				'segment: {}/{}'
			),
			table,
			filter,
			projection,
			limit,
			segment,
			totalSegments
		)

		def request = scanRequest(table, filter, projection, limit, null, segment, totalSegments)

		def result = []
		ScanIterable scanResponses = client.scanPaginator(request)

		scanResponses.forEach { response ->
			log.debug("Found {} items in scan page", response.count())
			response.items().each { item ->
				Map<String, Object> builder = new DynamoMapper(item).builder()
				result << instantiate(type, builder)
			}
		}

		log.debug("Total items found in scan: {}", result.size())
		return result
	} // }}}

	<T extends Storable> List<T> scanAllWithTake (
		String table,
		DynamoFilter filter = null,
		Class<T> type = DynamoMap.class,
		Integer limit = null,
		Integer segment = null,
		Integer totalSegments = null,
		List<String> projection = null,
		Integer takeResults
	) { // {{{
		log.debug (
			String.join(', ',
				'Scanning table {} with take results',
				'with filter: {}',
				'projection: {}',
				'limit: {}',
				'segment: {}/{}',
				'takeResults: {}'
			),
			table,
			filter,
			projection,
			limit,
			segment,
			totalSegments,
			takeResults
		)

		return collectPages(limit, takeResults ?: 0) { int pageSize, Map<String, AttributeValue> last ->
			scan(table, filter, projection, type, pageSize, last, segment, totalSegments)
		}
	} // }}}

}
// vim: fdm=marker
