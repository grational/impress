package it.grational.storage.dynamodb

// imports {{{
import it.grational.storage.Storable
import groovy.transform.CompileStatic
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
// }}}

@CompileStatic
class QueryBuilder<T extends Storable> {
	// fields {{{
	private final DynamoDb dynamoDb
	private String table
	private String index
	private KeyFilter key
	private DynamoFilter filter
	private List<String> fields
	private final Class<T> type
	private boolean forward = true
	private Integer limit
	private Integer takeResults
	// }}}

	/** @deprecated Use DynamoDb.query so Java infers DynamoMap for untyped reads. */
	@Deprecated
	QueryBuilder(DynamoDb dynamoDb, String table, KeyFilter key) {
		this(dynamoDb, table, key, (Class<T>) DynamoMap.class)
	}

	/** @deprecated Use DynamoDb.query so Java infers DynamoMap for untyped reads. */
	@Deprecated
	QueryBuilder(DynamoDb dynamoDb, String table, String index, KeyFilter key) {
		this(dynamoDb, table, index, key, (Class<T>) DynamoMap.class)
	}

	// constructor {{{
	QueryBuilder (
		DynamoDb dynamoDb,
		String table,
		KeyFilter key,
		Class<T> type
	) {
		this.dynamoDb = dynamoDb
		this.table = table
		this.key = key
		this.type = type
	}
	// }}}

	// constructor {{{
	QueryBuilder (
		DynamoDb dynamoDb,
		String table,
		String index,
		KeyFilter key,
		Class<T> type
	) {
		this.dynamoDb = dynamoDb
		this.table = table
		this.index = index
		this.key = key
		this.type = type
	}
	// }}}

	// helpers {{{
	<U extends Storable> QueryBuilder<U> as(Class<U> type) {
		return returning(type)
	}

	/** Changing the result type must leave existing references type safe. */
	<U extends Storable> QueryBuilder<U> returning(Class<U> type) {
		return new QueryBuilder<U>(dynamoDb, table, index, key, type)
			.fields(fields == null ? null : new ArrayList<String>(fields))
			.filter(filter).forward(forward).limit(limit).take(takeResults)
	}

	QueryBuilder<T> filter(DynamoFilter filter) {
		this.filter = filter
		return this
	}

	QueryBuilder<T> fields(List<String> fields) {
		this.fields = fields
		return this
	}

	QueryBuilder<T> fields(String... fields) {
		this.fields = fields.toList()
		return this
	}

	QueryBuilder<T> forward(boolean forward = true) {
		this.forward = forward
		return this
	}

	QueryBuilder<T> backward() {
		this.forward = false
		return this
	}

	QueryBuilder<T> limit(Integer limit) {
		this.limit = limit
		return this
	}

	QueryBuilder<T> take(Integer takeResults) {
		this.takeResults = takeResults
		return this
	}
	// }}}

	List<T> list() { // {{{
		return dynamoDb.queryPages (
			table,
			index,
			key,
			filter,
			fields,
			type,
			forward,
			limit,
			takeResults
		)
	} // }}}

	PagedResult<T> paged ( // {{{
		int limit,
		Map<String, AttributeValue> lastKey = null
	) {
		return paged(limit, lastKey, forward)
	} // }}}

	PagedResult<T> paged ( // {{{
		int limit,
		Map<String, AttributeValue> lastKey,
		boolean forward
	) {
		return dynamoDb.query (
			table,
			index,
			key,
			filter,
			fields,
			type,
			limit,
			lastKey,
			forward
		)
	} // }}}

}
// vim: fdm=marker
