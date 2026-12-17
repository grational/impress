package it.grational.storage.dynamodb

// imports {{{
import it.grational.storage.Storable
import groovy.transform.CompileStatic
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
// }}}

@CompileStatic
class ScanBuilder<T extends Storable> {
	// fields {{{
	private final DynamoDb dynamoDb
	private String table
	private DynamoFilter filter
	private List<String> fields
	private final Class<T> type
	private Integer limit
	private Integer takeResults
	private Integer segment
	private Integer totalSegments
	// }}}

	/** @deprecated Use DynamoDb.scan so Java infers DynamoMap for untyped reads. */
	@Deprecated
	ScanBuilder(DynamoDb dynamoDb, String table) {
		this(dynamoDb, table, (Class<T>) DynamoMap.class)
	}

	// constructor {{{
	ScanBuilder (
		DynamoDb dynamoDb,
		String table,
		Class<T> type
	) {
		this.dynamoDb = dynamoDb
		this.table = table
		this.type = type
	}
	// }}}

	// helpers {{{
	<U extends Storable> ScanBuilder<U> as(Class<U> type) {
		return returning(type)
	}

	/** Changing the result type must leave existing references type safe. */
	<U extends Storable> ScanBuilder<U> returning(Class<U> type) {
		return new ScanBuilder<U>(dynamoDb, table, type)
			.fields(fields == null ? null : new ArrayList<String>(fields))
			.filter(filter).segment(segment, totalSegments).limit(limit).take(takeResults)
	}

	ScanBuilder<T> filter(DynamoFilter filter) {
		this.filter = filter
		return this
	}

	ScanBuilder<T> fields(List<String> fields) {
		this.fields = fields
		return this
	}

	ScanBuilder<T> fields(String... fields) {
		this.fields = fields.toList()
		return this
	}

	ScanBuilder<T> limit(Integer limit) {
		this.limit = limit
		return this
	}

	ScanBuilder<T> take(Integer takeResults) {
		this.takeResults = takeResults
		return this
	}

	ScanBuilder<T> segment (
		Integer segment,
		Integer totalSegments
	) {
		this.segment = segment
		this.totalSegments = totalSegments
		return this
	}
	// }}}

	List<T> list() { // {{{
		if (takeResults != null) {
			return dynamoDb.scanAllWithTake (
				table,
				filter,
				type,
				limit,
				segment,
				totalSegments,
				fields,
				takeResults
			)
		} else {
			return dynamoDb.scanAll (
				table,
				filter,
				type,
				limit,
				segment,
				totalSegments,
				fields
			)
		}
	} // }}}

	PagedResult<T> paged ( // {{{
		int limit,
		Map<String, AttributeValue> lastKey = null
	) {
		return dynamoDb.scan (
			table,
			filter,
			fields,
			type,
			limit,
			lastKey,
			segment,
			totalSegments
		)
	} // }}}

}
// vim: fdm=marker
