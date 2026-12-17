package it.grational.storage.dynamodb

// imports {{{
import it.grational.storage.Storable
import groovy.transform.CompileStatic
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
// }}}

@CompileStatic
class GetItemBuilder<T extends Storable> {
	// fields {{{
	private final DynamoDb dynamo
	private String table
	private KeyFilter key
	private List<String> fields
	private boolean strongRead = false
	private final Class<T> type
	// }}}
	
	/** @deprecated Use DynamoDb.getItem so Java infers DynamoMap for untyped reads. */
	@Deprecated
	GetItemBuilder(DynamoDb dynamo, String table, KeyFilter key) {
		this(dynamo, table, key, (Class<T>) DynamoMap.class)
	}

	// constructor {{{
	GetItemBuilder (
		DynamoDb dynamo,
		String table,
		KeyFilter key,
		Class<T> type
	) {
		this.dynamo = dynamo
		this.table = table
		this.key = key
		this.type = type
	}
	// }}}
	
	// helpers {{{
	<U extends Storable> GetItemBuilder<U> as(Class<U> type) {
		return returning(type)
	}

	/** Changing the result type must leave existing references type safe. */
	<U extends Storable> GetItemBuilder<U> returning(Class<U> type) {
		return new GetItemBuilder<U>(dynamo, table, key, type)
			.fields(fields == null ? null : new ArrayList<String>(fields))
			.consistent(strongRead)
	}

	GetItemBuilder<T> fields(List<String> fields) {
		this.fields = fields
		return this
	}
	
	GetItemBuilder<T> fields(String... fields) {
		this.fields = fields.toList()
		return this
	}
	// }}}
	
	GetItemBuilder<T> consistent(boolean enabled = true) {
		this.strongRead = enabled
		return this
	}

	T get() { // {{{
		return dynamo.getItem (
			table,
			key,
			fields,
			type,
			strongRead
		)
	} // }}}

}
// vim: fdm=marker
