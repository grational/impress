package it.grational.storage.dynamodb

import groovy.transform.ToString
import groovy.transform.CompileStatic
import it.grational.storage.DbMapper
import it.grational.storage.Storable
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import static it.grational.storage.dynamodb.FieldType.*

@ToString (
	includePackage = false,
	includeFields = true,
	includeNames = true
)
@CompileStatic
class DynamoMap implements DynamoStorable, Map<String, Object> {

	@Delegate
	Map<String, Object> __data
	private String pk
	private String sk

	DynamoMap (
		Map<String, Object> data = [:],
		String pk = null,
		String sk = null
	) {
		this.__data = data
		this.pk = pk
		this.sk = sk
	}

	DynamoMap withPartitionKey(String k) {
		this.pk = k
		return this
	}

	DynamoMap withSortKey(String k) {
		this.sk = k
		return this
	}

	DynamoMap withKeys (
		String pk,
		String sk = null
	) {
		this.pk = pk
		this.sk = sk
		return this
	}

	DynamoDbMapper impress(DbMapper<AttributeValue, Object> mapper) {
		return impress((DynamoDbMapper) mapper, false)
	}

	@Override
	DynamoDbMapper impress (
		DynamoDbMapper dm = new DynamoMapper(),
		boolean versioned = false
	) {
		__data.each { String k, Object v ->
			FieldType ftype = fieldType(k)
			switch (v) {
				case GString:
				case String:
					dm.with(k, String.valueOf(v), ftype)
					break
				case Number:
					dm.with(k, v as Number, ftype)
					break
				case Boolean:
					dm.with(k, v as Boolean)
					break
				case Storable:
				case Map:
					dm.withItem(k, asItem(v), versioned)
					break
				case DbMapper:
					dm.with(k, (DbMapper<AttributeValue,Object>) v, versioned)
					break
				case Iterable:
					List values = ((Iterable) v).findAll { it != null } as List
					if (values.isEmpty()) {
						dm.with(k, [] as String[])
						break
					}
					switch (values[0]) {
						case GString:
						case String:
							dm.with(k, values*.toString() as String[])
							break
						case Number:
							dm.with(k, values as Number[])
							break
						case DbMapper:
							dm.with(k, versioned, values as DbMapper[])
							break
						case Storable:
						case Map:
							dm.withItems(k, versioned, values.collect { asItem(it) })
							break
					}
					break
			}
		}
		return dm
	}

	private static Storable asItem(Object item) {
		return item instanceof Storable
			? (Storable) item
			: new DynamoMap((Map<String, Object>) item)
	}

	private FieldType fieldType(String k) {
		return (k == pk)
			? PARTITION_KEY
			: (k == sk)
				? SORT_KEY
				: STANDARD
	}

}
