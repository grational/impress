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

	@Override
	DynamoDbMapper impress (
		DynamoDbMapper mapper = new DynamoMapper(),
		boolean versioned = false
	) {
		impress(mapper as DbMapper<AttributeValue, Object>, versioned)
	}

	@Override
	DynamoDbMapper impress (
		DbMapper<AttributeValue, Object> mapper,
		boolean versioned = false
	) {
		DynamoDbMapper dm = mapper as DynamoDbMapper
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
				case Map:
					Map<String,Object> mv = v as Map
					dm.with (
						k,
						new DynamoMap(mv).impress (
							new DynamoMapper(),
							versioned
						),
						versioned
					)
					break
				case DbMapper:
					dm.with (
						k,
						(v as DbMapper<AttributeValue,Object>),
						versioned
					)
					break
				case Storable:
					DbMapper<AttributeValue,Object> nested = (v instanceof DynamoStorable)
						? (v as DynamoStorable).impress (
							new DynamoMapper(),
							versioned
						)
						: (v as Storable<AttributeValue,Object>).impress (
							new DynamoMapper(),
							versioned
						)
					dm.with (
						k,
						nested,
						versioned
					)
					break
				case List:
					List lv = v as List<Object>
					if (lv.isEmpty()) {
						dm.with(k, [] as String[])
						break
					}
					switch (lv[0]) {
						case GString:
						case String:
							dm.with(k, lv*.toString() as String[])
							break
						case Number:
							dm.with(k, lv as Number[])
							break
						case Map:
							List<DynamoDbMapper> mappers = lv.collect { Object item ->
								new DynamoMap(item as Map<String,Object>).impress (
									new DynamoMapper(),
									versioned
								)
							}
							dm.with(k, versioned, mappers as DbMapper[])
							break
						case DbMapper:
							dm.with (
								k,
								versioned,
								lv as DbMapper[]
							)
							break
						case Storable:
							dm.with (
								k,
								versioned,
								lv as Storable[]
							)
					}
					break
			}
		}
		return dm
	}

	private FieldType fieldType(String k) {
		return (k == pk)
			? PARTITION_KEY
			: (k == sk)
				? SORT_KEY
				: STANDARD
	}

}
