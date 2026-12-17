package it.grational.storage.dynamodb

import groovy.transform.ToString
import groovy.transform.CompileStatic
import it.grational.storage.DbMapper
import it.grational.storage.Storable
import software.amazon.awssdk.core.SdkBytes
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import static software.amazon.awssdk.services.dynamodb.model.AttributeValue.*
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

	@Override
	boolean equals(Object other) {
		return ((Object) __data).equals(other)
	}

	@Override
	int hashCode() {
		return __data.hashCode()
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
				case null:
					dm.withNull(k)
					break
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
					writeCollection(dm, k, (Iterable) v, versioned)
					break
				case SdkBytes:
					writeNative(dm, k, fromB((SdkBytes) v), ftype)
					break
				default:
					throw new IllegalArgumentException("Unsupported value for $k: ${v.getClass().name}")
			}
		}
		return dm
	}

	private static void writeNative(DynamoDbMapper mapper, String key, AttributeValue value, FieldType type) {
		if (!(mapper instanceof DynamoMapper))
			throw new IllegalArgumentException("Field $key requires a native DynamoMapper")
		((DynamoMapper) mapper).withAttribute(key, value, type)
	}

	private static void writeCollection(DynamoDbMapper mapper, String key, Iterable source, boolean versioned) {
		List items = source.toList()
		// Object collections have always omitted null children. Document lists retain null positions.
		if (items.any { it instanceof Storable } &&
			items.every { it == null || it instanceof Storable || it instanceof Map }) {
			mapper.withItems(key, versioned, items.findAll { it != null }.collect { asItem(it) })
		} else if (items.isEmpty()) {
			mapper.with(key, [] as String[])
		} else if (items.every { it instanceof DbMapper }) {
			mapper.with(key, versioned, items as DbMapper[])
		} else if (items.every { it instanceof Map }) {
			mapper.withItems(key, versioned, items.collect { asItem(it) })
		} else if (!(source instanceof Set) && items.every { it instanceof String || it instanceof GString }) {
			mapper.with(key, items*.toString() as String[])
		} else if (!(source instanceof Set) && items.every { it instanceof Number }) {
			mapper.with(key, items as Number[])
		} else {
			writeNative(mapper, key, collection(key, items, source instanceof Set, versioned), STANDARD)
		}
	}

	private static AttributeValue collection(String key, List items, boolean set, boolean versioned) {
		List<AttributeValue> values = items.collect { Object item ->
			if (item == null) return fromNul(true)
			if (item instanceof String || item instanceof GString) return fromS(item.toString())
			if (item instanceof Number) return fromN(item.toString())
			if (item instanceof Boolean) return fromBool((Boolean) item)
			if (item instanceof SdkBytes) return fromB((SdkBytes) item)
			if (item instanceof Storable || item instanceof Map)
				return fromM(asItem(item).impress(new DynamoMapper(), versioned).storer(versioned))
			if (item instanceof DbMapper)
				return fromM(((DbMapper<AttributeValue, Object>) item).storer(versioned))
			if (item instanceof Iterable)
				return collection(key, ((Iterable) item).toList(), item instanceof Set, versioned)
			throw new IllegalArgumentException("Unsupported element in $key: ${item.getClass().name}")
		}
		if (set && values) {
			if (values.every { it.s() != null }) return fromSs(values*.s())
			if (values.every { it.n() != null }) return fromNs(values*.n())
			if (values.every { it.b() != null }) return fromBs(values*.b())
		}
		return fromL(values)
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
