package it.grational.storage.dynamodb

import groovy.transform.ToString
import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import groovy.transform.EqualsAndHashCode
import static it.grational.storage.dynamodb.NestedPathProcessor.*
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import static software.amazon.awssdk.services.dynamodb.model.AttributeValue.*
import software.amazon.awssdk.core.SdkBytes
import static software.amazon.awssdk.core.SdkBytes.*

/**
 * Represents a key condition for DynamoDB operations.
 *
 * KeyFilter is used to represent key conditions when querying or retrieving items from DynamoDB.
 * It supports both single-key (partition key only) and composite key (partition + sort key) conditions
 * with various data types (string, number, binary).
 *
 * Example usage:
 * <pre>
 * // Simple partition key only
 * KeyFilter simpleKey = new KeyFilter("userId", "user123")
 * // or using static factory method
 * KeyFilter simpleKey = KeyFilter.of("userId", "user123")
 *
 * // Composite key with string + number
 * KeyFilter compositeKey = new KeyFilter("userId", "user123", "timestamp", 1621234567)
 * // or using static factory method
 * KeyFilter compositeKey = KeyFilter.of("userId", "user123", "timestamp", 1621234567)
 *
 * // Access components
 * KeyFilter partOnly = compositeKey.partition() // Only userId=user123
 * Optional<KeyFilter> sortOnly = compositeKey.sort() // Only timestamp=1621234567
 *
 * // Convert to DynamoDB map format
 * Map<String, AttributeValue> keyMap = compositeKey.toMap()
 * </pre>
 */
@ToString (
	includeNames = true,
	includeFields = true,
	includePackage = false
)
@EqualsAndHashCode(includeFields = true)
@CompileStatic
class KeyFilter {
	private Map<String, AttributeValue> map = [:]
	private Optional<DynamoFilter> sortFilter = Optional.empty()

	/**
	 * Private constructor for Builder
	 */
	private KeyFilter() {}

	// Key attributes are always top-level. Continue accepting the escaped dot spelling.
	private static String literalName(String name) {
		return name.replace('\\.', '.')
	}

	private static DynamoFilter exactSort(String key, AttributeValue value) {
		String name = literalName(key)
		String suffix = safeValueName(name) ?: '_'
		String ref = '#attr_' + suffix
		String token = ':val_' + suffix
		return new DynamoFilter(ref + ' = ' + token, [(ref): name], [(token): value])
	}

	/** Rebind document paths as single sort key names, without changing the caller's filter. */
	private static DynamoFilter sortCondition(DynamoFilter filter) {
		if (!filter.expression.contains('.') && !filter.expression.contains('['))
			return filter.snapshot()
		def bindings = new ExpressionBindings()
		String expression = filter.expression.replaceAll(/#\w+(?:\.#\w+|\[\d+\])*/) { String path ->
			String name = path.replaceAll(/#\w+/) { String ref ->
				if (!filter.expressionNames.containsKey(ref))
					throw new IllegalArgumentException("Unbound expression reference $ref")
				filter.expressionNames[ref]
			}
			bindings.name('#attr_' + (safeValueName(name) ?: '_'), name)
		}
		return new DynamoFilter(expression, bindings.names, new LinkedHashMap<>(filter.expressionValues))
	}

	/**
	 * Fluent builder for KeyFilter
	 */
	static class Builder {
		private KeyFilter instance = new KeyFilter()

		Builder partition(String k, String v) {
			instance.map[literalName(k)] = fromS(v)
			return this
		}

		Builder partition(String k, Number v) {
			instance.map[literalName(k)] = fromN(v.toString())
			return this
		}

		Builder partition(String k, byte[] v) {
			instance.map[literalName(k)] = fromB(fromByteArray(v))
			return this
		}

		Builder partition(String k, SdkBytes v) {
			instance.map[literalName(k)] = fromB(v)
			return this
		}

		Builder sort(String k, String v) {
			return sort(exactSort(k, fromS(v)))
		}

		Builder sort(String k, Number v) {
			return sort(exactSort(k, fromN(v.toString())))
		}

		Builder sort(String k, byte[] v) {
			return sort(exactSort(k, fromB(fromByteArray(v))))
		}

		Builder sort(String k, SdkBytes v) {
			return sort(exactSort(k, fromB(v)))
		}

		Builder sort(DynamoFilter filter) {
			instance.sortFilter = Optional.of(filter)
			return this
		}

		KeyFilter build() {
			if (instance.sortFilter.isPresent())
				return new KeyFilter (
					new LinkedHashMap<String, AttributeValue>(instance.map),
					instance.sortFilter.get()
				)

			return new KeyFilter (
				new LinkedHashMap<String, AttributeValue>(instance.map)
			)
		}
	}

	/**
	 * Starts building a KeyFilter with a partition key
	 */
	static Builder partition(String k, String v) {
		return new Builder().partition(k, v)
	}

	static Builder partition(String k, Number v) {
		return new Builder().partition(k, v)
	}

	static Builder partition(String k, byte[] v) {
		return new Builder().partition(k, v)
	}

	static Builder partition(String k, SdkBytes v) {
		return new Builder().partition(k, v)
	}

	/**
	 * Constructor that accepts a map of attribute names to AttributeValue objects
	 *
	 * @param key The key map (must contain 1 or 2 entries)
	 * @throws IllegalArgumentException if key size is invalid or contains unsupported types
	 */
	KeyFilter(Map<String, AttributeValue> key) {
		if ( key.size() !in [1, 2] )
			throw new IllegalArgumentException (
				"Invalid key size: ${key.size()}"
			)
		if ( key.any { k, v -> v.type() !in [ Type.S, Type.N, Type.B ] } )
			throw new IllegalArgumentException (
				"Unsupported key types: ${key}"
			)
		map = new LinkedHashMap<String, AttributeValue>(key)
	}
	
	/**
	 * Private constructor for KeyFilter with sort key filter
	 *
	 * @param key The key map (partition key only)
	 * @param sortFilter The DynamoFilter for sort key range conditions
	 */
	private KeyFilter (
		Map<String, AttributeValue> key,
		DynamoFilter sortFilter
	) {
		if ( key.size() != 1 )
			throw new IllegalArgumentException (
				"Key with sort filter must contain only partition key, got size: ${key.size()}"
			)
		if ( key.any { k, v -> v.type() !in [ Type.S, Type.N, Type.B ] } )
			throw new IllegalArgumentException (
				"Unsupported key types: ${key}"
			)
		map = new LinkedHashMap<String, AttributeValue>(key)
		this.sortFilter = Optional.of(sortCondition(sortFilter))
	}

	/**
	 * Creates a key with a string attribute
	 *
	 * @param k The attribute name
	 * @param v The string value
	 */
	KeyFilter(String k, String v) {
		map << [ (literalName(k)): fromS(v) ]
	}

	/**
	 * Creates a key with a numeric attribute
	 *
	 * @param k The attribute name
	 * @param v The numeric value
	 */
	KeyFilter(String k, Number v) {
		map << [ (literalName(k)): fromN(v.toString()) ]
	}

	/**
	 * Creates a key with a binary attribute from byte array
	 *
	 * @param k The attribute name
	 * @param v The binary value as byte array
	 */
	KeyFilter(String k, byte[] v) {
		this(k, fromByteArray(v))
	}

	/**
	 * Creates a key with a binary attribute from SdkBytes
	 *
	 * @param k The attribute name
	 * @param v The binary value as SdkBytes
	 */
	KeyFilter(String k, SdkBytes v) {
		map << [ (literalName(k)): fromB(v) ]
	}

	/**
	 * Creates a composite key with string partition and string sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key string value
	 * @param sk The sort key name
	 * @param sv The sort key string value
	 */
	KeyFilter(String pk, String pv, String sk, String sv) {
		this(pk, pv)
		sortFilter = Optional.of(exactSort(sk, fromS(sv)))
	}

	/**
	 * Creates a composite key with string partition and numeric sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key string value
	 * @param sk The sort key name
	 * @param sv The sort key numeric value
	 */
	KeyFilter(String pk, String pv, String sk, Number sv) {
		this(pk, pv)
		sortFilter = Optional.of(exactSort(sk, fromN(sv.toString())))
	}

	/**
	 * Creates a composite key with string partition and binary sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key string value
	 * @param sk The sort key name
	 * @param sv The sort key binary value as byte array
	 */
	KeyFilter(String pk, String pv, String sk, byte[] sv) {
		this(pk, pv)
		sortFilter = Optional.of(exactSort(sk, fromB(fromByteArray(sv))))
	}

	/**
	 * Creates a composite key with string partition and binary sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key string value
	 * @param sk The sort key name
	 * @param sv The sort key binary value as SdkBytes
	 */
	KeyFilter(String pk, String pv, String sk, SdkBytes sv) {
		this(pk, pv)
		sortFilter = Optional.of(exactSort(sk, fromB(sv)))
	}

	/**
	 * Creates a composite key with numeric partition and string sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key numeric value
	 * @param sk The sort key name
	 * @param sv The sort key string value
	 */
	KeyFilter(String pk, Number pv, String sk, String sv) {
		this(pk, pv)
		sortFilter = Optional.of(exactSort(sk, fromS(sv)))
	}

	/**
	 * Creates a composite key with numeric partition and numeric sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key numeric value
	 * @param sk The sort key name
	 * @param sv The sort key numeric value
	 */
	KeyFilter(String pk, Number pv, String sk, Number sv) {
		this(pk, pv)
		sortFilter = Optional.of(exactSort(sk, fromN(sv.toString())))
	}

	/**
	 * Creates a composite key with numeric partition and binary sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key numeric value
	 * @param sk The sort key name
	 * @param sv The sort key binary value as byte array
	 */
	KeyFilter(String pk, Number pv, String sk, byte[] sv) {
		this(pk, pv)
		sortFilter = Optional.of(exactSort(sk, fromB(fromByteArray(sv))))
	}

	/**
	 * Creates a composite key with numeric partition and binary sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key numeric value
	 * @param sk The sort key name
	 * @param sv The sort key binary value as SdkBytes
	 */
	KeyFilter(String pk, Number pv, String sk, SdkBytes sv) {
		this(pk, pv)
		sortFilter = Optional.of(exactSort(sk, fromB(sv)))
	}

	/**
	 * Creates a composite key with binary partition and string sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key binary value as byte array
	 * @param sk The sort key name
	 * @param sv The sort key string value
	 */
	KeyFilter(String pk, byte[] pv, String sk, String sv) {
		this(pk, pv)
		sortFilter = Optional.of(exactSort(sk, fromS(sv)))
	}

	/**
	 * Creates a composite key with binary partition and string sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key binary value as SdkBytes
	 * @param sk The sort key name
	 * @param sv The sort key string value
	 */
	KeyFilter(String pk, SdkBytes pv, String sk, String sv) {
		this(pk, pv)
		sortFilter = Optional.of(exactSort(sk, fromS(sv)))
	}

	/**
	 * Creates a composite key with binary partition and numeric sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key binary value as byte array
	 * @param sk The sort key name
	 * @param sv The sort key numeric value
	 */
	KeyFilter(String pk, byte[] pv, String sk, Number sv) {
		this(pk, pv)
		sortFilter = Optional.of(exactSort(sk, fromN(sv.toString())))
	}

	/**
	 * Creates a composite key with binary partition and numeric sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key binary value as SdkBytes
	 * @param sk The sort key name
	 * @param sv The sort key numeric value
	 */
	KeyFilter(String pk, SdkBytes pv, String sk, Number sv) {
		this(pk, pv)
		sortFilter = Optional.of(exactSort(sk, fromN(sv.toString())))
	}

	/**
	 * Creates a composite key with binary partition and binary sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key binary value as byte array
	 * @param sk The sort key name
	 * @param sv The sort key binary value as byte array
	 */
	KeyFilter(String pk, byte[] pv, String sk, byte[] sv) {
		this(pk, pv)
		sortFilter = Optional.of(exactSort(sk, fromB(fromByteArray(sv))))
	}

	/**
	 * Creates a composite key with binary partition and binary sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key binary value as SdkBytes
	 * @param sk The sort key name
	 * @param sv The sort key binary value as SdkBytes
	 */
	KeyFilter(String pk, SdkBytes pv, String sk, SdkBytes sv) {
		this(pk, pv)
		sortFilter = Optional.of(exactSort(sk, fromB(sv)))
	}

	/**
	 * Returns the exact values, or just the partition for a range query.
	 *
	 * @return A map of attribute names to AttributeValue objects
	 */
	Map<String,AttributeValue> toMap() {
		Map<String, AttributeValue> result = new LinkedHashMap<>(map)
		if (sortFilter.isPresent())
			result.putAll(sortValue())
		return result
	}

	/** Point operations must never drop a predicate or replace the partition key. */
	@PackageScope
	Map<String, AttributeValue> exactKey() {
		def result = toMap()
		if (sortFilter.isPresent() && result.size() != 2)
			throw new IllegalArgumentException('A point operation requires distinct, exact key values')
		return result
	}

	private Map<String, AttributeValue> sortValue() {
		def filter = sortFilter.get()
		def match = filter.expression =~ /^(#\w+) = (:\w+)$/
		if (!match.matches())
			return [:]
		String name = filter.expressionNames[match.group(1)]
		AttributeValue value = filter.expressionValues[match.group(2)]
		return name && value != null ? [(name): value] : [:]
	}

	/**
	 * Checks if this is a composite key (has both partition and sort keys)
	 *
	 * @return true if the key has both partition and sort components, false if it's a partition-only key
	 */
	boolean composite() {
		map.size() > 1 || sortFilter.isPresent()
	}

	/**
	 * Gets a KeyFilter representing only the partition key component
	 *
	 * @return A new KeyFilter containing only the partition key, or this object if it's already a partition-only key
	 */
	KeyFilter partition() {
		return ( composite() )
			? new KeyFilter(map.take(1))
			: this
	}

	/**
	 * Gets an Optional KeyFilter representing only the sort key component
	 *
	 * @return An Optional containing a new KeyFilter with just the sort key, or empty if this is a partition-only key
	 */
	Optional<KeyFilter> sort() {
		Map<String, AttributeValue> result = sortFilter.isPresent() ? sortValue() : map.drop(1)
		return result ? Optional.of(new KeyFilter(result)) : Optional.empty()
	}

	@PackageScope
	DynamoFilter asFilter() {
		def bindings = new ExpressionBindings()
		List<String> terms = map.collect { String name, AttributeValue value ->
			String suffix = safeValueName(name) ?: '_'
			String ref = bindings.name('#' + suffix, name)
			String token = bindings.value(':' + suffix, value)
			ref + ' = ' + token
		}
		if (sortFilter.isPresent())
			terms.add(bindings.bind(sortFilter.get()))
		return bindings.filter(terms.join(' AND '))
	}

	String condition() {
		return asFilter().expression
	}

	Map<String, String> conditionNames() {
		return asFilter().expressionNames
	}

	Map<String, AttributeValue> conditionValues() {
		return asFilter().expressionValues
	}

	/**
	 * Creates a key with a string attribute
	 *
	 * @param k The attribute name
	 * @param v The string value
	 * @return A new KeyFilter instance
	 */
	static KeyFilter of(String k, String v) {
		return new KeyFilter(k, v)
	}

	/**
	 * Creates a key with a numeric attribute
	 *
	 * @param k The attribute name
	 * @param v The numeric value
	 * @return A new KeyFilter instance
	 */
	static KeyFilter of(String k, Number v) {
		return new KeyFilter(k, v)
	}

	/**
	 * Creates a key with a binary attribute from byte array
	 *
	 * @param k The attribute name
	 * @param v The binary value as byte array
	 * @return A new KeyFilter instance
	 */
	static KeyFilter of(String k, byte[] v) {
		return new KeyFilter(k, v)
	}

	/**
	 * Creates a key with a binary attribute from SdkBytes
	 *
	 * @param k The attribute name
	 * @param v The binary value as SdkBytes
	 * @return A new KeyFilter instance
	 */
	static KeyFilter of(String k, SdkBytes v) {
		return new KeyFilter(k, v)
	}

	/**
	 * Creates a composite key with string partition and string sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key string value
	 * @param sk The sort key name
	 * @param sv The sort key string value
	 * @return A new KeyFilter instance
	 */
	static KeyFilter of(String pk, String pv, String sk, String sv) {
		return new KeyFilter(pk, pv, sk, sv)
	}

	/**
	 * Creates a composite key with string partition and numeric sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key string value
	 * @param sk The sort key name
	 * @param sv The sort key numeric value
	 * @return A new KeyFilter instance
	 */
	static KeyFilter of(String pk, String pv, String sk, Number sv) {
		return new KeyFilter(pk, pv, sk, sv)
	}

	/**
	 * Creates a composite key with string partition and binary sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key string value
	 * @param sk The sort key name
	 * @param sv The sort key binary value as byte array
	 * @return A new KeyFilter instance
	 */
	static KeyFilter of(String pk, String pv, String sk, byte[] sv) {
		return new KeyFilter(pk, pv, sk, sv)
	}

	/**
	 * Creates a composite key with string partition and binary sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key string value
	 * @param sk The sort key name
	 * @param sv The sort key binary value as SdkBytes
	 * @return A new KeyFilter instance
	 */
	static KeyFilter of(String pk, String pv, String sk, SdkBytes sv) {
		return new KeyFilter(pk, pv, sk, sv)
	}

	/**
	 * Creates a composite key with numeric partition and string sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key numeric value
	 * @param sk The sort key name
	 * @param sv The sort key string value
	 * @return A new KeyFilter instance
	 */
	static KeyFilter of(String pk, Number pv, String sk, String sv) {
		return new KeyFilter(pk, pv, sk, sv)
	}

	/**
	 * Creates a composite key with numeric partition and numeric sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key numeric value
	 * @param sk The sort key name
	 * @param sv The sort key numeric value
	 * @return A new KeyFilter instance
	 */
	static KeyFilter of(String pk, Number pv, String sk, Number sv) {
		return new KeyFilter(pk, pv, sk, sv)
	}

	/**
	 * Creates a composite key with numeric partition and binary sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key numeric value
	 * @param sk The sort key name
	 * @param sv The sort key binary value as byte array
	 * @return A new KeyFilter instance
	 */
	static KeyFilter of(String pk, Number pv, String sk, byte[] sv) {
		return new KeyFilter(pk, pv, sk, sv)
	}

	/**
	 * Creates a composite key with numeric partition and binary sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key numeric value
	 * @param sk The sort key name
	 * @param sv The sort key binary value as SdkBytes
	 * @return A new KeyFilter instance
	 */
	static KeyFilter of(String pk, Number pv, String sk, SdkBytes sv) {
		return new KeyFilter(pk, pv, sk, sv)
	}

	/**
	 * Creates a composite key with binary partition and string sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key binary value as byte array
	 * @param sk The sort key name
	 * @param sv The sort key string value
	 * @return A new KeyFilter instance
	 */
	static KeyFilter of(String pk, byte[] pv, String sk, String sv) {
		return new KeyFilter(pk, pv, sk, sv)
	}

	/**
	 * Creates a composite key with binary partition and string sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key binary value as SdkBytes
	 * @param sk The sort key name
	 * @param sv The sort key string value
	 * @return A new KeyFilter instance
	 */
	static KeyFilter of(String pk, SdkBytes pv, String sk, String sv) {
		return new KeyFilter(pk, pv, sk, sv)
	}

	/**
	 * Creates a composite key with binary partition and numeric sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key binary value as byte array
	 * @param sk The sort key name
	 * @param sv The sort key numeric value
	 * @return A new KeyFilter instance
	 */
	static KeyFilter of(String pk, byte[] pv, String sk, Number sv) {
		return new KeyFilter(pk, pv, sk, sv)
	}

	/**
	 * Creates a composite key with binary partition and numeric sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key binary value as SdkBytes
	 * @param sk The sort key name
	 * @param sv The sort key numeric value
	 * @return A new KeyFilter instance
	 */
	static KeyFilter of(String pk, SdkBytes pv, String sk, Number sv) {
		return new KeyFilter(pk, pv, sk, sv)
	}

	/**
	 * Creates a composite key with binary partition and binary sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key binary value as byte array
	 * @param sk The sort key name
	 * @param sv The sort key binary value as byte array
	 * @return A new KeyFilter instance
	 */
	static KeyFilter of(String pk, byte[] pv, String sk, byte[] sv) {
		return new KeyFilter(pk, pv, sk, sv)
	}

	/**
	 * Creates a composite key with binary partition and binary sort values
	 *
	 * @param pk The partition key name
	 * @param pv The partition key binary value as SdkBytes
	 * @param sk The sort key name
	 * @param sv The sort key binary value as SdkBytes
	 * @return A new KeyFilter instance
	 */
	static KeyFilter of(String pk, SdkBytes pv, String sk, SdkBytes sv) {
		return new KeyFilter(pk, pv, sk, sv)
	}

	/**
	 * Creates a key from a map of attribute names to AttributeValue objects
	 *
	 * @param key The key map (must contain 1 or 2 entries)
	 * @return A new KeyFilter instance
	 * @throws IllegalArgumentException if key size is invalid or contains unsupported types
	 */
	static KeyFilter of(Map<String, AttributeValue> key) {
		return new KeyFilter(key)
	}
	
	/**
	 * Creates a KeyFilter with sort key conditions using DynamoFilter
	 *
	 * @param pk The partition key name
	 * @param pv The partition key string value
	 * @param sortFilter The DynamoFilter for sort key conditions
	 * @return A new KeyFilter instance with sort key filter support
	 */
	static KeyFilter of(String pk, String pv, DynamoFilter sortFilter) {
		return new KeyFilter([(literalName(pk)): fromS(pv)], sortFilter)
	}
	
	/**
	 * Creates a KeyFilter with sort key conditions using DynamoFilter
	 *
	 * @param pk The partition key name
	 * @param pv The partition key numeric value
	 * @param sortFilter The DynamoFilter for sort key conditions
	 * @return A new KeyFilter instance with sort key filter support
	 */
	static KeyFilter of(String pk, Number pv, DynamoFilter sortFilter) {
		return new KeyFilter([(literalName(pk)): fromN(pv.toString())], sortFilter)
	}
	
	/**
	 * Creates a KeyFilter with sort key conditions using DynamoFilter
	 *
	 * @param pk The partition key name
	 * @param pv The partition key binary value as byte array
	 * @param sortFilter The DynamoFilter for sort key conditions
	 * @return A new KeyFilter instance with sort key filter support
	 */
	static KeyFilter of(String pk, byte[] pv, DynamoFilter sortFilter) {
		return new KeyFilter([(literalName(pk)): fromB(fromByteArray(pv))], sortFilter)
	}
	
	/**
	 * Creates a KeyFilter with sort key conditions using DynamoFilter
	 *
	 * @param pk The partition key name
	 * @param pv The partition key binary value as SdkBytes
	 * @param sortFilter The DynamoFilter for sort key conditions
	 * @return A new KeyFilter instance with sort key filter support
	 */
	static KeyFilter of(String pk, SdkBytes pv, DynamoFilter sortFilter) {
		return new KeyFilter([(literalName(pk)): fromB(pv)], sortFilter)
	}
}
