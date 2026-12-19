package it.grational.storage.dynamodb

// imports {{{
import groovy.transform.ToString
import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import it.grational.storage.DbMapper
import it.grational.storage.Storable
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement
import software.amazon.awssdk.services.dynamodb.model.KeyType
import static software.amazon.awssdk.services.dynamodb.model.AttributeValue.*
import static it.grational.storage.dynamodb.FieldType.*
// }}}

@ToString (
	includePackage = false,
	includeFields = true,
	includeNames = true
)
@CompileStatic
class DynamoMapper implements DynamoDbMapper {
	private Map<String, AttributeValue> map = [:]
	private Set<String> removeAttributes = []
	private Tuple2<String, AttributeValue> pk
	private Tuple2<String, AttributeValue> sk
	private Tuple2<String, AttributeValue> vf

	DynamoMapper(Map<String, AttributeValue> m = [:]) {
		map.putAll(m)
	}

	// DbMapper implementation {{{
	@Override
	DynamoMapper with (
		String k,
		String s
	) {
		if (s == null) return this
		with(k, s, STANDARD)
	}

	@Override
	DynamoMapper with (
		String k,
		Number n
	) {
		if (n == null) return this
		with(k, n, STANDARD)
	}

	@Override
	DynamoMapper with (
		String k,
		boolean b
	) {
		map[k] = fromBool(b)
		return this
	}

	@Override
	DynamoMapper with (
		String k,
		DbMapper<AttributeValue,Object> dm,
		boolean version
	) {
		if (dm == null) return this
		map[k] = fromM(dm.storer(version))
		return this
	}

	@Override
	DynamoMapper with (
		String k,
		String... ls
	) {
		List<AttributeValue> fromSs = (
			ls?.findResults { String s -> if(s != null) fromS(s) } ?: []
		) as List<AttributeValue>
		map[k] = fromL(fromSs)
		return this
	}

	@Override
	DynamoMapper with (
		String k,
		Number... ln
	) {
		List<AttributeValue> fromNs = (
			ln?.findResults { Number n -> if (n != null) fromN(n.toString()) } ?: []
		) as List<AttributeValue>
		map[k] = fromL(fromNs)
		return this
	}

	@Override
	DynamoMapper with (
		String k,
		boolean versioned,
		Storable... ls
	) {
		return withItems(k, versioned, ls?.toList())
	}

	@Override
	DynamoMapper with (
		String k,
		boolean versioned,
		DbMapper<AttributeValue,Object>... ldm
	) {
		return commonWithCollection(k, versioned, ldm?.toList())
	}

	@Override
	DynamoMapper with(String key, DbMapper<AttributeValue, Object> mapper) {
		return with(key, mapper, true)
	}

	@Override
	DynamoMapper withItems(String key, Iterable<? extends Storable> items) {
		return withItems(key, true, items)
	}

	@Override
	DynamoMapper withMappers(String key, Collection<? extends DbMapper<AttributeValue, Object>> mappers) {
		return withMappers(key, true, mappers)
	}

	@Override
	DynamoMapper withItems (
		String k,
		boolean versioned,
		Iterable<? extends Storable> ast
	) {
		if (ast == null) return this
		List<DbMapper<AttributeValue, Object>> mappers = ast.collect {
			Storable it ->
				it?.impress(new DynamoMapper(), versioned)
		}
		return commonWithCollection(k, versioned, mappers)
	}

	@Override
	DynamoMapper withItem (
		String k,
		Storable item
	) {
		return withItem(k, item, true)
	}

	@Override
	DynamoMapper withItem (
		String k,
		Storable item,
		boolean versioned
	) {
		if (item == null) return this
		return with(k, item.impress(new DynamoMapper(), versioned), versioned)
	}

	@Override
	DynamoMapper withMappers (
		String k,
		boolean versioned,
		Collection<? extends DbMapper<AttributeValue, Object>> adm
	) {
		return commonWithCollection(k, versioned, adm)
	}

	private DynamoMapper commonWithCollection (
		String k,
		boolean versioned,
		Collection<? extends DbMapper<AttributeValue, Object>> coll
	) {
		if (coll == null) return this
		List<DbMapper<AttributeValue, Object>> nnldm =
			coll.findAll { it != null } as List<DbMapper<AttributeValue, Object>>
		if (!nnldm) return this

		map[k] = fromL (
			nnldm.collect { DbMapper<AttributeValue,Object> dm ->
				fromM(dm.storer(versioned))
			}
		)

		return this
	}

	@Override
	DynamoMapper withVersion(String key, Number value, boolean versioned) {
		return with(key, value, versioned ? VERSION : STANDARD)
	}

	@Override
	Map<String, AttributeValue> storer(boolean version) {
		return aggregate(version)
	}

	@Override
	Map<String, Object> builder(boolean version) {
		aggregate(version)
		.collectEntries { String k, AttributeValue v ->
			[ (k): fromAttribute(v) ]
		}
	}

	private Map<String, AttributeValue> aggregate(boolean version) {
		Map<String, AttributeValue> result = fromT2(pk) + fromT2(sk) + map
		return ( version ) ? ( fromT2(vf) + result ) : result
	}
	// }}}

	// Additional methods {{{

	boolean hasKey() { // {{{
		return ( pk != null )
	} // }}}

	Map<String, AttributeValue> key() { // {{{
		return ( hasKey() )
			? ( fromT2(pk) + fromT2(sk) )
			: [:]
	} // }}}

	boolean hasVersion() { // {{{
		return ( vf != null )
	} // }}}

	Map<String, AttributeValue> version() { // {{{
		return hasVersion()
			? fromT2(vf)
			: [:]
	} // }}}

	private Map<String, AttributeValue> fromT2 ( // {{{
		Tuple2<String, AttributeValue> t
	) {
		return (t) ? [ (t.V1): t.V2 ] : [:]
	} // }}}

	void incrementVersion() { // {{{
		if ( !hasVersion() )
			return
		map << [ (vf.V1): increment(vf.V2) ]
	} // }}}

	private AttributeValue increment(AttributeValue av) { // {{{
		BigInteger current = new BigDecimal(av.n()).toBigIntegerExact()
		return fromN(current.add(BigInteger.ONE).toString())
	} // }}}

	DynamoMapper with ( // {{{
		String k,
		String s,
		FieldType t
	) {
		if (s == null && t == VERSION)
			throw new IllegalArgumentException("Missing revision for $k")
		if (s == null) return this

		switch(t) {
			case PARTITION_KEY:
				pk = new Tuple2(k, fromS(s)); break
			case SORT_KEY:
				sk = new Tuple2(k, fromS(s)); break
			case VERSION:
				setRevision(k, fromN(s)); break
			default:
				map[k] = fromS(s)
		}
		return this
	} // }}}

	DynamoMapper with ( // {{{
		String k,
		Number n,
		FieldType t
	) {
		if (n == null && t == VERSION)
			throw new IllegalArgumentException("Missing revision for $k")
		if (n == null) return this

		switch(t) {
			case PARTITION_KEY:
				pk = new Tuple2(k, fromN(n.toString()))
				break
			case SORT_KEY:
				sk = new Tuple2(k, fromN(n.toString()))
				break
			case VERSION:
				setRevision(k, fromN(n.toString()))
				break
			default:
				map[k] = fromN(n.toString())
		}
		return this
	} // }}}

	DynamoDbMapper with ( // {{{
		String k,
		Storable st,
		DbMapper<AttributeValue,Object> dm = new DynamoMapper(),
		boolean versioned = true
	) {
		if (st == null) return this

		return with(k, st.impress(dm, versioned), versioned)
	} // }}}

	@PackageScope
	void withAttribute(String key, AttributeValue value, FieldType type) {
		map[key] = value
		if (type == PARTITION_KEY) markAsPartitionKey(key)
		if (type == SORT_KEY) markAsSortKey(key)
	}

	DynamoMapper withNull(String k) { // {{{
		map[k] = AttributeValue.builder().nul(true).build()
		return this
	} // }}}

	DynamoMapper remove ( // {{{
		String... attributeNames
	) {
		attributeNames.each { String name ->
			if (name != null && !name.trim().isEmpty()) {
				removeAttributes.add(name)
			}
		}
		return this
	} // }}}

	String versionCondition(boolean current = true) { // {{{
		String check = versionName() + ' = ' + versionValue(current)
		return initialVersion()
			? "attribute_not_exists(${versionName()}) OR $check" as String
			: check
	} // }}}

	@PackageScope
	DynamoFilter versionGuard() {
		return new DynamoFilter(versionCondition(), versionNames(), versionValues())
	}

	/** DynamoDB creates a key-only item for REMOVE unless we require an existing target. */
	@PackageScope
	DynamoFilter updateGuard(Map<String, AttributeValue> key, DynamoFilter condition = null) {
		if (!map && !removeAttributes && !hasVersion())
			throw new IllegalArgumentException('An update needs a field to set or remove')
		if (!map && removeAttributes) {
			def exists = DynamoFilter.itemExists(key.keySet().first())
			condition = condition == null ? exists : condition.and(exists)
		}
		if (!hasVersion())
			return condition
		return condition == null ? versionGuard() : condition.and(versionGuard())
	}

	/** Unlike a write, a revision check must still find the item originally read. */
	@PackageScope
	DynamoFilter versionCheck(String keyName) {
		if (pk != null || sk != null || map || removeAttributes)
			throw new IllegalArgumentException('A check reads only the version field of its mapper')
		def guard = versionGuard()
		return initialVersion() ? DynamoFilter.itemExists(keyName).and(guard) : guard
	}

	private boolean initialVersion() {
		return new BigDecimal(vf.V2.n()).signum() == 0
	}

	private String versionName() { // {{{
		"#${safe(vf.V1)}"
	} // }}}

	private String versionValue(boolean current) { // {{{
		":${ (current) ? 'current_' : ''}${safe(vf.V1)}"
	} // }}}

	Map<String,String> versionNames() { // {{{
		return hasVersion() 
			? [ (versionName()): vf.V1 ]
			: [:]
	} // }}}

	Map<String,AttributeValue> versionValues (
		boolean current = true
	) { // {{{
		return hasVersion() 
			? [ (versionValue(current)): vf.V2 ]
			: [:]
	} // }}}

	String updateExpression() {
		return renderUpdate(new ExpressionBindings())
	}

	/** Resolve a condition first so an update can never overwrite its bindings. */
	@PackageScope
	String renderUpdate(ExpressionBindings bindings, boolean advance = false, boolean literal = false) {
		Map<String, AttributeValue> fields = new LinkedHashMap<>(map)
		if (advance && hasVersion())
			fields[vf.V1] = increment(vf.V2)

		List<String> clauses = []
		if (fields) {
			List<String> assignments = fields.collect { String field, AttributeValue value ->
				String path = literal || (hasVersion() && field == vf.V1)
					? bindings.name('#' + safe(field), field)
					: bindings.path(field)
				path + ' = ' + bindings.value(':' + safe(field), value)
			}
			clauses.add('SET ' + assignments.join(', '))
		}
		if (removeAttributes)
			clauses.add('REMOVE ' + removeAttributes.collect { String name -> bindings.path(name) }.join(', '))
		return clauses.join(' ')
	}

	Map<String, String> expressionNames(Map<String, String> others = [:]) {
		def bindings = new ExpressionBindings()
		renderUpdate(bindings)
		return merge(others, bindings.names)
	}

	Map<String, AttributeValue> expressionValues(Map<String, AttributeValue> others = [:]) {
		def bindings = new ExpressionBindings()
		renderUpdate(bindings)
		return merge(others, bindings.values)
	}

	// Standalone callers already have the expression, so renaming here would invalidate it.
	private static <V> Map<String, V> merge(Map<String, V> existing, Map<String, V> added) {
		added.each { String ref, V value ->
			if (existing.containsKey(ref) && existing[ref] != value)
				throw new IllegalArgumentException("Conflicting expression reference $ref")
		}
		return existing + added
	}

	private static String safe(String name) {
		return NestedPathProcessor.sanitize(name) ?: '_'
	}

	DbMapper<AttributeValue,Object> markAsKey ( // {{{
		KeySchemaElement kse
	) {
		switch(kse.keyType()) {
			case KeyType.HASH:
				return markAsPartitionKey(kse.attributeName())
			case KeyType.RANGE:
				return markAsSortKey(kse.attributeName())
			default:
				throw new IllegalArgumentException (
					"Unsupported KeyType: ${kse.keyType()}"
				)
		}
	} // }}}

	DbMapper<AttributeValue,Object> markAsPartitionKey ( // {{{
		String fieldName
	) {
		if (fieldName && map.containsKey(fieldName)) {
			AttributeValue value = map.remove(fieldName)
			pk = new Tuple2(fieldName, value)
		}
		return this
	} // }}}

	DbMapper<AttributeValue,Object> markAsSortKey ( // {{{
		String fieldName
	) {
		if (fieldName && map.containsKey(fieldName)) {
			AttributeValue value = map.remove(fieldName)
			sk = new Tuple2(fieldName, value)
		}
		return this
	} // }}}

	DbMapper<AttributeValue,Object> markAsVersionField ( // {{{
		String fieldName
	) {
		if (fieldName && map.containsKey(fieldName)) {
			setRevision(fieldName, map[fieldName])
			map.remove(fieldName)
		}
		return this
	} // }}}

	private void setRevision(String name, AttributeValue value) {
		if (vf != null && vf.V1 != name)
			throw new IllegalArgumentException("Cannot replace revision field ${vf.V1} with $name")
		vf = new Tuple2<>(name, value)
	}

	// }}}

	// Private methods {{{
	private Object fromAttribute(AttributeValue av) { // {{{
		switch (av.type()) {
			case Type.NUL:
				return null
			case Type.S:
				return av.s()
			case Type.N:
				return av.n().asType(BigDecimal)
			case Type.BOOL:
				return av.bool()
			case Type.L:
				return av.l().collect {
					fromAttribute(it)
				}
			case Type.M:
				return av.m().collectEntries { k, v ->
					[ k, fromAttribute(v) ]
				}
			case Type.SS:
				return new LinkedHashSet<>(av.ss())
			case Type.NS:
				return new LinkedHashSet<>(av.ns()*.asType(BigDecimal))
			case Type.B:
				return av.b()
			case Type.BS:
				return new LinkedHashSet<>(av.bs())
			default:
				throw new IllegalArgumentException (
					"Unsupported Attribute: ${av.type()}"
				)
		}
	} // }}}
	// }}}

}
// vim: fdm=marker
