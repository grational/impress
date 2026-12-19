package it.grational.storage.dynamodb

// imports {{{
import groovy.transform.ToString
import groovy.transform.EqualsAndHashCode
import groovy.transform.PackageScope
import groovy.transform.CompileStatic
import java.util.regex.Pattern
import static it.grational.storage.dynamodb.NestedPathProcessor.*
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import static software.amazon.awssdk.services.dynamodb.model.AttributeValue.*
// }}}

/**
 * Fluent builder for DynamoDB filter expressions.
 * Use it with static imports to create filter expressions in a readable way.
 * import static it.grational.storage.dynamodb.DynamoFilter.*
 */
@ToString (
	includePackage=false,
	includeFields=true,
	includeNames=true
)
@EqualsAndHashCode
@CompileStatic
class DynamoFilter {
	private static final Pattern LOGICAL_TOKENS = Pattern.compile(/(?i)[()]|(?<![#:])\b(?:AND|OR|NOT)\b/)

	// fields {{{
	String expression
	Map<String, String> expressionNames
	Map<String, AttributeValue> expressionValues
	// }}}

	DynamoFilter (
		String fe,
		Map<String, String> ean,
		Map<String, AttributeValue> eav
	) { // {{{
		this.expression = fe
		this.expressionNames = ean
		this.expressionValues = eav
	} // }}}

	@PackageScope
	DynamoFilter snapshot() {
		return new DynamoFilter(expression, new LinkedHashMap<>(expressionNames), new LinkedHashMap<>(expressionValues))
	}

	// Static factory methods - for use with static imports

	/** A key name is always literal, even if it contains dots or brackets. */
	@PackageScope
	static DynamoFilter itemExists(String keyName) {
		return new DynamoFilter('attribute_exists(#pk)', ['#pk': keyName], [:])
	}

	/**
	 * Creates a filter checking if an attribute is undefined (null or doesn't exist)
	 */
	static DynamoFilter undefined(String name) { // {{{
		PathResult processed = processForFilter(name)
		String nameRef = processed.nameRef
		Map<String, String> nameMap = processed.nameMap

		String vph = ":val_${safeValueName(name)}"
		String fe = "attribute_not_exists(${nameRef}) OR ${nameRef} = ${vph}"

		return new DynamoFilter (
			fe,
			nameMap,
			[(vph): fromNul(true)]
		)
	} // }}}

	/**
	 * Creates a filter checking if an attribute is defined (exists and is not null)
	 */
	static DynamoFilter defined(String name) { // {{{
		PathResult processed = processForFilter(name)
		String nameRef = processed.nameRef
		Map<String, String> nameMap = processed.nameMap

		String vph = ":val_${safeValueName(name)}"
		String fe = "attribute_exists(${nameRef}) AND NOT ${nameRef} = ${vph}"

		return new DynamoFilter (
			fe,
			nameMap,
			[(vph): fromNul(true)]
		)
	} // }}}

	/**
	 * Creates an match filter for string values
	 */
	static DynamoFilter match(String name, String value) { // {{{
		PathResult processed = processForFilter(name)
		String nameRef = processed.nameRef
		Map<String, String> nameMap = processed.nameMap

		String vph = ":val_${safeValueName(name)}"
		String fe = "${nameRef} = ${vph}"

		return new DynamoFilter (
			fe,
			nameMap,
			[(vph): fromS(value)]
		)
	} // }}}

	/**
	 * Creates an match filter for numeric values
	 */
	static DynamoFilter match(String name, Number value) { // {{{
		PathResult processed = processForFilter(name)
		String nameRef = processed.nameRef
		Map<String, String> nameMap = processed.nameMap

		String vph = ":val_${safeValueName(name)}"
		String fe = "${nameRef} = ${vph}"

		return new DynamoFilter (
			fe,
			nameMap,
			[(vph): fromN(value.toString())]
		)
	} // }}}

	/**
	 * Creates an match filter for boolean values
	 */
	static DynamoFilter match(String name, boolean value) { // {{{
		PathResult processed = processForFilter(name)
		String nameRef = processed.nameRef
		Map<String, String> nameMap = processed.nameMap

		String vph = ":val_${safeValueName(name)}"
		String fe = "${nameRef} = ${vph}"

		return new DynamoFilter (
			fe,
			nameMap,
			[(vph): fromBool(value)]
		)
	} // }}}

	/**
	 * Creates a filter checking if an attribute contains the specified string
	 */
	static DynamoFilter contains(String name, String value) { // {{{
		PathResult processed = processForFilter(name)
		String nameRef = processed.nameRef
		Map<String, String> nameMap = processed.nameMap

		String vph = ":val_${safeValueName(name)}"
		String fe = "contains(${nameRef}, ${vph})"

		return new DynamoFilter (
			fe,
			nameMap,
			[(vph): fromS(value)]
		)
	} // }}}

	/**
	 * Creates a filter checking if an attribute begins with the specified string
	 */
	static DynamoFilter beginsWith(String name, String value) { // {{{
		PathResult processed = processForFilter(name)
		String nameRef = processed.nameRef
		Map<String, String> nameMap = processed.nameMap

		String vph = ":val_${safeValueName(name)}"
		String fe = "begins_with(${nameRef}, ${vph})"

		return new DynamoFilter (
			fe,
			nameMap,
			[(vph): fromS(value)]
		)
	} // }}}

	/**
	 * Creates a comparison filter with the specified operator
	 * @param operator One of: >, <, >=, <=, =, <>
	 */
	static DynamoFilter compare ( // {{{
		String name,
		String operator,
		Number value
	) {
		compare (
			name,
			operator,
			fromN(value.toString())
		)
	} // }}}

	/**
	 * Creates a comparison filter with the specified operator for string values
	 * @param operator One of: >, <, >=, <=, =, <>
	 */
	static DynamoFilter compare ( // {{{
		String name,
		String operator,
		String value
	) {
		compare (
			name,
			operator,
			fromS(value)
		)
	} // }}}

	static DynamoFilter compare ( // {{{
		String name,
		String operator,
		AttributeValue value
	) {
		PathResult processed = processForFilter(name)
		String nameRef = processed.nameRef
		Map<String, String> nameMap = processed.nameMap

		String safeOperator = operator.trim()
		String vph = ":val_${safeValueName(name)}"

		if (!['>', '<', '>=', '<=', '=', '<>'].contains(safeOperator))
			throw new IllegalArgumentException("Unsupported operator: ${operator}")

		String fe = "${nameRef} ${safeOperator} ${vph}"
		return new DynamoFilter (
			fe,
			nameMap,
			[(vph): value]
		)
	} // }}}

	// scalar comparison methods {{{
	static DynamoFilter greater(String name, Number value) {
		return compare(name, ">", value)
	}
	static DynamoFilter greater(String name, String value) {
		return compare(name, ">", value)
	}

	static DynamoFilter greaterOrEqual(String name, Number value) {
		return compare(name, ">=", value)
	}
	static DynamoFilter greaterOrEqual(String name, String value) {
		return compare(name, ">=", value)
	}

	static DynamoFilter less(String name, Number value) {
		return compare(name, "<", value)
	}
	static DynamoFilter less(String name, String value) {
		return compare(name, "<", value)
	}

	static DynamoFilter lessOrEqual(String name, Number value) {
		return compare(name, "<=", value)
	}
	static DynamoFilter lessOrEqual(String name, String value) {
		return compare(name, "<=", value)
	}
	// }}}

	/**
	 * Creates a comparison filter between two attributes
	 * @param name1 First attribute name
	 * @param operator One of: >, <, >=, <=, =, <>
	 * @param name2 Second attribute name to compare with
	 */
	static DynamoFilter compareAttributes ( // {{{
		String name1,
		String operator,
		String name2
	) {
		def bindings = new ExpressionBindings()
		String nameRef1 = bindings.path(name1, FILTER_ATTRIBUTE_PREFIX)
		String nameRef2 = bindings.path(name2, FILTER_ATTRIBUTE_PREFIX)
		String safeOperator = operator.trim()

		if (!['>', '<', '>=', '<=', '=', '<>'].contains(safeOperator))
			throw new IllegalArgumentException("Unsupported operator: ${operator}")

		return bindings.filter("${nameRef1} ${safeOperator} ${nameRef2}")
	} // }}}

	// attributes comparison methods {{{
	/**
	 * Creates an "attribute greater than other attribute" comparison filter
	 */
	static DynamoFilter attributeGreaterThan(String name1, String name2) {
		compareAttributes(name1, ">", name2)
	}

	/**
	 * Creates an "attribute greater than or equal to other attribute" comparison filter
	 */
	static DynamoFilter attributeGreaterOrEqual(String name1, String name2) {
		compareAttributes(name1, ">=", name2)
	}

	/**
	 * Creates an "attribute less than other attribute" comparison filter
	 */
	static DynamoFilter attributeLessThan(String name1, String name2) {
		compareAttributes(name1, "<", name2)
	}

	/**
	 * Creates an "attribute less than or equal to other attribute" comparison filter
	 */
	static DynamoFilter attributeLessOrEqual(String name1, String name2) {
		compareAttributes(name1, "<=", name2)
	}

	/**
	 * Creates an "attribute equals other attribute" comparison filter
	 */
	static DynamoFilter attributeEquals(String name1, String name2) {
		compareAttributes(name1, "=", name2)
	}

	/**
	 * Creates an "attribute not equals other attribute" comparison filter
	 */
	static DynamoFilter attributeNotEquals(String name1, String name2) {
		compareAttributes(name1, "<>", name2)
	}
	// }}}

	/**
	 * Creates a filter checking if an attribute's value is in a list of string values
	 * @param name The attribute name
	 * @param values The list of string values to check against
	 */
	static DynamoFilter matchAny ( // {{{
		String name,
		Number first,
		Number... rest
	) {
		List<Number> combined = [ first ] + rest.toList()
		return commonIn (
			name,
			combined.collect { Number n -> fromN(n.toString()) }
		)
	} // }}}

	static DynamoFilter matchAny ( // {{{
		String name,
		String first,
		String... rest
	) {
		List<String> combined = [ first ] + rest.toList()
		return commonIn (
			name,
			combined.collect { String s -> fromS(s) }
		)
	} // }}}

	private static DynamoFilter commonIn ( // {{{
		String name,
		List<AttributeValue> values
	) {
		PathResult processed = processForFilter(name)
		String nameRef = processed.nameRef
		Map<String, String> nameMap = processed.nameMap

		String safeName = safeValueName(name)

		List<String> placeholders           = []
		Map<String, AttributeValue> eValues = [:]

		values.eachWithIndex { AttributeValue av, int i ->
			String vph = ":val_${safeName}_${i}"
			placeholders << vph
			eValues[vph] = av
		}

		String fe = "${nameRef} IN (${placeholders.join(', ')})"

		return new DynamoFilter (
			fe,
			nameMap,
			eValues
		)
	} // }}}

	/**
	 * Creates a filter checking if an attribute's value is between two string values (inclusive)
	 * @param name The attribute name
	 * @param start The lower bound value (inclusive)
	 * @param end The upper bound value (inclusive)
	 */
	static DynamoFilter between ( // {{{
		String name,
		String start,
		String end
	) {
		return commonBetween (
			name,
			fromS(start),
			fromS(end)
		)
	} // }}}

	/**
	 * Creates a filter checking if an attribute's value is between two numeric values (inclusive)
	 * @param name The attribute name
	 * @param start The lower bound value (inclusive)
	 * @param end The upper bound value (inclusive)
	 */
	static DynamoFilter between ( // {{{
		String name,
		Number start,
		Number end
	) {
		return commonBetween (
			name,
			fromN(start.toString()),
			fromN(end.toString())
		)
	} // }}}

	static DynamoFilter commonBetween ( // {{{
		String name,
		AttributeValue start,
		AttributeValue end
	) {
		PathResult processed = processForFilter(name)
		String nameRef = processed.nameRef
		Map<String, String> nameMap = processed.nameMap

		String safeName = safeValueName(name)
		String vphStart = ":val_${safeName}_start"
		String vphEnd = ":val_${safeName}_end"
		String fe = "${nameRef} BETWEEN ${vphStart} AND ${vphEnd}"

		return new DynamoFilter (
			fe,
			nameMap,
			[
				(vphStart): start,
				(vphEnd): end
			]
		)
	} // }}}

	/**
	 * Negates this filter condition
	 */
	DynamoFilter not() { // {{{
		return new DynamoFilter (
			'NOT ' + grouped(expression),
			this.expressionNames,
			this.expressionValues
		)
	} // }}}

	DynamoFilter and(DynamoFilter first, DynamoFilter... rest) { // {{{
		combineMany('AND', [this, first] + rest.toList())
	} // }}}

	DynamoFilter or(DynamoFilter first, DynamoFilter... rest) { // {{{
		combineMany('OR', [this, first] + rest.toList())
	} // }}}

	static DynamoFilter every ( // {{{
		DynamoFilter a,
		DynamoFilter b,
		DynamoFilter... others
	) {
		combineMany('AND', [ a, b ] + others.toList())
	} // }}}

	static DynamoFilter any ( // {{{
		DynamoFilter a,
		DynamoFilter b,
		DynamoFilter... others
	) {
		combineMany('OR', [ a, b ] + others.toList())
	} // }}}

	private static DynamoFilter combineMany (
		String operator,
		List<DynamoFilter> filters
	) { // {{{
		def bindings = new ExpressionBindings()
		List<String> expressions = filters.collect { DynamoFilter filter ->
			grouped(bindings.bind(filter))
		}
		return bindings.filter(expressions.join(" $operator "))
	} // }}}

	String getExpression() { // {{{
		return expression
	} // }}}

	Map<String, String> getExpressionNames() { // {{{
		return expressionNames
	} // }}}

	Map<String, AttributeValue> getExpressionValues() { // {{{
		return expressionValues
	} // }}}

	// Only outer operators change precedence. Parentheses can delimit them without spaces.
	private static String grouped(String expression) {
		def tokens = LOGICAL_TOKENS.matcher(expression)
		int depth = 0
		while (tokens.find()) {
			String token = tokens.group()
			if (token == '(')
				depth++
			else if (token == ')')
				depth--
			else if (depth == 0)
				return '(' + expression + ')'
		}
		return expression
	}

}
// vim: fdm=marker
