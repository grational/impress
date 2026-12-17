package it.grational.storage.dynamodb

import groovy.transform.CompileStatic
import groovy.transform.PackageScope
import java.util.regex.Pattern
import software.amazon.awssdk.services.dynamodb.model.AttributeValue

/** A single namespace for all expressions sent in one request or transaction action. */
@CompileStatic
@PackageScope
final class ExpressionBindings {
	private static final Pattern TOKEN = Pattern.compile(/[#:][a-zA-Z0-9_]+/)
	final Map<String, String> names = [:]
	final Map<String, AttributeValue> values = [:]

	String name(String preferred, String attribute) {
		String key = preferred
		int suffix = 1
		while (names.containsKey(key) && names[key] != attribute)
			key = preferred + '_' + suffix++
		names[key] = attribute
		return key
	}

	String value(String preferred, AttributeValue attribute) {
		String key = preferred
		int suffix = 1
		while (values.containsKey(key))
			key = preferred + '_' + suffix++
		values[key] = attribute
		return key
	}

	/** Translate whole tokens once, including repeated references inside custom filters. */
	String bind(DynamoFilter filter) {
		Map<String, String> refs = [:]
		def matcher = TOKEN.matcher(filter.expression)
		def result = new StringBuffer()
		while (matcher.find()) {
			String token = matcher.group()
			if (!refs.containsKey(token)) {
				if (token.startsWith('#') && filter.expressionNames.containsKey(token))
					refs[token] = name(token, filter.expressionNames[token])
				else if (token.startsWith(':') && filter.expressionValues.containsKey(token))
					refs[token] = value(token, filter.expressionValues[token])
				else
					throw new IllegalArgumentException("Unbound expression reference $token")
			}
			matcher.appendReplacement(result, refs[token])
		}
		return matcher.appendTail(result).toString()
	}

	String path(String path, String prefix = '#') {
		return NestedPathProcessor.render(path, prefix, this)
	}

	String projection(List<String> fields, boolean literal = false) {
		return fields.collect { String field ->
			literal ? name('#key', field) : path(field)
		}.join(', ')
	}

	DynamoFilter filter(String expression) {
		return new DynamoFilter(expression, names, values)
	}
}
