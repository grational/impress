package it.grational.storage.dynamodb

import groovy.transform.CompileStatic
import groovy.transform.PackageScope

/**
 * Utility class for handling nested attribute paths in DynamoDB expressions.
 * Provides methods for processing nested field paths in DynamoDB expressions,
 * generating proper placeholders, and maintaining attribute mappings.
 */
@CompileStatic
class NestedPathProcessor {
	/**
	 * Prefix used for attribute name placeholders in expression attribute names for DynamoFilter
	 */
	static final String FILTER_ATTRIBUTE_PREFIX = "#attr_"

	/**
	 * Prefix used for attribute name placeholders in expression attribute names for KeyFilter
	 */
	static final String KEY_ATTRIBUTE_PREFIX = "#"

	/**
	 * Prefix used for attribute value placeholders in expression attribute values
	 */
	static final String VALUE_PREFIX = ":val_"

	/**
	 * Result class for processNestedPath operations
	 */
	static class PathResult {
		String nameRef
		Map<String, String> nameMap
	}

	/**
	 * Processes a possibly nested field path using dot notation for DynamoFilter
	 * and returns the proper expression attribute name reference
	 * along with the attribute name mappings
	 *
	 * @param path The field path, possibly with dot notation (e.g. "user.address.zipcode")
	 * @return A PathResult with nameRef and nameMap properties
	 */
	static PathResult processForFilter(String path) {
		return processNestedPath(path, FILTER_ATTRIBUTE_PREFIX)
	}

	/**
	 * Processes a possibly nested field path using dot notation for KeyFilter
	 * and returns the proper expression attribute name reference
	 * along with the attribute name mappings
	 *
	 * @param path The field path, possibly with dot notation (e.g. "user.address.zipcode")
	 * @return A PathResult with nameRef and nameMap properties
	 */
	static PathResult processForKey(String path) {
		return processNestedPath(path, KEY_ATTRIBUTE_PREFIX)
	}

	/**
	 * Core implementation of nested path processing
	 */
	private static PathResult processNestedPath(String path, String prefix) {
		def bindings = new ExpressionBindings()
		String ref = path == null ? '' : render(path, prefix, bindings)
		return new PathResult(nameRef: ref, nameMap: bindings.names)
	}

	/** Only bracketed integers are indices. An escaped dot belongs to the attribute. */
	@PackageScope
	static String render(String path, String prefix, ExpressionBindings bindings) {
		List<String> refs = []
		for (String part : path.split(/(?<!\\)\./, -1)) {
			def segment = part =~ /^([^\[\]]+)((?:\[\d+\])*)$/
			if (!segment.matches())
				throw new IllegalArgumentException("Invalid document path: $path")
			String attribute = segment.group(1).replace('\\.', '.')
			String ref = bindings.name(prefix + (sanitize(attribute) ?: '_'), attribute)
			refs.add(ref + segment.group(2))
		}
		return refs.join('.')
	}

	/**
	 * Sanitizes field names by removing special characters
	 * @param name The attribute name to sanitize
	 * @return A sanitized version of the name suitable for use in expression placeholders
	 */
	static String sanitize(String name) {
		return name?.replaceAll(/[^a-zA-Z0-9_]/,'') ?: ''
	}

	/**
	 * Generates a safe placeholder value name for the attribute
	 * that removes dots and other special characters
	 * @param path The attribute path
	 * @return A sanitized string suitable for use in value placeholders
	 */
	static String safeValueName(String path) {
		return sanitize(path)
	}

	/**
	 * Creates a value placeholder for a given attribute path
	 * @param path The attribute path
	 * @return A properly formatted value placeholder
	 */
	static String createValuePlaceholder(String path) {
		return "${VALUE_PREFIX}${safeValueName(path)}"
	}
}
