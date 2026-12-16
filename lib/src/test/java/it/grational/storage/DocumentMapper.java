package it.grational.storage;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** In-memory test implementation using ordinary Java values. */
public final class DocumentMapper implements DbMapper<Object, Object> {
	private final Map<String, Object> fields = new LinkedHashMap<>();
	private String versionKey;
	private Number version;

	private DocumentMapper field(String key, Object value) {
		if (value != null)
			fields.put(key, value);
		return this;
	}

	@Override
	public DocumentMapper with(String key, String value) {
		return field(key, value);
	}

	@Override
	public DocumentMapper with(String key, Number value) {
		return field(key, value);
	}

	@Override
	public DocumentMapper with(String key, boolean value) {
		return field(key, value);
	}

	@Override
	public DocumentMapper with(String key, String... values) {
		return field(key, Arrays.asList(values));
	}

	@Override
	public DocumentMapper with(String key, Number... values) {
		return field(key, Arrays.asList(values));
	}

	@Override
	public DocumentMapper withVersion(String key, Number value, boolean versioned) {
		if (!versioned)
			return with(key, value);
		versionKey = key;
		version = value;
		return this;
	}

	@Override
	public DocumentMapper with(String key, DbMapper<Object, Object> mapper, boolean versioned) {
		return mapper == null ? this : field(key, mapper.storer(versioned));
	}

	@Override
	public DocumentMapper withItem(String key, Storable item, boolean versioned) {
		return item == null ? this : with(key, item.impress(new DocumentMapper(), versioned), versioned);
	}

	@Override
	public DocumentMapper with(String key, boolean versioned, Storable... items) {
		List<Map<String, Object>> children = new ArrayList<>();
		for (Storable item : items)
			if (item != null)
				children.add(item.impress(new DocumentMapper(), versioned).storer(versioned));
		return children.isEmpty() ? this : field(key, children);
	}

	@Override
	@SafeVarargs
	public final DocumentMapper with(String key, boolean versioned, DbMapper<Object, Object>... mappers) {
		List<Map<String, Object>> children = new ArrayList<>();
		for (DbMapper<Object, Object> mapper : mappers)
			if (mapper != null)
				children.add(mapper.storer(versioned));
		return children.isEmpty() ? this : field(key, children);
	}

	@Override
	public Map<String, Object> storer(boolean includeVersion) {
		Map<String, Object> result = new LinkedHashMap<>(fields);
		if (includeVersion && versionKey != null)
			result.put(versionKey, version);
		return result;
	}

	@Override
	public Map<String, Object> builder(boolean includeVersion) {
		return storer(includeVersion);
	}
}
