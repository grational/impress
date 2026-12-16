package it.grational.storage;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * Maps fields to stored values of type S and reconstructs values of type B.
 * Each nested item gets its own mapper for the same database.
 */
public interface DbMapper<S, B> {
	DbMapper<S, B> with(String key, String value);
	DbMapper<S, B> with(String key, Number value);
	DbMapper<S, B> with(String key, boolean value);
	DbMapper<S, B> with(String key, String... values);
	DbMapper<S, B> with(String key, Number... values);
	DbMapper<S, B> with(String key, DbMapper<S, B> mapper, boolean versioned);
	DbMapper<S, B> with(String key, boolean versioned, Storable... items);
	DbMapper<S, B> with(String key, boolean versioned, DbMapper<S, B>... mappers);

	/** Mark the current revision for optimistic locking, or write it as ordinary data when disabled. */
	DbMapper<S, B> withVersion(String key, Number value, boolean versioned);

	DbMapper<S, B> withItem(String key, Storable item, boolean versioned);

	default DbMapper<S, B> withItem(String key, Storable item) {
		return withItem(key, item, true);
	}

	default DbMapper<S, B> withItems(String key, boolean versioned, Iterable<? extends Storable> items) {
		if (items == null)
			return this;
		List<Storable> values = new ArrayList<>();
		items.forEach(values::add);
		return with(key, versioned, values.toArray(new Storable[0]));
	}

	default DbMapper<S, B> withItems(String key, Iterable<? extends Storable> items) {
		return withItems(key, true, items);
	}

	@SuppressWarnings("unchecked")
	default DbMapper<S, B> withMappers(String key, boolean versioned, Collection<? extends DbMapper<S, B>> mappers) {
		return mappers == null ? this : with(key, versioned, mappers.toArray(new DbMapper[0]));
	}

	default DbMapper<S, B> withMappers(String key, Collection<? extends DbMapper<S, B>> mappers) {
		return withMappers(key, true, mappers);
	}

	Map<String, S> storer(boolean includeVersion);

	default Map<String, S> storer() {
		return storer(true);
	}

	Map<String, B> builder(boolean includeVersion);

	default Map<String, B> builder() {
		return builder(true);
	}
}
