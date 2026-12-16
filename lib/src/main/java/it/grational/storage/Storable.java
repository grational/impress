package it.grational.storage;

/** The caller chooses the stored and reconstructed value types for each impression. */
public interface Storable {
	<S, B> DbMapper<S, B> impress(DbMapper<S, B> mapper, boolean versioned);
}
