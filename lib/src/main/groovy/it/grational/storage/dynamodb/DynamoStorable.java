package it.grational.storage.dynamodb;

import it.grational.storage.DbMapper;
import it.grational.storage.Storable;

/** Opt in to DynamoDB-specific fields and operations. Portable models implement Storable directly. */
@FunctionalInterface
public interface DynamoStorable extends Storable {
	@Override
	@SuppressWarnings("unchecked")
	default <S, B> DbMapper<S, B> impress(DbMapper<S, B> mapper, boolean versioned) {
		if (!(mapper instanceof DynamoDbMapper))
			throw new IllegalArgumentException("DynamoStorable requires a DynamoDbMapper");
		// The check fixes S and B to the value types of DynamoDbMapper.
		return (DbMapper<S, B>) impress((DynamoDbMapper) mapper, versioned);
	}

	DynamoDbMapper impress(DynamoDbMapper mapper, boolean versioned);
}
