package it.grational.storage.dynamodb;

import it.grational.storage.DbMapper;
import it.grational.storage.Storable;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

/** Keep the default bridge callable from Java even with Groovy 3 and 4. */
@FunctionalInterface
public interface DynamoStorable extends Storable<AttributeValue, Object> {
	@Override
	default DynamoDbMapper impress(
		DbMapper<AttributeValue, Object> mapper,
		boolean versioned
	) {
		return impress((DynamoDbMapper) mapper, versioned);
	}

	DynamoDbMapper impress(DynamoDbMapper mapper, boolean versioned);
}
