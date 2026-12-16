package it.grational.storage.dynamodb;

public record JavaRecord(
	String id,
	String name,
	long score
) implements DynamoStorable {
	@Override
	public DynamoDbMapper impress(
		DynamoDbMapper mapper,
		boolean versioned
	) {
		return mapper
			.with("id", id, FieldType.PARTITION_KEY)
			.with("name", name)
			.with("score", score);
	}
}
