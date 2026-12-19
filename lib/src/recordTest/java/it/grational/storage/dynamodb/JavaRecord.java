package it.grational.storage.dynamodb;

import it.grational.storage.DbMapper;
import it.grational.storage.Storable;
import java.util.List;
import java.util.Set;
import java.util.Map;

public record JavaRecord(
	String id,
	String name,
	long score
) implements DynamoStorable {
	public record Results(Map<String, List<Integer>> scores, Map<String, JavaRecord> members) {}

	public record Scores(List<Integer> scores) implements DynamoStorable {
		@Override
		public DynamoDbMapper impress(DynamoDbMapper mapper, boolean versioned) {
			return mapper.with("scores", scores.toArray(new Number[0]));
		}
	}

	public record Wrapper(Map<String, Object> info) implements DynamoStorable {
		@Override
		public DynamoDbMapper impress(DynamoDbMapper mapper, boolean versioned) {
			return mapper.withItem("info", new DynamoMap(info), versioned);
		}
	}

	public record Team(JavaRecord lead, List<JavaRecord> members, Set<JavaRecord> reviewers)
		implements Storable {
		@Override
		public <S, B> DbMapper<S, B> impress(DbMapper<S, B> mapper, boolean versioned) {
			return mapper.withItem("lead", lead, versioned)
				.withItems("members", versioned, members)
				.withItems("reviewers", versioned, reviewers);
		}
	}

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
