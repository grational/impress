import groovy.lang.GroovySystem;
import it.grational.storage.DbMapper;
import it.grational.storage.Storable;
import it.grational.storage.dynamodb.DynamoDb;
import it.grational.storage.dynamodb.DynamoDbMapper;
import it.grational.storage.dynamodb.DynamoFilter;
import it.grational.storage.dynamodb.DynamoMapper;
import it.grational.storage.dynamodb.DynamoMap;
import it.grational.storage.dynamodb.GetItemBuilder;
import it.grational.storage.dynamodb.KeyFilter;
import it.grational.storage.dynamodb.DynamoStorable;
import it.grational.storage.dynamodb.Transaction;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsRequest;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsResponse;

public final class Consumer implements DynamoStorable {
	@Override
	public DynamoDbMapper impress(DynamoDbMapper mapper, boolean versioned) {
		return mapper.with("id", "sample").with("amount", 42);
	}

	private static final class Order implements Storable {
		@Override
		public <S, B> DbMapper<S, B> impress(DbMapper<S, B> mapper, boolean versioned) {
			return mapper.with("id", "order")
				.withVersion("revision", 2, versioned)
				.withItem("line", new Consumer(), versioned);
		}
	}

	public static void main(String[] args) {
		String java = System.getProperty("java.specification.version").replaceFirst("^1\\.", "");
		if (!java.equals(args[1]) || !GroovySystem.getVersion().equals(args[0]))
			throw new AssertionError("Unexpected Java or Groovy version");

		Storable item = new Consumer();
		Map<String, AttributeValue> mapped = item.impress(new DynamoMapper(), true).storer();
		if (!"42".equals(mapped.get("amount").n()))
			throw new AssertionError("Java mapper bridge failed");

		List<TransactWriteItemsRequest> writes = new ArrayList<>();
		DynamoDbClient client = (DynamoDbClient) Proxy.newProxyInstance(
			Consumer.class.getClassLoader(), new Class<?>[] { DynamoDbClient.class },
			(proxy, method, parameters) -> {
				if (method.getName().equals("getItem"))
					return GetItemResponse.builder().item(mapped).build();
				if (!method.getName().equals("transactWriteItems"))
					throw new AssertionError(method);
				writes.add((TransactWriteItemsRequest) parameters[0]);
				return TransactWriteItemsResponse.builder().build();
			}
		);
		DynamoDb db = new DynamoDb(client);
		GetItemBuilder<DynamoMap> read = db.getItem("orders", KeyFilter.of("id", "sample"));
		Consumer typed = read.returning(Consumer.class).get();
		DynamoMap original = read.get();
		if (typed == null || !"sample".equals(original.get("id")))
			throw new AssertionError("Java builder changed its original result type");

		DynamoMapper changes = new DynamoMapper().with("amount", 90).remove("obsolete");
		if (!changes.updateExpression().contains("REMOVE"))
			throw new AssertionError("Java mapper chain lost the removal");

		DynamoMapper revision = new DynamoMapper().withVersion("v", 0, true);
		Transaction tx = db.transaction("replay").put("orders", new Order())
			.check("accounts", KeyFilter.of("id", "sample"), DynamoFilter.match("active", true))
			.check("prices", KeyFilter.of("id", "list"), revision);
		tx.commit();
		revision.remove("obsolete");
		tx.commit();
		if (writes.size() != 2 || writes.get(0) != writes.get(1))
			throw new AssertionError("Frozen write or replay failed");
		Map<String, AttributeValue> saved = writes.get(0).transactItems().get(0).put().item();
		if (!saved.get("line").m().equals(mapped) || !"3".equals(saved.get("revision").n()))
			throw new AssertionError("Portable parent or nested DynamoDB item was lost");
		if (!writes.get(0).transactItems().get(1).conditionCheck().tableName().equals("accounts")
				|| !writes.get(0).transactItems().get(2).conditionCheck().conditionExpression().contains("attribute_exists("))
			throw new AssertionError("Transaction checks were lost");
		System.out.println("Java " + java + ", Groovy " + GroovySystem.getVersion());
	}
}
