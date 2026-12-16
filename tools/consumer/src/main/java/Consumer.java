import groovy.lang.GroovySystem;
import it.grational.storage.Storable;
import it.grational.storage.dynamodb.DynamoDb;
import it.grational.storage.dynamodb.DynamoDbMapper;
import it.grational.storage.dynamodb.DynamoMapper;
import it.grational.storage.dynamodb.DynamoStorable;
import it.grational.storage.dynamodb.Transaction;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsRequest;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsResponse;

public final class Consumer implements DynamoStorable {
	@Override
	public DynamoDbMapper impress(DynamoDbMapper mapper, boolean versioned) {
		return mapper.with("id", "sample").with("amount", 42);
	}

	public static void main(String[] args) {
		String java = System.getProperty("java.specification.version").replaceFirst("^1\\.", "");
		if (!java.equals(args[1]) || !GroovySystem.getVersion().equals(args[0]))
			throw new AssertionError("Unexpected Java or Groovy version");

		Storable<AttributeValue, Object> item = new Consumer();
		Map<String, AttributeValue> mapped = item.impress(new DynamoMapper(), true).storer();
		if (!"42".equals(mapped.get("amount").n()))
			throw new AssertionError("Java mapper bridge failed");

		List<TransactWriteItemsRequest> writes = new ArrayList<>();
		DynamoDbClient client = (DynamoDbClient) Proxy.newProxyInstance(
			Consumer.class.getClassLoader(), new Class<?>[] { DynamoDbClient.class },
			(proxy, method, parameters) -> {
				if (!method.getName().equals("transactWriteItems"))
					throw new AssertionError(method);
				writes.add((TransactWriteItemsRequest) parameters[0]);
				return TransactWriteItemsResponse.builder().build();
			}
		);
		Transaction tx = new DynamoDb(client).transaction("replay").put("orders", item);
		tx.commit();
		tx.commit();
		if (writes.size() != 2 || writes.get(0) != writes.get(1) ||
			!writes.get(0).transactItems().get(0).put().item().equals(mapped))
			throw new AssertionError("Frozen write or replay failed");
		System.out.println("Java " + java + ", Groovy " + GroovySystem.getVersion());
	}
}
