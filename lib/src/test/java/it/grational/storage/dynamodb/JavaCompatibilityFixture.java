package it.grational.storage.dynamodb;

import it.grational.storage.DbMapper;
import java.util.List;
import java.util.Map;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

public final class JavaCompatibilityFixture {
	private JavaCompatibilityFixture() {}

	public static final class Metrics implements DynamoStorable {
		private Map<String, Integer> counts;
		private float rate;

		public void setCounts(Map<String, Integer> counts) { this.counts = counts; }
		public void setRate(float rate) { this.rate = rate; }
		public float getRate() { return rate; }
		public int count(String key) { return counts.get(key); }

		@Override
		public DynamoDbMapper impress(DynamoDbMapper mapper, boolean versioned) {
			return mapper.with("rate", rate)
				.withItem("counts", new DynamoMap(new java.util.LinkedHashMap<>(counts)), versioned);
		}
	}

	public static final class JavaBean implements DynamoStorable {
		private String id;
		private String name;
		private int score;

		public JavaBean() {}

		public JavaBean(String id, String name, int score) {
			this.id = id;
			this.name = name;
			this.score = score;
		}

		public String getId() {
			return id;
		}

		public void setId(String id) {
			this.id = id;
		}

		public String getName() {
			return name;
		}

		public void setName(String name) {
			this.name = name;
		}

		public int getScore() {
			return score;
		}

		public void setScore(int score) {
			this.score = score;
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

	public static DynamoDbMapper chainMapper(DynamoDbMapper mapper) {
		return mapper
			.with("id", "user-1", FieldType.PARTITION_KEY)
			.with("name", "Ada")
			.with("age", 42)
			.with("active", true)
			.withNull("nickname")
			.remove("obsolete");
	}

	public static DynamoDbMapper addCollections(
		DynamoDbMapper mapper,
		List<JavaBean> beans,
		List<DynamoMapper> mappers
	) {
		return mapper
			.withItems("beans", beans)
			.withMappers("mappers", mappers);
	}

	public static DynamoDbMapper addNestedItem(
		DynamoDbMapper mapper,
		JavaBean bean
	) {
		return mapper.withItem("bean", bean);
	}

	public static Map<String, Object> asMap(DynamoMap map) {
		map.put("fromJava", true);
		return map;
	}

	public static void checkBuilders(DynamoDb db, String table, KeyFilter key) {
		GetItemBuilder<DynamoMap> original = db.getItem(table, key).consistent().fields("id", "score");
		GetItemBuilder<JavaBean> view = original.returning(JavaBean.class);
		DynamoMap row = original.get();
		JavaBean bean = view.get();
		if (!row.get("id").equals(bean.getId()) || bean.getName() != null || bean.getScore() != 1)
			throw new AssertionError("The typed projection lost its fields or affected its source");

		List<DynamoMap> all = db.scan(table).list();
		List<JavaBean> filtered = db.scan(table).filter(DynamoFilter.match("score", 1))
			.limit(1).take(1).returning(JavaBean.class).list();
		List<JavaBean> matches = db.query(table, key).fields("id").returning(JavaBean.class).list();
		if (all.size() != 2 || filtered.size() != 1 || filtered.get(0).getScore() != 1 ||
				matches.size() != 1 || matches.get(0).getName() != null)
			throw new AssertionError("Lost result type or builder options");

		db.updateItem(table, new DynamoMapper().with("id", bean.getId()).with("score", 2));
		db.transaction().update(table, key, new DynamoMapper().with("score", 3), DynamoFilter.match("score", 2)).commit();
	}

	/** Debits a budget only while its account is active and its price list is at the version read. */
	public static void debitWhileActive(
		DynamoDb db,
		String accounts,
		String priceLists,
		String budgets,
		int priceListVersion
	) {
		DynamoMapper read = new DynamoMapper().withVersion("v", priceListVersion, true);
		DynamoMapper changes = new DynamoMapper();
		changes.with("amount", 90);
		Transaction tx = db.transaction();
		tx.check(accounts, KeyFilter.of("id", "account-1"), DynamoFilter.match("status", "ACTIVE"));
		tx.check(priceLists, KeyFilter.of("id", "list-1"), read);
		tx.update(budgets, KeyFilter.of("id", "budget-1"), changes, DynamoFilter.match("amount", 100));
		tx.commit();
	}

	public static List<JavaBean> latest(DynamoDb db, KeyFilter key) {
		return db.query("orders", key, JavaBean.class)
			.backward()
			.limit(2)
			.take(3)
			.list();
	}

	public static KeyFilter keyFilter() {
		return KeyFilter
			.partition("id", "user-1")
			.sort("createdAt", 10)
			.build();
	}

	public static DynamoDbMapper impressMap(
		DynamoMap item,
		DbMapper<AttributeValue, Object> mapper
	) {
		return item.impress(mapper);
	}

	public static DbMapper<AttributeValue, Object> genericMapper(
		JavaBean bean
	) {
		return bean.impress(new DynamoMapper(), true);
	}
}
