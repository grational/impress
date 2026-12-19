package it.grational.storage.dynamodb

import groovy.transform.CompileStatic
import it.grational.storage.Storable
import software.amazon.awssdk.services.dynamodb.model.*

/** Conversion only: no network calls and no mutation of domain objects. */
@CompileStatic
class TransactionItems {
	static TransactWriteItem put(String table, Storable item, boolean versioned) {
		DynamoMapper mapper = item.impress(new DynamoMapper(), versioned) as DynamoMapper
		def put = Put.builder().tableName(table)
		if (mapper.hasVersion()) {
			put.conditionExpression(mapper.versionCondition())
				.expressionAttributeNames(mapper.versionNames()).expressionAttributeValues(mapper.versionValues())
			mapper.incrementVersion()
		}
		return TransactWriteItem.builder().put(put.item(mapper.storer(false)).build()).build()
	}

	static TransactWriteItem put(String table, Storable item, DynamoFilter condition) {
		def put = Put.builder().tableName(table).item(item.impress(new DynamoMapper(), false).storer())
			.conditionExpression(condition.expression)
		if (condition.expressionNames)
			put.expressionAttributeNames(condition.expressionNames)
		if (condition.expressionValues)
			put.expressionAttributeValues(condition.expressionValues)
		return TransactWriteItem.builder().put(put.build()).build()
	}

	static TransactWriteItem delete(String table, KeyFilter key, DynamoFilter condition) {
		def deletion = Delete.builder().tableName(table).key(key.exactKey())
			.conditionExpression(condition.expression)
		if (condition.expressionNames)
			deletion.expressionAttributeNames(condition.expressionNames)
		if (condition.expressionValues)
			deletion.expressionAttributeValues(condition.expressionValues)
		return TransactWriteItem.builder().delete(deletion.build()).build()
	}

	static TransactWriteItem update(String table, KeyFilter key, DynamoMapper changes, DynamoFilter condition) {
		def bindings = new ExpressionBindings()
		def guard = changes.hasVersion() ? condition.and(changes.versionGuard()) : condition
		def update = Update.builder().tableName(table).key(key.exactKey())
			.conditionExpression(bindings.bind(guard))
			.updateExpression(changes.renderUpdate(bindings, true))
		if (bindings.names)
			update.expressionAttributeNames(bindings.names)
		if (bindings.values)
			update.expressionAttributeValues(bindings.values)
		return TransactWriteItem.builder().update(update.build()).build()
	}

	/** A read-only action: the transaction commits only if the condition holds on that item. */
	static TransactWriteItem check(String table, KeyFilter key, DynamoFilter condition) {
		if (condition == null)
			throw new IllegalArgumentException('A check needs a condition')
		return conditionCheck(table, key, condition)
	}

	/**
	 * A read-only action that requires the revision marked in {@code revision}, with the same
	 * rules as a versioned update, and the optional condition. The revision is not advanced.
	 */
	static TransactWriteItem check(String table, KeyFilter key, DynamoMapper revision, DynamoFilter condition) {
		if (revision == null || !revision.hasVersion())
			throw new IllegalArgumentException('A versioned check needs a mapper with a version field')
		if (revision.storer(false))
			throw new IllegalArgumentException('A check reads only the version field of its mapper')
		DynamoFilter guard = revision.versionGuard()
		return conditionCheck(table, key, condition != null ? condition.and(guard) : guard)
	}

	private static TransactWriteItem conditionCheck(String table, KeyFilter key, DynamoFilter condition) {
		def bindings = new ExpressionBindings()
		def check = ConditionCheck.builder().tableName(table).key(key.exactKey())
			.conditionExpression(bindings.bind(condition))
		if (bindings.names)
			check.expressionAttributeNames(bindings.names)
		if (bindings.values)
			check.expressionAttributeValues(bindings.values)
		return TransactWriteItem.builder().conditionCheck(check.build()).build()
	}
}
