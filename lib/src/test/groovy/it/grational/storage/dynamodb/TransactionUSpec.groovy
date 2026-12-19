package it.grational.storage.dynamodb

import spock.lang.Specification
import software.amazon.awssdk.core.exception.SdkClientException
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.*

class TransactionUSpec extends Specification {
	static class Item extends Dynable {
		String id
		int amount
		Item(Map data) { super(data); id = data.id; amount = data.amount }
		protected it.grational.storage.DbMapper inpress(DynamoMapper mapper) {
			mapper.with('id', id).with('amount', amount)
		}
	}
	def client = Mock(DynamoDbClient)
	def dynamo = new DynamoDb(client)

	def 'a single put uses PutItem and carries the same revision guard as a transaction'() {
		given:
			def item = new Item([id: 'one', v: version, amount: 10])
			def put = TransactionItems.put('budgets', item, versioned).put()

		when:
			dynamo.putItem('budgets', item, versioned)

		then:
			1 * client.putItem({ PutItemRequest request ->
				request.tableName() == 'budgets' && request.item() == put.item() &&
					request.conditionExpression() == put.conditionExpression() &&
					request.expressionAttributeNames() == put.expressionAttributeNames() &&
					request.expressionAttributeValues() == put.expressionAttributeValues() &&
					request.item().v.n() == stored
			} as PutItemRequest) >> PutItemResponse.builder().build()
			0 * client._

		where:
			version | versioned | stored
			0       | true      | '1'
			3       | true      | '4'
			3       | false     | '3'
	}

	def 'plain items use one unconditional put and explicit transactions still use a transaction'() {
		given:
			def item = new DynamoMap(id: 'a', v: 42)

		when:
			dynamo.putItem('orders', item)
			dynamo.transaction().put('orders', item).commit()

		then:
			1 * client.putItem({ PutItemRequest request ->
				!request.conditionExpression() && !request.hasExpressionAttributeNames() &&
					!request.hasExpressionAttributeValues() && request.item().v.n() == '42'
			} as PutItemRequest)
			1 * client.transactWriteItems(_ as TransactWriteItemsRequest)
			0 * client._
	}

	def 'a single put retains the #code cancellation reason and the original failure'() {
		given:
			def failure = builder.message('rejected').requestId('request-1').statusCode(400).build()

		when:
			dynamo.putItem('budgets', new Item([id: 'one', v: 3, amount: 10]))

		then:
			1 * client.putItem(_ as PutItemRequest) >> { throw failure }
			def error = thrown(TransactionCanceledException)
			error.cancellationReasons()*.code() == [code]
			error.message.contains(code)
			error.requestId() == 'request-1'
			error.statusCode() == 400
			error.cause.is(failure)

		where:
			builder                                   | code
			ConditionalCheckFailedException.builder() | 'ConditionalCheckFailed'
			TransactionConflictException.builder()    | 'TransactionConflict'
	}

	def 'putItems keeps transaction batches including the final singleton'() {
		given:
			def sizes = []

		when:
			dynamo.putItems('orders', (1..26).collect { new DynamoMap(id: it) })

		then:
			2 * client.transactWriteItems(_ as TransactWriteItemsRequest) >> { TransactWriteItemsRequest request ->
				sizes << request.transactItems().size()
				TransactWriteItemsResponse.builder().build()
			}
			0 * client._
			sizes == [25, 1]
	}

	def 'a single put propagates an uncertain response without retrying it'() {
		given:
			def failure = SdkClientException.create('Connection lost')

		when:
			dynamo.putItem('orders', new DynamoMap(id: 'one'))

		then:
			1 * client.putItem(_ as PutItemRequest) >> { throw failure }
			0 * client._
			def error = thrown(SdkClientException)
			error.is(failure)
	}

	def 'one frozen request spans tables and retries without incrementing versions again'() {
		given:
		def item = new Item([id: 'one', v: 3, amount: 10])
		def tx = dynamo.transaction('operation').put('budgets', [item]).put('journal', [new DynamoMap([id: 'entry'])])
		def requests = []

		when:
		tx.commit()
		item.amount = 99
		tx.commit()

		then:
		2 * client.transactWriteItems(_ as TransactWriteItemsRequest) >> { TransactWriteItemsRequest request ->
			requests << request
			TransactWriteItemsResponse.builder().build()
		}
		requests[0].is(requests[1])
		requests[0].clientRequestToken() == 'operation'
		requests[0].transactItems()*.put()*.tableName() == ['budgets', 'journal']
		requests[0].transactItems()[0].put().item().v.n() == '4'
		requests[1].transactItems()[0].put().item().amount.n() == '10'

		when:
		tx.put('budgets', item)
		then:
		thrown(IllegalStateException)
	}

	def 'an uncertain submission propagates and can only replay the frozen request'() {
		given:
		def item = new Item([id: 'one', v: 3, amount: 10])
		def tx = dynamo.transaction('uncertain').put('budgets', item)
		def failure = SdkClientException.create('Connection lost')
		TransactWriteItemsRequest submitted

		when:
		tx.commit()

		then:
		1 * client.transactWriteItems(_ as TransactWriteItemsRequest) >> { TransactWriteItemsRequest request ->
			submitted = request
			throw failure
		}
		def error = thrown(SdkClientException)
		error.is(failure)

		when:
		tx.put('journal', new DynamoMap([id: 'entry']))

		then:
		thrown(IllegalStateException)

		when:
		item.amount = 99
		tx.commit()

		then:
		1 * client.transactWriteItems({ request ->
			request.is(submitted) &&
				request.clientRequestToken() == 'uncertain' &&
				request.transactItems()[0].put().item().amount.n() == '10'
		} as TransactWriteItemsRequest) >> TransactWriteItemsResponse.builder().build()
	}

	def 'oversized transaction fails without sending any fragment'() {
		when:
		dynamo.transaction('large').put('budgets', (1..101).collect { new DynamoMap([id: "$it"]) }).commit()
		then:
		thrown(IllegalArgumentException)
		0 * client.transactWriteItems(_ as TransactWriteItemsRequest)
	}

	def 'a check counts towards the 100 action limit'() {
		when:
		dynamo.transaction('too-many')
			.check('accounts', KeyFilter.of('id', 'one'), DynamoFilter.match('active', true))
			.put('budgets', (1..100).collect { new DynamoMap(id: it) })
			.commit()

		then:
		thrown(IllegalArgumentException)
		0 * client._
	}

	def 'consistent reads are opt in'() {
		when:
		dynamo.getItem('budgets', KeyFilter.of('id', 'one')).consistent().get()
		dynamo.getItem('budgets', KeyFilter.of('id', 'one')).get()
		then:
		1 * client.getItem({ it.consistentRead() == true } as GetItemRequest) >> GetItemResponse.builder().build()
		1 * client.getItem({ !it.consistentRead() } as GetItemRequest) >> GetItemResponse.builder().build()
	}

	def 'a check adds a read-only condition on another item to the same request'() {
		when:
		dynamo.transaction('debit')
			.check('accounts', KeyFilter.of('id', 'account-1'), DynamoFilter.match('status', 'ACTIVE'))
			.update('budgets', KeyFilter.of('id', 'budget-1'), new DynamoMapper().with('amount', 90), DynamoFilter.match('amount', 100))
			.commit()

		then:
		1 * client.transactWriteItems({ TransactWriteItemsRequest request ->
			def check = request.transactItems()[0].conditionCheck()
			request.transactItems()[0].put() == null && request.transactItems()[0].update() == null &&
				check.tableName() == 'accounts' &&
				check.key() == [id: AttributeValue.fromS('account-1')] &&
				check.conditionExpression() == '#attr_status = :val_status' &&
				check.expressionAttributeNames() == ['#attr_status': 'status'] &&
				check.expressionAttributeValues() == [':val_status': AttributeValue.fromS('ACTIVE')] &&
				request.transactItems()[1].update().tableName() == 'budgets'
		} as TransactWriteItemsRequest) >> TransactWriteItemsResponse.builder().build()
	}

	def 'a versioned check requires revision #revision without advancing it'() {
		given:
		def read = new DynamoMapper().withVersion('v', revision, true)

		when:
		dynamo.transaction('priced')
			.check('price_lists', KeyFilter.of('id', 'list-1'), read)
			.check('price_lists', KeyFilter.of('id', 'list-2'), read, DynamoFilter.match('currency', 'EUR'))
			.commit()

		then:
		1 * client.transactWriteItems({ TransactWriteItemsRequest request ->
			def versionOnly = request.transactItems()[0].conditionCheck()
			def withCondition = request.transactItems()[1].conditionCheck()
			versionOnly.conditionExpression() == expected &&
				versionOnly.expressionAttributeNames() == names &&
				versionOnly.expressionAttributeValues() == [':current_v': AttributeValue.fromN(revision.toString())] &&
				withCondition.conditionExpression() == combined &&
				withCondition.expressionAttributeValues().keySet() == [':val_currency', ':current_v'] as Set
		} as TransactWriteItemsRequest) >> TransactWriteItemsResponse.builder().build()
		read.version() == [v: AttributeValue.fromN(revision.toString())]

		where:
		revision | names                      | expected
		7        | ['#v': 'v']                | '#v = :current_v'
		0        | ['#v': 'v', '#pk': 'id']   | 'attribute_exists(#pk) AND (attribute_not_exists(#v) OR #v = :current_v)'
		combined = '#attr_currency = :val_currency AND ' + (revision == 0 ? '(' + expected + ')' : expected)
	}

	def 'a versioned check is refused at commit with #reason'() {
		when:
		dynamo.transaction('invalid').check('accounts', KeyFilter.of('id', 'account-1'), revision, null).commit()

		then:
		def error = thrown(IllegalArgumentException)
		error.message == message
		0 * client.transactWriteItems(_ as TransactWriteItemsRequest)

		where:
		reason                      | revision                                                            || message
		'a mapper without version'  | new DynamoMapper().with('status', 'ACTIVE')                         || 'A versioned check needs a mapper with a version field'
		'fields beside the version' | new DynamoMapper().withVersion('v', 3, true).with('status', 'ACTIVE') || 'A check reads only the version field of its mapper'
		'a pending removal'         | new DynamoMapper().withVersion('v', 3, true).remove('status')         || 'A check reads only the version field of its mapper'
	}

	def 'a check without a condition is refused at commit'() {
		when:
		checkWithoutCondition(dynamo).commit()

		then:
		def error = thrown(IllegalArgumentException)
		error.message == 'A check needs a condition'
		0 * client.transactWriteItems(_ as TransactWriteItemsRequest)
	}

	// Static compilation picks the overload that takes a filter, as a Java caller would.
	@groovy.transform.CompileStatic
	private static Transaction checkWithoutCondition(DynamoDb dynamo) {
		return dynamo.transaction('invalid').check('accounts', KeyFilter.of('id', 'account-1'), (DynamoFilter) null)
	}

	def 'delete and attribute removal carry their conditions in the same transaction'() {
		when:
		dynamo.transaction('repair')
			.delete('journal', KeyFilter.of('id', 'entry'), DynamoFilter.match('v', 2))
			.update('products', KeyFilter.of('id', 'product'), new DynamoMapper().remove('activationStatus'), DynamoFilter.match('activation', '2026-11-02'))
			.commit()
		then:
		1 * client.transactWriteItems({ request ->
			request.transactItems()[0].delete().conditionExpression() &&
			request.transactItems()[1].update().updateExpression().startsWith('REMOVE') &&
			request.transactItems()[1].update().conditionExpression()
		} as TransactWriteItemsRequest) >> TransactWriteItemsResponse.builder().build()
	}
}
