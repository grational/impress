package it.grational.storage.dynamodb

import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.QueryRequest
import software.amazon.awssdk.services.dynamodb.model.QueryResponse
import spock.lang.Specification

class QueryBuilderUSpec extends Specification {
	def client = Mock(DynamoDbClient)
	def db = new DynamoDb(client)
	def key = KeyFilter.of('customer', 'Ada')
	def first = [id: AttributeValue.fromS('first')]
	def second = [id: AttributeValue.fromS('second')]

	def 'filtered take uses the requested page size and maps only the requested matches'() {
		given:
			def invalid = [score: AttributeValue.fromN('2.5')]
			def page = QueryResponse.builder().items([first, invalid]).lastEvaluatedKey(second).build()

		when:
			def items = db.query('orders', 'byCustomer', key, JavaCompatibilityFixture.JavaBean)
				.filter(DynamoFilter.match('paid', true)).backward().limit(100).take(1).list()

		then:
			1 * client.query({ QueryRequest request ->
				request.limit() == 100 && request.filterExpression() && !request.scanIndexForward()
			} as QueryRequest) >> page
			0 * client._
			items*.id == ['first']
	}

	def 'filtered take without a page limit starts small and widens after a miss'() {
		given:
			def requests = []
			def pages = [
				QueryResponse.builder().lastEvaluatedKey(first).build(),
				QueryResponse.builder().items([second]).lastEvaluatedKey(second).build()
			]

		when:
			def items = db.queryWithTake('orders', null, key, DynamoFilter.match('paid', true), 1)

		then:
			2 * client.query(_ as QueryRequest) >> { QueryRequest request ->
				requests << request
				pages.remove(0)
			}
			items*.id == ['second']
			requests.first().limit() == 1
			requests.last().limit() > 1
			requests.last().exclusiveStartKey() == first
	}

	def 'list retains the page limit and follows a cursor even after an empty filtered page'() {
		given:
			def pages = [
				QueryResponse.builder().lastEvaluatedKey(first).build(),
				QueryResponse.builder().items([second]).build()
			]
			def requests = []

		when:
			def items = db.query('orders', 'byCustomer', key)
				.backward().fields('id').filter(DynamoFilter.match('paid', true))
				.limit(1).list()

		then:
			2 * client.query(_ as QueryRequest) >> { QueryRequest request ->
				requests << request
				pages.remove(0)
			}
			items*.id == ['second']
			requests.every {
				it.limit() == 1 && it.indexName() == 'byCustomer' && it.scanIndexForward() == false &&
					it.keyConditionExpression() && it.filterExpression() && it.projectionExpression()
			}
			requests[0].exclusiveStartKey().isEmpty()
			requests[1].exclusiveStartKey() == first
	}

	def 'take caps the last request and stops even if another cursor is available'() {
		given:
			def third = [id: AttributeValue.fromS('third')]
			def pages = [
				QueryResponse.builder().items([first, second]).lastEvaluatedKey(second).build(),
				QueryResponse.builder().items([third]).lastEvaluatedKey(third).build()
			]
			def requests = []

		when:
			def items = JavaCompatibilityFixture.latest(db, key)

		then:
			2 * client.query(_ as QueryRequest) >> { QueryRequest request ->
				requests << request
				pages.remove(0)
			}
			items*.id == ['first', 'second', 'third']
			requests*.limit() == [2, 1]
			requests.every { it.scanIndexForward() == false }
			requests[1].exclusiveStartKey() == second
	}

	def 'paged uses the explicit page size and preserves the direction and cursor'() {
		when:
			def page = db.query('orders', key).backward()
				.limit(1).take(1).paged(5, first)

		then:
			1 * client.query({ QueryRequest request ->
				request.limit() == 5 && request.exclusiveStartKey() == first &&
					request.scanIndexForward() == false
			} as QueryRequest) >> QueryResponse.builder().lastEvaluatedKey(second).build()
			page.items.empty
			page.more
			page.last == second
	}

	def 'direct queries keep their original defaults and total limit'() {
		given:
			def response = QueryResponse.builder().items([first]).build()

		when:
			def all = db.queryAll('orders', key)
			def one = db.queryWithTake('orders', key, 1)

		then:
			1 * client.query({ QueryRequest request -> request.limit() == null } as QueryRequest) >> response
			1 * client.query({ QueryRequest request -> request.limit() == 1 } as QueryRequest) >> response
			all*.id == ['first']
			one*.id == ['first']
	}

	def 'take zero avoids a read even with a page limit'() {
		when:
			def orders = db.query('orders', key).limit(2).take(0).list()

		then:
			orders.empty
			0 * client._
	}
}
