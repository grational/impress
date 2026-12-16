package it.grational.storage.dynamodb

import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.ScanRequest
import software.amazon.awssdk.services.dynamodb.model.ScanResponse
import software.amazon.awssdk.services.dynamodb.paginators.ScanIterable
import spock.lang.Specification

class ScanBuilderUSpec extends Specification {
	def client = Mock(DynamoDbClient)
	def db = new DynamoDb(client)
	def cursor = [id: AttributeValue.fromS('cursor')]

	def 'list applies the configured limit to each request and follows the cursor'() {
		given:
			def pages = ['a', 'b'].collect { id ->
				ScanResponse.builder()
					.items([[id: AttributeValue.fromS(id)]])
					.lastEvaluatedKey(id == 'a' ? cursor : [:])
					.build()
			}
			def requests = []

		when:
			def items = db.scan('orders').segment(1, 3).limit(1).list()

		then:
			1 * client.scanPaginator(_ as ScanRequest) >> { ScanRequest request ->
				new ScanIterable(client, request)
			}
			2 * client.scan(_ as ScanRequest) >> { ScanRequest request ->
				requests << request
				pages.remove(0)
			}
			items*.id == ['a', 'b']
			requests.every { it.limit() == 1 && it.segment() == 1 && it.totalSegments() == 3 }
			requests[0].exclusiveStartKey().isEmpty()
			requests[1].exclusiveStartKey() == cursor
	}

	def 'paged keeps the selected segment when resuming a scan'() {
		when:
			db.scan('orders').segment(1, 3).paged(5, cursor)

		then:
			1 * client.scan({ ScanRequest request ->
				request.segment() == 1 && request.totalSegments() == 3 &&
					request.limit() == 5 && request.exclusiveStartKey() == cursor
			} as ScanRequest) >> ScanResponse.builder().build()
	}

	def 'take follows an empty filtered page within the same segment and honours the page limit'() {
		given:
			def item = [id: AttributeValue.fromS('match')]
			def pages = [
				ScanResponse.builder().lastEvaluatedKey(cursor).build(),
				ScanResponse.builder().items([item]).build()
			]
			def requests = []

		when:
			def items = db.scan('orders').segment(0, 3)
				.filter(DynamoFilter.match('active', true)).fields('id')
				.limit(1).take(2).list()

		then:
			2 * client.scan(_ as ScanRequest) >> { ScanRequest request ->
				requests << request
				pages.remove(0)
			}
			items*.id == ['match']
			requests.every {
				it.segment() == 0 && it.totalSegments() == 3 && it.limit() == 1 &&
					it.filterExpression() && it.projectionExpression()
			}
			requests[0].exclusiveStartKey().isEmpty()
			requests[1].exclusiveStartKey() == cursor
	}
}
