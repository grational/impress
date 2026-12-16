package it.grational.storage.dynamodb

import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse
import spock.lang.Specification

class GroovyRecordSpec extends Specification {
	static record User(String id, String name) implements DynamoStorable {
		@Override
		DynamoDbMapper impress(DynamoDbMapper mapper, boolean versioned) {
			mapper.with('id', id()).with('name', name())
		}
	}

	def 'getItem reads a record declared in Groovy'() {
		given:
			def client = Stub(DynamoDbClient) {
				getItem(_ as GetItemRequest) >> GetItemResponse.builder().item([
					id: AttributeValue.fromS('123'),
					name: AttributeValue.fromS('John')
				]).build()
			}

		expect:
			new DynamoDb(client).getItem('users', KeyFilter.of('id', '123'), User).get() ==
				new User('123', 'John')
	}
}
