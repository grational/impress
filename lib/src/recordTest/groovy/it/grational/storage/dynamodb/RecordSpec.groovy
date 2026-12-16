package it.grational.storage.dynamodb

import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse
import spock.lang.Specification

class RecordSpec extends Specification {
	def 'getItem converts a Java record primitive when the number is #state'() {
		given:
			def item = [id: AttributeValue.fromS('1'), name: AttributeValue.fromS('Ada')]
			if (score != null)
				item.score = AttributeValue.fromN(score)
			def response = GetItemResponse.builder().item(item).build()
			def client = Stub(DynamoDbClient) {
				getItem(_ as GetItemRequest) >> response
			}

		when:
			def record = new DynamoDb(client).getItem('users', KeyFilter.of('id', '1'), JavaRecord).get()

		then:
			record == new JavaRecord('1', 'Ada', expected)

		where:
			state     | score | expected
			'present' | '42'  | 42L
			'missing' | null  | 0L
	}
}
