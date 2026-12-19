package it.grational.storage.dynamodb

import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse
import spock.lang.Specification

class RecordSpec extends Specification {
	def 'a record converts nested map values and preserves explicit null entries'() {
		given:
			def db = new DynamoDb(Mock(DynamoDbClient))
			def data = [scores: [first: [1.0G, 2.0G], last: null], members: [lead: [id: '1', name: 'Ada', score: 3G]]]

		when:
			def result = db.instantiate(JavaRecord.Results, data)

		then:
			result.scores().first[0] instanceof Integer
			result.scores().containsKey('last')
			result.scores().last == null
			result.members().lead == new JavaRecord('1', 'Ada', 3L)
			data.scores.first[0] instanceof BigDecimal
	}

	def 'records with one component receive only that field and preserve declared element types'() {
		given:
			def db = new DynamoDb(Mock(DynamoDbClient))

		expect:
			db.instantiate(JavaRecord.Wrapper, [info: [name: 'Ada']]) == new JavaRecord.Wrapper([name: 'Ada'])
			db.instantiate(JavaRecord.Scores, [scores: [1.0G, 2.0G]]) == new JavaRecord.Scores([1, 2])
	}

	def 'getItem rebuilds a record with another record, a list and a set'() {
		given:
			def lead = new JavaRecord('1', 'Alice', 2L)
			def member = new JavaRecord('2', 'Bob', 3L)
			def team = new JavaRecord.Team(lead, [member, lead, member], [lead, member] as Set)
			def item = team.impress(new DynamoMapper(), true).storer()
			def client = Stub(DynamoDbClient) {
				getItem(_ as GetItemRequest) >> GetItemResponse.builder().item(item).build()
			}

		expect:
			new DynamoDb(client).getItem('teams', KeyFilter.of('id', '1'), JavaRecord.Team).get() == team
	}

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
