package it.grational.storage.dynamodb

import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.DeleteTableRequest
import software.amazon.awssdk.services.dynamodb.model.ResourceNotFoundException
import spock.lang.Specification

import static it.grational.storage.dynamodb.DynamoFilter.*

class RequestSafetyUSpec extends Specification {
	def 'key equality includes the partition and sort predicate and survives changes to the caller filter'() {
		given:
			def condition = greater('age', 1)
			def first = KeyFilter.of('id', 'a', condition)
			def keys = [first, KeyFilter.of('id', 'b', condition), KeyFilter.of('id', 'a', greater('age', 2))] as Set
			condition.expressionValues.clear()

		expect:
			keys.size() == 3
			keys.contains(KeyFilter.of('id', 'a', greater('age', 1)))
			first.conditionValues().size() == 2
	}

	def 'point operations reject ranges before contacting DynamoDB'() {
		given:
			def client = Mock(DynamoDbClient)
			def db = new DynamoDb(client)
			def key = KeyFilter.of('id', 'a', greater('age', 10))

		when:
			action(db, key)

		then:
			thrown(IllegalArgumentException)
			0 * client._

		where:
			action << [
				{ store, range -> store.deleteItem('items', range) },
				{ store, range -> store.getItem('items', range).get() },
				{ store, range -> store.removeAttributes('items', range, 'name') },
				{ store, range -> store.transaction().delete('items', range, match('age', 1)).commit() },
				{ store, range -> store.transaction().check('items', range, match('age', 1)).commit() },
				{ store, range -> store.transaction().check('items', range, new DynamoMapper().withVersion('v', 0, true)).commit() },
				{ store, range -> store.transaction().update('items', range, new DynamoMapper().with('age', 1), match('age', 2)).commit() }
			]
	}

	def 'a revision explicitly marked for optimistic locking cannot be absent'() {
		when:
			new DynamoMapper().withVersion('revision', null, true)

		then:
			thrown(IllegalArgumentException)
	}

	def 'dynamic maps implement Java equality in both directions'() {
		given:
			def a = new DynamoMap(id: 'a')
			def b = new HashMap(a)

		expect:
			a.equals(b)
			b.equals(a)
			a.hashCode() == b.hashCode()
	}

	def 'unsupported dynamic data is rejected before doing any batch writes'() {
		given:
			def client = Mock(DynamoDbClient)
			def items = (1..25).collect { new DynamoMap(id: it) }
			items.add(new DynamoMap(id: 26, unsupported: new Object()))

		when:
			new DynamoDb(client).putItems('items', items)

		then:
			def error = thrown(IllegalArgumentException)
			error.message.contains('unsupported')
			0 * client._
	}

	def 'a typed JavaBean rejects a non-representable integer score'() {
		when:
			new DynamoDb(Mock(DynamoDbClient)).instantiate(JavaCompatibilityFixture.JavaBean, [score: score])

		then:
			def error = thrown(IllegalArgumentException)
			error.message.contains('score')

		where:
			score << [2147483648G, -2147483649G, 4.5G]
	}

	def 'the caller owns an injected client and dropTable only tolerates an absent table'() {
		given:
			def client = Mock(DynamoDbClient)
			def db = new DynamoDb(client)
			def failure = new IllegalStateException('operation failed')

		when:
			db.dropTable('missing')

		then:
			1 * client.deleteTable(_ as DeleteTableRequest) >> { throw ResourceNotFoundException.builder().build() }
			noExceptionThrown()

		when:
			db.dropTable('other')

		then:
			1 * client.deleteTable(_ as DeleteTableRequest) >> { throw failure }
			def error = thrown(IllegalStateException)
			error.is(failure)

		when:
			db.close()

		then:
			0 * client.close()
	}

	def 'a malformed custom condition cannot borrow a value from a sibling expression'() {
		when:
			match('status', 'open').and(new DynamoFilter('#x = :val_status', ['#x': 'price'], [:]))

		then:
			thrown(IllegalArgumentException)
	}
}
