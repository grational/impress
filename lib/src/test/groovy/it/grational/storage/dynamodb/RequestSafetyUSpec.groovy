package it.grational.storage.dynamodb

import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.DeleteTableRequest
import software.amazon.awssdk.services.dynamodb.model.ResourceNotFoundException
import spock.lang.Specification

import static it.grational.storage.dynamodb.DynamoFilter.*

class RequestSafetyUSpec extends Specification {
	def 'an empty #operation is rejected before the write'() {
		given:
			def client = Mock(DynamoDbClient)
			def db = new DynamoDb(client)
			def key = KeyFilter.of('id', 'a')

		when:
			action(db, key)

		then:
			thrown(IllegalArgumentException)
			0 * client._

		where:
			operation     | action
			'update'      | { d, k -> d.updateItem('items', new DynamoMapper().with('id', 'a', FieldType.PARTITION_KEY)) }
			'transaction' | { d, k -> d.transaction().update('items', k, new DynamoMapper(), match('v', 1)).commit() }
			'removal'     | { d, k -> d.removeAttributes('items', k, '  ') }
	}

	def 'a distinct #marker cannot replace the marked revision'() {
		given:
			def revision = new DynamoMapper().withVersion('v', 1, true)

		when:
			mark(revision)

		then:
			thrown(IllegalArgumentException)
			revision.version().keySet() == ['v'] as Set
			revision.version().v.n() == '1'

		where:
			marker        | mark
			'withVersion' | { m -> m.withVersion('fallback', 0, true) }
			'number'      | { m -> m.with('fallback', 0, FieldType.VERSION) }
			'string'      | { m -> m.with('fallback', '0', FieldType.VERSION) }
			'existing'    | { m -> m.with('fallback', 0).markAsVersionField('fallback') }
	}

	def 'a mapper can refresh the same version and carry ordinary fields'() {
		given:
			def mapper = new DynamoMapper().withVersion('v', 1, true)

		expect:
			mapper.withVersion('v', 2, true).withVersion('other', 3, false).builder() == [v: 2, other: 3]
	}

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
