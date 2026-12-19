package it.grational.storage.dynamodb

import software.amazon.awssdk.core.SdkBytes
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.*
import spock.lang.Specification

import static it.grational.storage.dynamodb.DynamoFilter.*
import static software.amazon.awssdk.services.dynamodb.model.AttributeValue.*

class WriteSafetyICSpec extends Specification {
	def client = DynamoDbClient.builder().endpointOverride(LocalEndpoint.uri).build()
	def db = new DynamoDb(client)
	def table = "safe_${UUID.randomUUID()}" as String
	def key = KeyFilter.of('id', 'a')

	def cleanup() {
		client.close()
	}

	def 'a filter cannot redirect a query or a deletion to another partition'() {
		given:
			db.createTable(table, 'val_status')
			db.putItems(table, ['A', 'B'].collect { new DynamoMap(val_status: it, status: 'B') })
			def partition = KeyFilter.of('val_status', 'A')
			def condition = match('status', 'B')

		expect:
			db.query(table, partition).filter(condition).list()*.val_status == ['A']
			db.deleteItems(table, partition, condition) == 1
			db.scan(table).list()*.val_status == ['B']
	}

	def 'updates cannot rewrite the condition or mutate its values'() {
		given:
			db.createTable(table, 'id')
			db.putItem(table, new DynamoMap(id: 'a', status: 'blocked'))
			def guard = match('status', 'open')
			def changes = new DynamoMapper().with('val_status', 'blocked').with('result', 'wrong')

		when:
			db.transaction().update(table, key, changes, guard).commit()

		then:
			thrown(TransactionCanceledException)
			guard.expressionValues == [':val_status': fromS('open')]
			!db.getItem(table, key).consistent().get().containsKey('result')
			db.scan(table).filter(guard).list().empty
	}

	def 'paths, literal dots, indices and names with common prefixes stay independent'() {
		given:
			db.createTable(table, 'id')
			db.putItem(table, new DynamoMap([id: 'a', id2: 'b', a: [b: 0], ab: 0,
				'one-id': 1, oneid: 2, 'api.v2': [status: 'ok'], rows: [[value: 1]]]))

		when:
			db.updateItem(table, new DynamoMapper().with('id', 'a')
				.with('a.b', 1).with('ab', 2).with('rows[0].value', 2))

		then:
			def item = db.getItem(table, key).fields('api\\.v2.status', 'ab', 'a.b', 'rows[0].value').get()
			item.a.b == 1
			item.ab == 2
			item.rows[0].value == 2
			item['api.v2'].status == 'ok'
			db.scan(table).filter(match('one-id', 2).and(match('oneid', 2))).list().empty
			db.scan(table).filter(attributeEquals('one-id', 'oneid')).list().empty
			db.scan(table).filter(match('api\\.v2.status', 'ok')).list()*.id == ['a']
			db.scan(table).filter(match('id', 'x').or(match('id', 'a').and(match('id2', 'b')))).list()*.id == ['a']

		when:
			db.updateItem(table, new DynamoMapper().with('id', 'a').remove('ab'))

		then:
			!db.getItem(table, key).get().containsKey('ab')
	}

	def 'a stale #operation cannot restore a deleted item'() {
		given:
			db.createTable(table, 'id')
			def item = new it.grational.storage.Folder('a', 1, null, [])
			db.putItem(table, item, false)
			db.deleteItem(table, key)

		when:
			db."$operation"(table, item)

		then:
			thrown(expected)
			db.getItem(table, key).consistent().get() == null

		where:
			operation    | expected
			'updateItem' | ConditionalCheckFailedException
			'putItem'    | TransactionCanceledException
	}

	def 'a compact OR cannot let a stale update overwrite a newer revision'() {
		given:
			db.createTable(table, 'id')
			db.putItem(table, new DynamoMap(id: 'a', status: 'ACTIVE', v: 3, price: 100))
			def active = new DynamoFilter('#s = :a OR(#s = :b)', ['#s': 'status'],
				[':a': fromS('ACTIVE'), ':b': fromS('READY')])
			def changes = new DynamoMapper().withVersion('v', 1, true).with('price', 45)

		when:
			db.transaction().update(table, key, changes, active).commit()

		then:
			thrown(TransactionCanceledException)
			def stored = db.getItem(table, key).consistent().get()
			stored.price == 100
			stored.v == 3
	}

	def 'ordinary attributes and explicit conditions cannot override a stale revision'() {
		given:
			db.createTable(table, 'id')
			db.putItem(table, new DynamoMap(id: 'a', revision: 5))
			def changes = new DynamoMapper().withVersion('revision', 1, true).with('current_revision', 5)

		when:
			db.transaction().update(table, key, changes, match('id', 'a')).commit()

		then:
			thrown(TransactionCanceledException)

		when:
			db.updateItem(table, changes.with('id', 'a'))

		then:
			thrown(ConditionalCheckFailedException)
			db.getItem(table, key).consistent().get().revision == 5
	}

	def 'a delete checks the selected rows again when committing the batch'() {
		given:
			db.createTable(table, 'id')
			db.putItems(table, ['a', 'b'].collect { new DynamoMap(id: it, status: 'old') })
			def interleaved = Mock(DynamoDbClient) {
				scanPaginator(_ as ScanRequest) >> { ScanRequest r -> client.scanPaginator(r) }
				describeTable(_ as DescribeTableRequest) >> { DescribeTableRequest r -> client.describeTable(r) }
				transactWriteItems(_ as TransactWriteItemsRequest) >> { TransactWriteItemsRequest r ->
					db.putItem(table, new DynamoMap(id: 'a', status: 'new'))
					client.transactWriteItems(r)
				}
			}

		when:
			new DynamoDb(interleaved).deleteItems(table, match('status', 'old'))

		then:
			thrown(TransactionCanceledException)
			db.getItem(table, key).consistent().get().status == 'new'
			db.scan(table).list()*.id.sort() == ['a', 'b']
	}

	def 'dynamic values survive a complete read and rewrite with their original types'() {
		given:
			db.createTable(table, 'id')
			def before = [id: fromS('a'), flags: fromL([fromBool(true), fromBool(false)]),
				mixed: fromL([fromS('x'), fromN('3'), fromNul(true), fromL([fromN('5')])]),
				bytes: fromB(SdkBytes.fromUtf8String('value')), blobs: fromBs([SdkBytes.fromUtf8String('one')]),
				nothing: fromNul(true), labels: fromSs(['one', 'two']), numbers: fromNs(['1', '2'])]
			client.putItem(PutItemRequest.builder().tableName(table).item(before).build())

		when:
			db.putItem(table, db.getItem(table, key).consistent().get())

		then:
			client.getItem(GetItemRequest.builder().tableName(table).key(key.toMap()).build()).item() == before
	}

	def 'Java can switch result types without affecting the original builder and chain updates'() {
		given:
			db.createTable(table, 'id')
			db.putItems(table, [new DynamoMap(id: 'a', name: 'Ada', score: 1), new DynamoMap(id: 'b', score: 0)])

		when:
			JavaCompatibilityFixture.checkBuilders(db, table, key)

		then:
			db.getItem(table, key).consistent().get().score == 3
	}

	def 'a matching transaction checks both conditions and advances the revision once'() {
		given:
			db.createTable(table, 'id')
			db.putItem(table, new DynamoMap(id: 'a', revision: 1, active: true))
			def changes = new DynamoMapper().withVersion('revision', 1, true).with('active', false)

		when:
			db.transaction().update(table, key, changes, match('active', false)).commit()

		then:
			thrown(TransactionCanceledException)

		when:
			def tx = db.transaction().update(table, key, changes, match('active', true))
			tx.commit()
			tx.commit()

		then:
			def updated = db.getItem(table, key).consistent().get()
			updated.revision == 2
			updated.active == false
			changes.builder().revision == 1
	}

	def 'updating a full DynamoMap treats dotted document keys literally'() {
		given:
			db.createTable(table, 'id')
			db.putItem(table, new DynamoMap([id: 'a', 'a.b': 'flat', a: [b: 'nested']]))

		when:
			def row = db.getItem(table, key).consistent().get()
			row['a.b'] = 'edited'
			db.updateItem(table, row)

		then:
			def updated = db.getItem(table, key).consistent().get()
			updated['a.b'] == 'edited'
			updated.a.b == 'nested'
	}

	def 'raw conditions without placeholders omit empty attribute maps'() {
		given:
			db.createTable(table, 'id')

		when:
			db.transaction().put(table, new DynamoMap(id: 'a'), new DynamoFilter('attribute_not_exists(id)', [:], [:])).commit()
			db.transaction().delete(table, key, new DynamoFilter('attribute_exists(id)', [:], [:])).commit()

		then:
			db.getItem(table, key).consistent().get() == null
	}
}
