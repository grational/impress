package it.grational.storage.dynamodb

import spock.lang.Specification
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.*

class TransactionICSpec extends Specification {
	def client = DynamoDbClient.builder().endpointOverride(LocalEndpoint.uri).build()
	def db = new DynamoDb(client)
	String table = 'atomic_' + UUID.randomUUID().toString().replace('-', '')

	def setup() { db.createTable(table, 'id') }
	def cleanup() { db.dropTable(table); client.close() }

	def 'a failed condition cancels every write across tables'() {
		given:
		String journal = table + '_journal'
		db.createTable(journal, 'id')
		db.putItem(table, new DynamoMap([id: 'budget', amount: 100]))
		db.putItem(journal, new DynamoMap([id: 'entry', amount: 10]))

		when:
		db.transaction()
			.update(table, KeyFilter.of('id', 'budget'), new DynamoMapper().with('amount', 90), DynamoFilter.match('amount', 100))
			.put(journal, new DynamoMap([id: 'entry', amount: 20]), DynamoFilter.match('amount', 999))
			.commit()

		then:
		def cancellation = thrown(TransactionCanceledException)
		cancellation.cancellationReasons()*.code() == ['None', 'ConditionalCheckFailed']
		db.getItem(table, KeyFilter.of('id', 'budget')).consistent().get().amount == 100
		db.getItem(journal, KeyFilter.of('id', 'entry')).consistent().get().amount == 10

		when:
		def tx = db.transaction()
			.update(table, KeyFilter.of('id', 'budget'), new DynamoMapper().with('amount', 90), DynamoFilter.match('amount', 100))
			.put(journal, new DynamoMap([id: 'entry', amount: 20]), DynamoFilter.match('amount', 10))
		tx.commit()
		tx.commit()

		then:
		db.getItem(table, KeyFilter.of('id', 'budget')).consistent().get().amount == 90
		db.getItem(journal, KeyFilter.of('id', 'entry')).consistent().get().amount == 20

		cleanup:
		db.dropTable(journal)
	}

	def 'a failed check cancels the writes and a passing one leaves its item untouched'() {
		given:
		String accounts = table + '_accounts'
		db.createTable(accounts, 'id')
		db.putItem(accounts, new DynamoMap([id: 'account-1', status: 'SUSPENDED']))
		db.putItem(table, new DynamoMap([id: 'budget-1', amount: 100]))
		def debit = { ->
			db.transaction()
				.check(accounts, KeyFilter.of('id', 'account-1'), DynamoFilter.match('status', 'ACTIVE'))
				.update(table, KeyFilter.of('id', 'budget-1'), new DynamoMapper().with('amount', 90), DynamoFilter.match('amount', 100))
				.commit()
		}

		when:
		debit()

		then:
		def cancellation = thrown(TransactionCanceledException)
		cancellation.cancellationReasons()*.code() == ['ConditionalCheckFailed', 'None']
		db.getItem(table, KeyFilter.of('id', 'budget-1')).consistent().get().amount == 100

		when:
		db.putItem(accounts, new DynamoMap([id: 'account-1', status: 'ACTIVE']))
		debit()

		then:
		db.getItem(table, KeyFilter.of('id', 'budget-1')).consistent().get().amount == 90
		with(db.getItem(accounts, KeyFilter.of('id', 'account-1')).consistent().get()) {
			it.keySet() == ['id', 'status'] as Set
			it.status == 'ACTIVE'
		}

		cleanup:
		db.dropTable(accounts)
	}

	def 'a versioned check cancels on a stale revision and never advances it'() {
		given:
		db.putItem(table, new DynamoMap([id: 'list-1', v: 3]))
		db.putItem(table, new DynamoMap([id: 'legacy']))
		def checked = { String id, int revision ->
			db.transaction()
				.check(table, KeyFilter.of('id', id), new DynamoMapper().withVersion('v', revision, true))
				.put(table, new DynamoMap([id: "order-$id-$revision".toString()]), new DynamoFilter('attribute_not_exists(#id)', ['#id': 'id'], [:]))
				.commit()
		}

		when:
		checked('list-1', 2)

		then:
		thrown(TransactionCanceledException)
		!db.getItem(table, KeyFilter.of('id', 'order-list-1-2')).consistent().get()

		when:
		checked('list-1', 3)
		checked('legacy', 0)

		then:
		db.getItem(table, KeyFilter.of('id', 'order-list-1-3')).consistent().get()
		db.getItem(table, KeyFilter.of('id', 'order-legacy-0')).consistent().get()
		db.getItem(table, KeyFilter.of('id', 'list-1')).consistent().get().v == 3
		!db.getItem(table, KeyFilter.of('id', 'legacy')).consistent().get().containsKey('v')
	}

	def 'the Java example debits only while the account is active and the price list unchanged'() {
		given:
		String accounts = table + '_accounts'
		String prices = table + '_prices'
		[accounts, prices].each { db.createTable(it, 'id') }
		db.putItem(accounts, new DynamoMap([id: 'account-1', status: 'ACTIVE']))
		db.putItem(prices, new DynamoMap([id: 'list-1', v: 5]))
		db.putItem(table, new DynamoMap([id: 'budget-1', amount: 100]))

		when:
		JavaCompatibilityFixture.debitWhileActive(db, accounts, prices, table, 4)

		then:
		thrown(TransactionCanceledException)
		db.getItem(table, KeyFilter.of('id', 'budget-1')).consistent().get().amount == 100

		when:
		JavaCompatibilityFixture.debitWhileActive(db, accounts, prices, table, 5)

		then:
		db.getItem(table, KeyFilter.of('id', 'budget-1')).consistent().get().amount == 90

		cleanup:
		[accounts, prices].each { db.dropTable(it) }
	}

	def '4 MB rejection is indivisible and 100 small items fit'() {
		when:
		db.transaction().put(table, (1..15).collect { new DynamoMap([id: "$it", data: 'x' * 300000]) }).commit()
		then:
		thrown(DynamoDbException)
		db.scan(table).list().empty
		when:
		db.transaction().put(table, (1..100).collect { new DynamoMap([id: "$it"]) }).commit()
		then:
		db.scan(table).list().size() == 100
	}

	def 'conditional delete and restore do not overwrite a changed or occupied key'() {
		given:
		def item = new DynamoMap([id: 'entry', amount: 3])
		db.putItem(table, item)
		when:
		db.transaction().delete(table, KeyFilter.of('id', 'entry'), DynamoFilter.match('amount', 2)).commit()
		then:
		thrown(TransactionCanceledException)
		db.getItem(table, KeyFilter.of('id', 'entry')).consistent().get().amount == 3
		when:
		db.transaction().delete(table, KeyFilter.of('id', 'entry'), DynamoFilter.match('amount', 3)).commit()
		db.transaction().put(table, item, new DynamoFilter('attribute_not_exists(#id)', ['#id': 'id'], [:])).commit()
		then:
		db.getItem(table, KeyFilter.of('id', 'entry')).get().amount == 3
		when:
		db.transaction().put(table, new DynamoMap([id: 'entry', amount: 9]), new DynamoFilter('attribute_not_exists(#id)', ['#id': 'id'], [:])).commit()
		then:
		thrown(TransactionCanceledException)
		db.getItem(table, KeyFilter.of('id', 'entry')).get().amount == 3
	}

	def 'conditional removal preserves unrelated fields and rejects a different activation date'() {
		given:
		db.putItem(table, new DynamoMap([id: 'product', activation: '2026-11-02', activationStatus: 'PENDING', other: 'preserved']))
		when:
		db.transaction().update(table, KeyFilter.of('id', 'product'), new DynamoMapper().remove('activationStatus'), DynamoFilter.match('activation', '2026-11-03')).commit()
		then:
		thrown(TransactionCanceledException)
		when:
		db.transaction().update(table, KeyFilter.of('id', 'product'), new DynamoMapper().remove('activationStatus'), DynamoFilter.match('activation', '2026-11-02')).commit()
		then:
		def product = db.getItem(table, KeyFilter.of('id', 'product')).get()
		!product.containsKey('activationStatus')
		product.other == 'preserved'
	}
}
