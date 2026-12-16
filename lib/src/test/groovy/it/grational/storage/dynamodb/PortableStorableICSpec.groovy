package it.grational.storage.dynamodb

import groovy.transform.CompileStatic
import it.grational.storage.DbMapper
import it.grational.storage.Folder
import it.grational.storage.Storable
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.TransactionCanceledException
import spock.lang.Specification

class PortableStorableICSpec extends Specification {
	@CompileStatic
	static class Node implements Storable {
		String id
		int revision
		Node owner
		List<Node> children

		@Override
		public <S, B> DbMapper<S, B> impress(DbMapper<S, B> mapper, boolean versioned) {
			return mapper.with('id', id)
				.withVersion('revision', revision, versioned)
				.withItem('owner', owner, versioned)
				.withItems('children', versioned, children)
		}
	}

	def client = DynamoDbClient.builder().endpointOverride(LocalEndpoint.uri).build()
	def db = new DynamoDb(client)
	String table = 'portable_' + UUID.randomUUID().toString().replace('-', '')
	def child = new Folder('child', 7, null, [])
	def key = KeyFilter.of('id', 'root')

	def setup() {
		db.createTable(table, 'id')
	}

	def cleanup() {
		db.dropTable(table)
		client.close()
	}

	private DynamoMap read() {
		db.getItem(table, key).consistent().get()
	}

	def 'a typed read preserves nested objects and list elements for the next write'() {
		given:
			def leaf = new Node(id: 'leaf', revision: 8)
			def branch = new Node(id: 'branch', revision: 4, children: [leaf])
			def root = new Node(id: 'root', owner: leaf, children: [branch, leaf])

		when:
			db.putItem(table, root)
			def loaded = db.getItem(table, key, Node).consistent().get()

		then:
			root.revision == 0
			loaded.revision == 1
			loaded.owner instanceof Node
			loaded.owner.revision == 8
			loaded.children.every { it instanceof Node }
			loaded.children*.id == ['branch', 'leaf']
			loaded.children.first().children.first() instanceof Node
			loaded.children.first().children.first().revision == 8

		when:
			db.putItem(table, loaded)

		then:
			read().revision == 2
			read().children*.revision == [4, 8]
			read().children[0].children[0].revision == 8
			loaded.revision == 1
	}

	def 'only the root revision changes on insert, update and transaction replay'() {
		given:
			def root = new Folder('root', 0, child, [child, child])

		when:
			db.putItem(table, root)

		then:
			read().revision == 1
			read().owner.revision == 7
			read().entries*.revision == [7, 7]

		when:
			db.updateItem(table, new Folder('root', 1, child, [child]))

		then:
			read().revision == 2
			read().entries*.revision == [7]

		when:
			def transaction = db.transaction().put(table, new Folder('root', 2, child, [child]))
			transaction.commit()
			transaction.commit()

		then:
			read().revision == 3
			read().owner.revision == 7
			read().entries*.revision == [7]

		when:
			db.transaction().put(table, new Folder('root', 2, null, [])).commit()

		then:
			thrown(TransactionCanceledException)
			read().revision == 3
			read().owner.revision == 7
	}

	def 'unversioned writes and explicit conditions preserve every supplied revision'() {
		when:
			db.putItem(table, new Folder('root', 11, child, [child]), false)

		then:
			read().revision == 11
			read().owner.revision == 7

		when:
			db.transaction().put(table, new Folder('root', 5, child, [child]), false).commit()

		then:
			read().revision == 5
			read().entries*.revision == [7]

		when:
			db.transaction().put(table, new Folder('root', 13, child, [child]), DynamoFilter.match('revision', 5)).commit()

		then:
			read().revision == 13
			read().owner.revision == 7
			read().entries*.revision == [7]
	}
}
