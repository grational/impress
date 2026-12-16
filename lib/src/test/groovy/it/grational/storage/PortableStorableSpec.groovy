package it.grational.storage

import groovy.transform.CompileStatic
import it.grational.storage.dynamodb.DynamoMap
import it.grational.storage.dynamodb.DynamoMapper
import it.grational.storage.dynamodb.JavaCompatibilityFixture
import spock.lang.Specification

class PortableStorableSpec extends Specification {
	@CompileStatic
	static class Member implements Storable {
		String name
		int revision

		@Override
		public <S, B> DbMapper<S, B> impress(DbMapper<S, B> mapper, boolean versioned) {
			return mapper.with('name', name)
				.with('checked', versioned)
				.withVersion('revision', revision, versioned)
		}
	}

	def alice = new Member(name: 'Alice', revision: 4)
	def bob = new Member(name: 'Bob', revision: 7)

	def 'one Java object graph with Groovy children works on both backends with versioning #versioned'() {
		given:
			def nested = new Folder('sub', 3, bob, [alice])
			def root = new Folder('root', 9, alice, [nested, null, bob, bob])
			def a = [name: 'Alice', checked: versioned, revision: 4]
			def b = [name: 'Bob', checked: versioned, revision: 7]
			def expected = [id: 'root', revision: 9, owner: a, entries: [
				[id: 'sub', revision: 3, owner: b, entries: [a]], b, b
			]]

		when:
			def document = root.impress(new DocumentMapper(), versioned)
			def dynamo = root.impress(new DynamoMapper(), versioned)

		then:
			document.storer() == expected
			dynamo.builder() == expected
			dynamo.storer().entries.l()[0].m().owner.m().name.s() == 'Bob'
			dynamo.hasVersion() == versioned
			document.storer(false).containsKey('revision') == !versioned
			dynamo.storer(false).containsKey('revision') == !versioned
			alice.revision == 4
			bob.revision == 7

		where:
			versioned << [true, false]
	}

	def 'iterable is traversed once and child state is isolated with #backend'() {
		given:
			def mapper = backend.newInstance()
			def items = [alice, null, bob]
			int visits = 0
			def entries = new Iterable<Storable>() {
				Iterator<Storable> iterator() {
					visits++
					items.iterator()
				}
			}

		when:
			mapper.withItems('members', false, entries)
			alice.name = 'changed'

		then:
			visits == 1
			mapper.builder().members*.name == ['Alice', 'Bob']
			mapper.builder().members*.checked == [false, false]

		where:
			backend << [DynamoMapper, DocumentMapper]
	}

	def 'null or absent children, empty iterables and null elements with #backend'() {
		given:
			def mapper = backend.newInstance()

		when:
			mapper.withItem('missing', null, false)
				.withItems('empty', false, [])
				.withItems('nothing', true, null)
				.withItems('nulls', false, [null])
				.with('members', true, alice, null, bob)

		then:
			mapper.builder().keySet() == ['members'] as Set
			mapper.builder().members*.checked == [true, true]
			mapper.builder().members*.revision == [4, 7]

		where:
			backend << [DynamoMapper, DocumentMapper]
	}

	def 'pre-mapped children respect the requested version flag with #backend'() {
		given:
			def first = alice.impress(backend.newInstance(), true)
			def second = bob.impress(backend.newInstance(), true)
			def parent = backend.newInstance()

		when:
			parent.with('one', first, false)
				.withMappers('without', false, [first, null, second])
				.withMappers('included', [first, second])

		then:
			!parent.builder().one.containsKey('revision')
			parent.builder().without.every { !it.containsKey('revision') }
			parent.builder().included*.revision == [4, 7]
			first.builder().revision == 4

		where:
			backend << [DynamoMapper, DocumentMapper]
	}

	def 'a DynamoDB-specific model fails clearly before writing to an incompatible mapper'() {
		given:
			Storable item = new JavaCompatibilityFixture.JavaBean('id', 'Alice', 5)
			def document = new DocumentMapper()

		when:
			document.withItem('item', item)

		then:
			def error = thrown(IllegalArgumentException)
			error.message.contains('DynamoDbMapper')
			document.storer().isEmpty()
	}

	def 'DynamoMap embeds portable items and specialised objects in the same list'() {
		given:
			def bean = new JavaCompatibilityFixture.JavaBean('id', 'Ada', 5)
			def tree = new DynamoMap(
				owner: alice,
				members: [null, bob, bean, [name: 'Mary']],
				details: [contact: alice],
				group: new LinkedHashSet([bob, alice])
			)

		expect:
			def data = tree.impress(new DynamoMapper(), false).builder()
			data.owner.checked == false
			data.details.contact.checked == false
			data.members*.name == ['Bob', 'Ada', 'Mary']
			data.group*.name == ['Bob', 'Alice']
			data.members[0].checked == false
	}
}
