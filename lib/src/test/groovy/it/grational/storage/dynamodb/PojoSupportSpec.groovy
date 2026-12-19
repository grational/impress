package it.grational.storage.dynamodb

import spock.lang.Specification
import it.grational.storage.DbMapper
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import software.amazon.awssdk.services.dynamodb.DynamoDbClient

class PojoSupportSpec extends Specification {
	def 'a JavaBean can unbox a typed map value and read a finite float'() {
		given:
			def db = new DynamoDb(Mock(DynamoDbClient))
			def bean = db.instantiate(JavaCompatibilityFixture.Metrics, [counts: [x: 5.0G], rate: 1.5G])

		expect:
			bean.count('x') == 5
			bean.rate == 1.5f
	}

	def 'reject a #field value outside the Java type before returning a bean'() {
		when:
			new DynamoDb(Mock(DynamoDbClient)).instantiate(JavaCompatibilityFixture.Metrics, data)

		then:
			def error = thrown(IllegalArgumentException)
			error.message.contains(field)

		where:
			field      | data
			'counts.x' | [counts: [x: 1.5G]]
			'counts.x' | [counts: [x: 2147483648G]]
			'rate'     | [rate: 1E50G]
			'rate'     | [rate: -1E50G]
			'rate'     | [rate: 1E-100G]
	}


	// A class that mimics a standard Java Bean (No-arg constructor + setters)
	// We explicitly add a constructor to prevent Groovy from adding the default Map-constructor
	static class JavaBean implements DynamoStorable {
		String id
		String name
		
		JavaBean() {} 
		
		@Override
		DynamoDbMapper impress(DynamoDbMapper ddm, boolean versioned) {
			ddm.with('id', id, FieldType.PARTITION_KEY)
			ddm.with('name', name)
			return ddm
		}
	}

	static class DynableWithoutSuper extends Dynable {
		String id

		DynableWithoutSuper(Map<String, Object> data) {
			id = data.id
		}

		Integer version() {
			v
		}

		@Override
		protected DbMapper<AttributeValue, Object> inpress(DynamoMapper mapper) {
			mapper.with('id', id)
		}
	}

	def "Should be able to instantiate JavaBean using smart instantiation"() {
		given:
			Map<String, Object> data = [id: '123', name: 'John']
			DynamoDb db = new DynamoDb()
		
		when:
			// Using private method via reflection for unit testing the logic
			def instance = db.instantiate(JavaBean, data)
			
		then:
			instance instanceof JavaBean
			instance.id == '123'
			instance.name == 'John'
	}

	def "Should hydrate a Dynable version when its Map constructor omits super"() {
		given:
			Map<String, Object> data = [id: '123', v: 1G]
			DynamoDb db = new DynamoDb()

		when:
			DynableWithoutSuper instance = db.instantiate (
				DynableWithoutSuper,
				data
			)

		then:
			instance.id == '123'
			instance.version() == 1
	}
}
