package it.grational.storage.dynamodb

import spock.lang.*
import software.amazon.awssdk.services.dynamodb.model.AttributeValue
import static software.amazon.awssdk.services.dynamodb.model.AttributeValue.*
import it.grational.storage.Storable

class DynamoMapperUSpec extends Specification {

	def "Should support all the types of attributes"() { // {{{
		when:
			def mapper = new DynamoMapper().tap {
				with('string', 'value')
				with('number', 1)
				with('boolean', true)
				with('stringSet', 'value1', 'value2')
				with('numberSet', 1, 2)
				withNull('nullValue')
			}
		then:
			mapper.storer() == [
				string:    fromS('value'),
				number:    fromN('1'),
				boolean:   fromBool(true),
				stringSet: fromL([fromS('value1'), fromS('value2')]),
				numberSet: fromL([fromN('1'), fromN('2')]),
				nullValue: fromNul(true)
			]
	} // }}}

	def "Should support nested mappers"() { // {{{
		given:
			def nested = new DynamoMapper().tap {
				with('string', 'value')
				with('number', 1)
				with('boolean', true)
				with('stringSet', 'value1', 'value2')
				with('numberSet', 1, 2)
			}

		when:
			def mapper = new DynamoMapper().tap {
				with('nested', nested)
			}

		then:
			mapper.storer() == [
				nested: fromM([
					string:    fromS('value'),
					number:    fromN('1'),
					boolean:   fromBool(true),
					stringSet: fromL([fromS('value1'), fromS('value2')]),
					numberSet: fromL([fromN('1'), fromN('2')])
				])
			]
	} // }}}

	def "Should be able to return a builder map from a storer"() { // {{{
		given:
			Map<String, AttributeValue> storer = [
				string:    fromS('value'),
				number:    fromN('1'),
				boolean:   fromBool(true),
				stringSet: fromL([fromS('value1'), fromS('value2')]),
				numberSet: fromL([fromN('1'), fromN('2')])
			]

		when:
			def builder = new DynamoMapper(storer).builder()

		then:
			builder['string'] == 'value'
			builder['number'] == 1
			builder['boolean'] == true
			builder['stringSet'].first() == 'value1'
			builder['stringSet'].last()  == 'value2'
			builder['numberSet'].first() == 1
			builder['numberSet'].last()  == 2
	} // }}}

	def "Should be able to return a nested builder map from a storer"() { // {{{
		given:
			Map<String, AttributeValue> storer = [
				nested: fromM([
					string:    fromS('value'),
					number:    fromN('1'),
					boolean:   fromBool(true),
					stringSet: fromL([fromS('value1'), fromS('value2')]),
					numberSet: fromL([fromN('1'), fromN('2')])
				])
			]

		when:
			def builder = new DynamoMapper(storer).builder()
			def nested = builder.nested

		then:
			nested['string'] == 'value'
			nested['number'] == 1
			nested['boolean'] == true
			nested['stringSet'].first() == 'value1'
			nested['stringSet'].last()  == 'value2'
			nested['numberSet'].first() == 1
			nested['numberSet'].last()  == 2
	} // }}}

	def "Should correctly tell if it has a key"() { // {{{
		when:
			def mapper = new DynamoMapper().tap {
				with('key', 'value', FieldType.PARTITION_KEY)
			}
		then:
			mapper.hasKey() == true

		when:
			mapper = new DynamoMapper().tap {
				with('key', 'value')
			}
		then:
			mapper.hasKey() == false
	} // }}}

	def "Should be capable of retain partition and sort keys"() { // {{{
		given:
			def mapper = new DynamoMapper().tap {
				with('partitionKey', 'one', FieldType.PARTITION_KEY )
				with('sortKey', 2, FieldType.SORT_KEY )
				with('dataField', true)
			}

		expect:
			mapper.key() == expected.findAll { it.key in ['partitionKey', 'sortKey'] }
		and:
			mapper.storer() == expected

		where:
			expected = [
				partitionKey: fromS('one'),
				sortKey:      fromN('2'),
				dataField:    fromBool(true)
			]
	} // }}}

	def "Should correctly tell if it has a version"() { // {{{
		when:
			def mapper = new DynamoMapper().tap {
				with('v', '1')
			}
		then:
			mapper.hasVersion() == false

		when:
			mapper = new DynamoMapper().tap {
				with('v', '1', FieldType.VERSION)
			}
		then:
			mapper.hasVersion() == true
	} // }}}

	def "Should be capable of retain the version alongside the other fields"() { // {{{
		given:
			def mapper = new DynamoMapper().tap {
				with('partitionKey', 'one', FieldType.PARTITION_KEY)
				with('sortKey', 2, FieldType.SORT_KEY)
				with('dataField', true)
				with('v', 1, FieldType.VERSION)
			}
		expect:
			mapper.version() == version
			mapper.storer() == (storer + version)

		when: 'when the version is incremented'
			mapper.incrementVersion()
		then:
			mapper.storer() == (storer + incrementedVersion)

		where:
			storer = [
				partitionKey: fromS('one'),
				sortKey:      fromN('2'),
				dataField:    fromBool(true)
			]
		and:
			version = [ v: fromN('1') ]
		and:
			incrementedVersion = [ v: fromN('2') ]
	} // }}}

	def "Should support lists of objects, also when interleaving nulls"() { // {{{
		given:
			def object1 = Stub(Storable) {
				impress(_, _) >> { args ->
					args[0]
					.with('name', 'Object 1')
					.with('value', 100)
				}
			}
			def object2 = Stub(Storable) {
				impress(_, _) >> { args ->
					args[0]
					.with('name', 'Object 2')
					.with('value', 200)
				}
			}
			def expectedResult = [
				objects: fromL (
					[
						fromM (
							name: fromS('Object 1'),
							value: fromN('100')
						),
						fromM (
							name: fromS('Object 2'),
							value: fromN('200')
						)
					]
				)
			]

		when:
			def mapper = new DynamoMapper().tap {
				with('objects', true, object1, null, object2)
			}
			
		then:
			mapper.storer() == expectedResult
	} // }}}
	
	def "Should handle null or empty lists of objects"() { // {{{
		given:
			boolean versioned = true
			Storable[] storables = new Storable[0]

		when:
			def mapper = new DynamoMapper().tap {
				with('objects', versioned, storables)
			}

		then:
			mapper.storer() == [:]
	} // }}}

	def "Should handle nulls calling with(k, versioned, null) for Storable array without throwing NullPointerException"() { // {{{
		when:
			def mapper = new DynamoMapper()
			mapper.with (
				'key',
				true,
				null as Storable[]
			)

		then:
			noExceptionThrown()
			mapper.storer() == [:]
	} // }}}
	
	def "Should convert list of objects in a single builder"() { // {{{
		given:
			boolean versioned = true
		and:
			def object1 = Stub(Storable) {
				impress(_, _) >> { args ->
					args[0]
					.with('name', 'Object 1')
					.with('value', 100)
				}
			}
			def object2 = Stub(Storable) {
				impress(_, _) >> { args ->
					args[0]
					.with('name', 'Object 2')
					.with('value', 200)
				}
			}
			
		when:
			def mapper = new DynamoMapper().tap {
				with('objects', versioned, object1, object2)
			}
			def builder = mapper.builder()
			def objects = builder.objects
			
		then:
			objects.size() == 2
			objects[0].name == 'Object 1'
			objects[0].value == 100
			objects[1].name == 'Object 2'
			objects[1].value == 200
	} // }}}
		
	def "Should support adding a Storable directly to a field"() { // {{{
		given:
			def storable = Stub(Storable) {
				impress(_, _) >> { args ->
					args[0]
					.with('name', 'Test Object')
					.with('value', 100)
				}
			}
		
		when:
			def mapper = new DynamoMapper().tap {
				with('object', storable)
			}
			
		then:
			mapper.storer() == [
				object: fromM([
					name: fromS('Test Object'),
					value: fromN('100')
				])
			]
	} // }}}
	
	def "incrementing a revision larger than a signed integer keeps the exact value"() {
		given:
			def mapper = new DynamoMapper().withVersion('revision', 2147483648L, true)

		when:
			mapper.incrementVersion()

		then:
			mapper.storer(false).revision.n() == '2147483649'
			mapper.versionValues()[':current_revision'].n() == '2147483648'
	}

	def "Should correctly generate version condition expressions"() { // {{{
		given:
			def mapper = new DynamoMapper().tap {
				with('v', 1, FieldType.VERSION)
			}
			
		when:
			def condition = mapper.versionCondition()
			
		then:
			condition == "attribute_not_exists(#v) OR #v = :current_v"
			
		when:
			condition = mapper.versionCondition(false)
			
		then:
			condition == "attribute_not_exists(#v) OR #v = :v"
	} // }}}
	
	def "Should generate version names and values maps"() { // {{{
		given:
			def mapper = new DynamoMapper().tap {
				with('v', 1, FieldType.VERSION)
			}
			
		when:
			def names = mapper.versionNames()
			def values = mapper.versionValues()
			def nonCurrentValues = mapper.versionValues(false)
			
		then:
			names == ['#v': 'v']
			values == [':current_v': fromN('1')]
			nonCurrentValues == [':v': fromN('1')]
			
		when:
			mapper = new DynamoMapper()
			
		then:
			mapper.versionNames() == [:]
			mapper.versionValues() == [:]
			mapper.versionValues(false) == [:]
	} // }}}
	
	def "Should generate update expressions"() { // {{{
		given:
			def mapper = new DynamoMapper().tap {
				with('field1', 'value1')
				with('field2', 2)
				with('field3', true)
			}
		
		when:
			def updateExpr = mapper.updateExpression()
			
		then:
			updateExpr.startsWith("SET ")
			updateExpr.contains("#field1 = :field1")
			updateExpr.contains("#field2 = :field2")
			updateExpr.contains("#field3 = :field3")
	} // }}}
	
	def "Should generate expression names and values"() { // {{{
		given:
			def mapper = new DynamoMapper().tap {
				with('field1', 'value1')
				with('field2', 2)
			}
			
		when:
			def names = mapper.expressionNames()
			def values = mapper.expressionValues()
			
		then:
			names == ['#field1': 'field1', '#field2': 'field2']
			values == [':field1': fromS('value1'), ':field2': fromN('2')]
			
		when:
			def customNames = ['#other': 'other']
			def customValues = [':other': fromS('otherValue')]
			names = mapper.expressionNames(customNames)
			values = mapper.expressionValues(customValues)
			
		then:
			names == ['#other': 'other', '#field1': 'field1', '#field2': 'field2']
			values == [':other': fromS('otherValue'), ':field1': fromS('value1'), ':field2': fromN('2')]
	} // }}}
	
	def "Should handle special characters in field names"() { // {{{
		given: 'field names with dashes are sanitized, dots are treated as path separators'
			def mapper = new DynamoMapper().tap {
				with('field-1', 'value1')
				with('field.2', 2)
			}

		when:
			def names = mapper.expressionNames()
			def values = mapper.expressionValues()

		then: 'dashes are removed from placeholders, dots split into nested path components'
			names == ['#field1': 'field-1', '#field': 'field', '#2': '2']
			values == [':field1': fromS('value1'), ':field2': fromN('2')]
	} // }}}
	
	def "Should support removing attributes"() { // {{{
		given:
			def mapper = new DynamoMapper().tap {
				remove('attribute1', 'attribute2', 'attribute3')
			}
			
		when:
			def updateExpr = mapper.updateExpression()
			def names = mapper.expressionNames()
			
		then:
			updateExpr == "REMOVE #attribute1, #attribute2, #attribute3"
			names == [
				'#attribute1': 'attribute1',
				'#attribute2': 'attribute2', 
				'#attribute3': 'attribute3'
			]
	} // }}}
	
	def "Should combine SET and REMOVE in update expressions"() { // {{{
		given:
			def mapper = new DynamoMapper().tap {
				with('field1', 'newValue')
				with('field2', 42)
				remove('oldField1', 'oldField2')
			}
			
		when:
			def updateExpr = mapper.updateExpression()
			def names = mapper.expressionNames()
			def values = mapper.expressionValues()
			
		then:
			updateExpr.contains("SET #field1 = :field1, #field2 = :field2")
			updateExpr.contains("REMOVE #oldField1, #oldField2")
			names == [
				'#field1': 'field1',
				'#field2': 'field2',
				'#oldField1': 'oldField1',
				'#oldField2': 'oldField2'
			]
			values == [
				':field1': fromS('newValue'),
				':field2': fromN('42')
			]
	} // }}}
	
	def "Should handle null and empty attribute names in remove"() { // {{{
		given:
			def mapper = new DynamoMapper().tap {
				remove('validField', null, '', '  ', 'anotherValidField')
			}
			
		when:
			def updateExpr = mapper.updateExpression()
			def names = mapper.expressionNames()
			
		then:
			updateExpr == "REMOVE #validField, #anotherValidField"
			names == [
				'#validField': 'validField',
				'#anotherValidField': 'anotherValidField'
			]
	} // }}}
	
	def "Should handle special characters in remove attribute names"() { // {{{
		given: 'attribute names with dashes are sanitized, dots are treated as path separators'
			def mapper = new DynamoMapper().tap {
				remove('field-with-dashes', 'field.with.dots')
			}

		when:
			def updateExpr = mapper.updateExpression()
			def names = mapper.expressionNames()

		then: 'dashes are removed from placeholders, dots create nested path references'
			updateExpr == "REMOVE #fieldwithdashes, #field.#with.#dots"
			names == [
				'#fieldwithdashes': 'field-with-dashes',
				'#field': 'field',
				'#with': 'with',
				'#dots': 'dots'
			]
	} // }}}

	def "Should support escaped dots as literal characters in field names"() { // {{{
		given: 'field names with escaped dots using backslash'
			def mapper = new DynamoMapper().tap {
				with('field\\.2', 'value1')
				with('another\\.field\\.name', 42)
			}

		when:
			def names = mapper.expressionNames()
			def values = mapper.expressionValues()
			def updateExpr = mapper.updateExpression()

		then: 'escaped dots are treated as literal characters in the field name'
			names == ['#field2': 'field.2', '#anotherfieldname': 'another.field.name']
			values == [':field2': fromS('value1'), ':anotherfieldname': fromN('42')]
			updateExpr == "SET #field2 = :field2, #anotherfieldname = :anotherfieldname"
	} // }}}

	def "Should support escaped dots in remove attribute names"() { // {{{
		given: 'attribute names with escaped dots'
			def mapper = new DynamoMapper().tap {
				remove('field\\.with\\.dots', 'normal-field')
			}

		when:
			def updateExpr = mapper.updateExpression()
			def names = mapper.expressionNames()

		then: 'escaped dots become literal dots in the actual field name'
			updateExpr == "REMOVE #fieldwithdots, #normalfield"
			names == [
				'#fieldwithdots': 'field.with.dots',
				'#normalfield': 'normal-field'
			]
	} // }}}

	def "Should support mixed escaped and unescaped dots for nested paths with literal dots"() { // {{{
		given: 'a field path mixing literal dots and nested path separators'
			def mapper = new DynamoMapper().tap {
				with('info\\.v2.age', 25)
			}

		when:
			def names = mapper.expressionNames()
			def values = mapper.expressionValues()
			def updateExpr = mapper.updateExpression()

		then: 'escaped dots are literal, unescaped dots are path separators'
			names == ['#infov2': 'info.v2', '#age': 'age']
			values == [':infov2age': fromN('25')]
			updateExpr == "SET #infov2.#age = :infov2age"
	} // }}}

	def "Should provide markAsPartitionKey method"() { // {{{
		given:
			def mapper = new DynamoMapper().tap {
				with('data', 'value')
				with('pk', 'key123')
			}
		
		when:
			mapper.markAsPartitionKey('pk')
			
		then:
			mapper.hasKey() == true
			mapper.key() == [pk: fromS('key123')]
			mapper.storer() == [
				pk: fromS('key123'),
				data: fromS('value')
			]
	} // }}}

	def "Should provide markAsSortKey method"() { // {{{
		given:
			def mapper = new DynamoMapper().tap {
				with('data', 'value')
				with('pk', 'key123')
				with('sk', 'sort456')
			}
		
		when:
			mapper.markAsPartitionKey('pk')
			mapper.markAsSortKey('sk')
			
		then:
			mapper.hasKey() == true
			mapper.key() == [pk: fromS('key123'), sk: fromS('sort456')]
			mapper.storer() == [
				pk: fromS('key123'),
				sk: fromS('sort456'),
				data: fromS('value')
			]
	} // }}}

	def "Should provide markAsVersionField method"() { // {{{
		given:
			def mapper = new DynamoMapper().tap {
				with('data', 'value')
				with('version', 1)
			}
		
		when:
			mapper.markAsVersionField('version')
			
		then:
			mapper.hasVersion() == true
			mapper.version() == [version: fromN('1')]
			mapper.storer() == [
				data: fromS('value'),
				version: fromN('1')
			]
	} // }}}

	def "Should move fields from map to Tuple2 properties when marked as keys"() { // {{{
		given:
			def mapper = new DynamoMapper().tap {
				with('data', 'value')
				with('pk', 'key123')
				with('sk', 'sort456')
				with('version', 1)
			}
		
		when:
			def beforeMarking = mapper.storer()
			mapper.markAsPartitionKey('pk')
			mapper.markAsSortKey('sk')
			mapper.markAsVersionField('version')
			def afterMarking = mapper.storer()
			
		then:
			beforeMarking == [
				data: fromS('value'),
				pk: fromS('key123'),
				sk: fromS('sort456'),
				version: fromN('1')
			]
			afterMarking == [
				pk: fromS('key123'),
				sk: fromS('sort456'),
				data: fromS('value'),
				version: fromN('1')
			]
			mapper.key() == [pk: fromS('key123'), sk: fromS('sort456')]
			mapper.version() == [version: fromN('1')]
	} // }}}

	def "Should handle marking non-existent fields gracefully"() { // {{{
		given:
			def mapper = new DynamoMapper().tap {
				with('data', 'value')
			}
		
		when:
			mapper.markAsPartitionKey('nonExistent')
			mapper.markAsSortKey('alsoNonExistent')
			mapper.markAsVersionField('stillNonExistent')
			
		then:
			mapper.hasKey() == false
			mapper.hasVersion() == false
			mapper.storer() == [data: fromS('value')]
	} // }}}

	def "Should handle marking fields with different data types"() { // {{{
		given:
			def mapper = new DynamoMapper().tap {
				with('stringPk', 'keyString')
				with('numberSk', 123)
				with('numberVersion', 5)
			}
		
		when:
			mapper.markAsPartitionKey('stringPk')
			mapper.markAsSortKey('numberSk')
			mapper.markAsVersionField('numberVersion')
			
		then:
			mapper.hasKey() == true
			mapper.hasVersion() == true
			mapper.key() == [stringPk: fromS('keyString'), numberSk: fromN('123')]
			mapper.version() == [numberVersion: fromN('5')]
			mapper.storer() == [
				stringPk: fromS('keyString'),
				numberSk: fromN('123'),
				numberVersion: fromN('5')
			]
	} // }}}

	def "Should preserve zero values in number sets"() { // {{{

		when:
			def mapper = new DynamoMapper().tap {
				with('numberSet', 0, 1, 2)
			}
		then:
			mapper.storer() == [
				numberSet: fromL([
					fromN('0'),
					fromN('1'),
					fromN('2')
				])
			]
		} // }}}

}
// vim: fdm=marker
